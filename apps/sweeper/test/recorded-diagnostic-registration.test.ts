import { randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql, type SQL } from "drizzle-orm";
import { afterAll, describe, expect, it, vi } from "vitest";
import { CRC32C } from "@google-cloud/storage";
import { acquireResultEvidenceLock, analysisContentHash, claimNextResultMediaRepair } from "@aerodb/db";
import { createClient } from "@aerodb/db/client";
import * as schema from "@aerodb/db/schema";
import { ENGINE_EVIDENCE_VERIFY_TIMEOUT_MS } from "@aerodb/engine-client";
import type { RecordedDiagnosticRegistrationOptions } from "../src/recorded-diagnostic-registration";
import {
  diagnosticGeneration, diagnosticSha, register, withMh44RecordedRegistrationFixture, withRecordedRegistrationFixture,
  type RecordedRegistrationFixture,
} from "./recorded-diagnostic-registration-fixture";

// media-repair.test.ts has the closest real-DB owner/archive journeys, but its
// renderer-driven repair contract and file ownership exclude this new explicit
// registration path. Reuse its rollback fixture for solved-origin rows, and
// construct the failed queued owner before sealing its evidence/stop receipts.
// The proof parser, catalog readers, SQL fences, claims and binding writes are
// all real. Only external archive verification and GCS transport are mocked.
// Match the adjacent live-DB repair suite's fixture budget under shared load.
vi.setConfig({ testTimeout: 120_000 });
const client = createClient({ max: 3 });
afterAll(() => client.sql.end());

async function scientificState(f: RecordedRegistrationFixture) {
  const [row] = await f.db.execute(sql`SELECT jsonb_build_object(
    'results',(SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM results r WHERE r.airfoil_id=${f.airfoilId}::uuid),
    'attempts',(SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a WHERE a.airfoil_id=${f.airfoilId}::uuid),
    'forces',(SELECT jsonb_agg(to_jsonb(h) ORDER BY h.id) FROM force_history h WHERE h.result_id=${f.resultId}::uuid),
    'quality',(SELECT jsonb_agg(to_jsonb(q) ORDER BY q.id) FROM result_classifications q WHERE q.airfoil_id=${f.airfoilId}::uuid),
    'interpretations',(SELECT jsonb_agg(to_jsonb(i) ORDER BY i.id) FROM result_interpretations i WHERE i.result_id=${f.resultId}::uuid),
    'selections',(SELECT jsonb_agg(to_jsonb(s) ORDER BY s.id) FROM result_canonical_selections s WHERE s.result_id=${f.resultId}::uuid),
    'reviews',(SELECT jsonb_agg(to_jsonb(v) ORDER BY v.id) FROM result_review_verdicts v WHERE v.result_id=${f.resultId}::uuid),
    'artifacts',(SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM solver_evidence_artifacts a WHERE a.airfoil_id=${f.airfoilId}::uuid),
    'archives',(SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM solver_evidence_archives a WHERE a.result_id=${f.resultId}::uuid),
    'members',(SELECT jsonb_agg(to_jsonb(m) ORDER BY m.member_path) FROM solver_evidence_artifact_members m WHERE m.archive_id=${f.archiveId}::uuid),
    'blob',(SELECT to_jsonb(b) FROM solver_evidence_blobs b WHERE b.id=${f.blobId}::uuid),
    'broker',(SELECT to_jsonb(b) FROM sync_brokered_evidence_uploads b WHERE b.id=${f.uploadId}::uuid),
    'jobs',(SELECT jsonb_agg(to_jsonb(j) ORDER BY j.id) FROM sim_jobs j WHERE j.airfoil_id=${f.airfoilId}::uuid),
    'revision',(SELECT to_jsonb(r) FROM simulation_preset_revisions r WHERE r.id=${f.revisionId}::uuid),
    'units',(SELECT jsonb_agg(to_jsonb(u) ORDER BY u.id) FROM progressive_cfd_units u WHERE u.work_id=${f.scope.units[0].workId}::uuid),
    'work',(SELECT to_jsonb(w) FROM progressive_work w WHERE w.id=${f.scope.units[0].workId}::uuid),
    'generation',(SELECT to_jsonb(g) FROM progressive_generations g WHERE g.id=${f.scope.generationId}::uuid),
    'campaign',(SELECT to_jsonb(c) FROM sim_campaigns c WHERE c.id=${f.scope.campaignId}::uuid),
    'execution',(SELECT jsonb_agg(to_jsonb(a) ORDER BY a.token) FROM progressive_cfd_attempts a WHERE a.sim_job_id=${f.jobId}::uuid),
    'receipts',(SELECT jsonb_agg(to_jsonb(e) ORDER BY e.attempt_token) FROM progressive_cfd_evidence e WHERE e.result_attempt_id=${f.attemptId}::uuid),
    'stops',(SELECT to_jsonb(s) FROM progressive_cfd_execution_stops s WHERE s.sim_job_id=${f.jobId}::uuid),
    'remoteReceipts',(SELECT jsonb_agg(to_jsonb(e) ORDER BY e.point_content_signature) FROM progressive_remote_evidence_receipts e WHERE e.sim_job_id=${f.jobId}::uuid),
    'remoteReports',(SELECT jsonb_agg(to_jsonb(r) ORDER BY r.sequence) FROM progressive_remote_reports r WHERE r.sim_job_id=${f.jobId}::uuid),
    'remoteSources',(SELECT jsonb_agg(to_jsonb(s) ORDER BY s.point_content_signature) FROM progressive_remote_report_sources s WHERE s.sim_job_id=${f.jobId}::uuid),
    'dispatch',(SELECT to_jsonb(d) FROM progressive_remote_dispatches d WHERE d.sim_job_id=${f.jobId}::uuid)
  ) AS value`);
  return row.value;
}

async function mediaState(f: RecordedRegistrationFixture) {
  const [row] = await f.db.execute(sql`SELECT jsonb_build_object(
    'media',(SELECT jsonb_agg(to_jsonb(m) ORDER BY m.id) FROM result_media m WHERE m.result_id=${f.resultId}::uuid),
    'bindings',(SELECT jsonb_agg(to_jsonb(b) ORDER BY b.result_media_id) FROM result_media_storage_bindings b
      JOIN result_media m ON m.id=b.result_media_id WHERE m.result_id=${f.resultId}::uuid),
    'uploads',(SELECT jsonb_agg(to_jsonb(u) ORDER BY u.result_media_id) FROM result_media_storage_uploads u
      JOIN result_media m ON m.id=u.result_media_id WHERE m.result_id=${f.resultId}::uuid),
    'blobs',(SELECT jsonb_agg(to_jsonb(b) ORDER BY b.id) FROM result_media_blobs b WHERE b.bucket=${`diagnostic-media-${f.attemptId}`})
  ) AS value`);
  return row.value;
}

async function assertRefusedWithoutWrites(f: RecordedRegistrationFixture, input: Partial<RecordedDiagnosticRegistrationOptions> = {}, message: RegExp = /Recorded diagnostic registration refused:/) {
  const science = await scientificState(f), media = await mediaState(f), puts = f.putFile.mock.calls.length;
  await expect(register(f, input)).rejects.toThrow(message);
  expect(await scientificState(f)).toEqual(science);
  expect(await mediaState(f)).toEqual(media);
  expect(f.putFile).toHaveBeenCalledTimes(puts);
}

async function apply(f: RecordedRegistrationFixture) {
  const preview = await register(f);
  return register(f, { mode: "apply", expectedSignature: preview.plan.signature });
}

async function claimedRepair(f: RecordedRegistrationFixture) {
  await f.db.insert(schema.resultMediaRepairs).values({ resultId: f.resultId, resultAttemptId: f.attemptId,
    evidenceSignature: diagnosticSha(`repair ${f.attemptId}`), nextAttemptAt: new Date(0) });
  const claim = await claimNextResultMediaRepair(f.db, { resultId: f.resultId });
  expect(claim).toMatchObject({ resultId: f.resultId, resultAttemptId: f.attemptId, state: "running", attemptCount: 1, maxAttempts: 3 });
  expect(claim?.claimToken).toMatch(/^[0-9a-f-]{36}$/);
  return claim!;
}

// Fault injection replaces only this rollback fixture's receipt through native
// DELETE/INSERT. UPDATE is forbidden by production and is tested separately.
// Keep every other column so the context fence sees a realistic new receipt.
function replaceQueuedReceipt(f: RecordedRegistrationFixture, receipt: "evidence" | "stop", patch: SQL): SQL {
  const table = sql.identifier(receipt === "evidence" ? "progressive_cfd_evidence" : "progressive_cfd_execution_stops");
  const owner = receipt === "evidence" ? sql`receipt.result_attempt_id=${f.attemptId}::uuid` : sql`receipt.sim_job_id=${f.jobId}::uuid`;
  return sql`WITH original AS (DELETE FROM ${table} receipt WHERE ${owner} RETURNING to_jsonb(receipt) AS value)
    INSERT INTO ${table} SELECT (jsonb_populate_record(NULL::${table},original.value || ${patch})).* FROM original`;
}

function queuedOwnerDrift(f: RecordedRegistrationFixture, row: string): SQL {
  if (row === "evidence") return replaceQueuedReceipt(f, "evidence", sql`jsonb_build_object('created_at',
    (original.value->>'created_at')::timestamptz+interval '1 second')`);
  if (row === "execution") return sql`UPDATE progressive_cfd_attempts SET active_seconds=active_seconds+1 WHERE token=${f.scope.units[0].token}::uuid`;
  if (row === "unit") return sql`UPDATE progressive_cfd_units SET error='changed queued-origin diagnostic context' WHERE id=${f.scope.units[0].id}::uuid`;
  if (row === "work") return sql`UPDATE progressive_work SET state='complete' WHERE id=${f.scope.units[0].workId}::uuid`;
  if (row === "generation") return sql`UPDATE progressive_generations SET scope_signature=${diagnosticSha("changed scope")} WHERE id=${f.scope.generationId}::uuid`;
  if (row === "campaign") return sql`UPDATE sim_campaigns SET name='changed queued-origin diagnostic context' WHERE id=${f.scope.campaignId}::uuid`;
  if (row === "stop") return replaceQueuedReceipt(f, "stop", sql`jsonb_build_object('acknowledged_at',
    (original.value->>'acknowledged_at')::timestamptz+interval '1 second')`);
  throw new Error(`Unknown queued owner drift: ${row}`);
}

async function replaceMh44StopWithWrongJob(f: RecordedRegistrationFixture) {
  const wrongJobId = randomUUID();
  const [stop] = await f.db.execute(sql`SELECT * FROM progressive_cfd_execution_stops WHERE sim_job_id=${f.jobId}::uuid`);
  const proof = { ...(stop.proof as Record<string, unknown>), job_id: wrongJobId };
  await f.db.execute(sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${f.jobId}::uuid`);
  await f.db.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at,acknowledged_at)
    VALUES(${stop.sim_job_id}::uuid,${stop.engine_job_id},${stop.epoch_id}::uuid,${JSON.stringify(proof)}::jsonb,
      ${analysisContentHash(proof)},${new Date(String(stop.observed_at)).toISOString()}::timestamptz,
      ${new Date(String(stop.acknowledged_at)).toISOString()}::timestamptz)`);
}

async function replaceMh44Receipt(f: RecordedRegistrationFixture, patch: SQL) {
  await f.db.execute(sql`WITH original AS (DELETE FROM progressive_remote_evidence_receipts
      WHERE result_attempt_id=${f.attemptId}::uuid RETURNING to_jsonb(progressive_remote_evidence_receipts) AS value)
    INSERT INTO progressive_remote_evidence_receipts
    SELECT (jsonb_populate_record(NULL::progressive_remote_evidence_receipts, original.value || ${patch})).* FROM original`);
}

describe("recorded diagnostic registration against PostgreSQL", () => {
  it("registers the two rejected MH44 cells from one completed seven-angle remote execution without changing acceptance or ownership", async () => {
    await withMh44RecordedRegistrationFixture(client.db, async f => {
      const science = await scientificState(f), media = await mediaState(f), secondaryMedia = await mediaState(f.secondary);
      const [job] = await f.db.execute(sql`SELECT status,engine_state,"ingestedAt" IS NOT NULL AS ingested
        FROM sim_jobs WHERE id=${f.jobId}::uuid`);
      expect(job).toMatchObject({ status: "done", engine_state: "completed", ingested: true });
      const [attempts] = await f.db.execute(sql`SELECT count(*)::int AS count,
        bool_and(status='failed' OR status='done') AS terminal,
        bool_and(cl > '-Infinity'::float8 AND cl < 'Infinity'::float8 AND cd > '-Infinity'::float8 AND cd < 'Infinity'::float8
          AND cm > '-Infinity'::float8 AND cm < 'Infinity'::float8) AS finite
        FROM result_attempts WHERE sim_job_id=${f.jobId}::uuid`);
      expect(attempts).toMatchObject({ count: 7, terminal: true, finite: true });
      const cells = await f.db.execute(sql`SELECT r.id AS result_id,r.status,r.source,r.sim_job_id,r.engine_job_id,
          r.cl AS result_cl,r.cd AS result_cd,r.cm AS result_cm,r.current_result_attempt_id,
          r.current_result_interpretation_id,r.current_canonical_selection_id,a.id AS attempt_id,a.status AS attempt_status,
          a.source AS attempt_source,a.valid_for_polar,a.unsteady,a.sim_job_id AS attempt_sim_job_id,
          a.engine_job_id AS attempt_engine_job_id,a.cl AS attempt_cl,a.cd AS attempt_cd,a.cm AS attempt_cm
        FROM results r JOIN result_attempts a ON a.result_id=r.id
        WHERE a.id IN (${f.attemptId}::uuid,${f.secondary.attemptId}::uuid) ORDER BY a.aoa_deg`);
      expect(cells).toHaveLength(2);
      expect(cells).toEqual(expect.arrayContaining([
        expect.objectContaining({ result_id: f.resultId, status: "pending", source: "queued", sim_job_id: null, engine_job_id: null,
          result_cl: null, result_cd: null, result_cm: null, current_result_attempt_id: null, current_result_interpretation_id: null, current_canonical_selection_id: null, attempt_id: f.attemptId,
          attempt_status: "failed", attempt_source: "queued", valid_for_polar: false, unsteady: true,
          attempt_sim_job_id: f.jobId, attempt_engine_job_id: f.jobId, attempt_cl: -0.4, attempt_cd: 0.02, attempt_cm: -0.03 }),
        expect.objectContaining({ result_id: f.secondary.resultId, status: "pending", source: "queued", sim_job_id: null, engine_job_id: null,
          result_cl: null, result_cd: null, result_cm: null, current_result_attempt_id: null, current_result_interpretation_id: null, current_canonical_selection_id: null, attempt_id: f.secondary.attemptId,
          attempt_status: "failed", attempt_source: "queued", valid_for_polar: false, unsteady: true,
          attempt_sim_job_id: f.jobId, attempt_engine_job_id: f.jobId, attempt_cl: -0.51, attempt_cd: 0.031, attempt_cm: -0.08 }),
      ]));
      const quality = await f.db.execute(sql`SELECT result_id,result_attempt_id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,
          classifier_version,state,region,confidence,reasons,superseded_by_result_id
        FROM result_classifications WHERE result_id IN (${f.resultId}::uuid,${f.secondary.resultId}::uuid)
          OR result_attempt_id IN (${f.attemptId}::uuid,${f.secondary.attemptId}::uuid) ORDER BY result_id NULLS FIRST,result_attempt_id NULLS FIRST`);
      expect(quality).toEqual(expect.arrayContaining([
        expect.objectContaining({ result_id: null, result_attempt_id: f.attemptId, aoa_deg: -4, regime: "urans",
          classifier_version: "fidelity-ladder-v9", state: "rejected", superseded_by_result_id: null, reasons: ["failed-solver"] }),
        expect.objectContaining({ result_id: f.resultId, result_attempt_id: null, aoa_deg: -4, regime: null,
          classifier_version: "fidelity-ladder-v9", state: "rejected", superseded_by_result_id: null,
          reasons: ["not-solved", "missing-coefficients", "not-converged"] }),
        expect.objectContaining({ result_id: null, result_attempt_id: f.secondary.attemptId, aoa_deg: -5, regime: "urans",
          classifier_version: "fidelity-ladder-v9", state: "rejected", superseded_by_result_id: null, reasons: ["failed-solver"] }),
        expect.objectContaining({ result_id: f.secondary.resultId, result_attempt_id: null, aoa_deg: -5, regime: null,
          classifier_version: "fidelity-ladder-v9", state: "rejected", superseded_by_result_id: null,
          reasons: ["not-solved", "missing-coefficients", "not-converged"] }),
      ]));
      const [receiptState] = await f.db.execute(sql`SELECT count(*)::int AS count,
          bool_and(NOT storage_only) AS all_nonstorage,
          bool_and(result_attempt_id IN (${f.attemptId}::uuid,${f.secondary.attemptId}::uuid)) AS exact_attempts,
          bool_and(remote_result_id NOT IN (${f.resultId}::uuid,${f.secondary.resultId}::uuid)) AS remote_result_aliases,
          bool_and(remote_result_attempt_id NOT IN (${f.attemptId}::uuid,${f.secondary.attemptId}::uuid)) AS remote_attempt_aliases,
          bool_and(source.aoa_deg IN (-5,-4) AND source.case_slug IS NOT NULL
            AND report.content_signature ~ '^[a-f0-9]{64}$' AND report.report->>'executionId'=${f.jobId}) AS signed_report_sources
        FROM progressive_remote_evidence_receipts receipt
        JOIN progressive_remote_reports report ON report.sim_job_id=receipt.sim_job_id AND report.sequence=receipt.sequence
        JOIN progressive_remote_report_sources source ON source.sim_job_id=receipt.sim_job_id AND source.sequence=receipt.sequence
          AND source.point_content_signature=receipt.point_content_signature
        WHERE receipt.sim_job_id=${f.jobId}::uuid`);
      expect(receiptState).toMatchObject({ count: 2, all_nonstorage: true, exact_attempts: true, remote_result_aliases: true,
        remote_attempt_aliases: true, signed_report_sources: true });
      const [owners] = await f.db.execute(sql`SELECT count(*)::int AS count,
          bool_and(execution.outcome='failed' AND execution.active_seconds>0 AND execution.finished_at IS NOT NULL) AS failed_owners,
          bool_and(unit.state='gap' AND unit.lease_token IS NULL AND unit.lease_owner IS NULL AND unit.lease_until IS NULL) AS unleased,
          bool_and(work.stage=3) AS precise
        FROM progressive_cfd_attempts execution JOIN progressive_cfd_units unit ON unit.id=execution.unit_id
          JOIN progressive_work work ON work.id=unit.work_id
        WHERE execution.sim_job_id=${f.jobId}::uuid AND unit.aoa_deg IN (-5,-4)`);
      expect(owners).toMatchObject({ count: 2, failed_owners: true, unleased: true, precise: true });
      expect(await f.db.execute(sql`SELECT count(*)::int AS count FROM result_media_repairs
        WHERE result_id IN (${f.resultId}::uuid,${f.secondary.resultId}::uuid)`)).toEqual([{ count: 0 }]);
      expect(f.input.proof.expectedSourceTimes).toHaveLength(27);
      expect(f.secondary.input.proof.expectedSourceTimes).toHaveLength(25);

      const rejectedBefore = await f.db.execute(sql`SELECT a.id,a.valid_for_polar,r.current_result_attempt_id,
          EXISTS(SELECT FROM result_classifications c WHERE c.result_attempt_id=a.id AND c.state='accepted') AS accepted_attempt,
          EXISTS(SELECT FROM result_classifications c WHERE c.result_id=r.id AND c.state='accepted') AS accepted_result
        FROM result_attempts a JOIN results r ON r.id=a.result_id
        WHERE a.id IN (${f.attemptId}::uuid,${f.secondary.attemptId}::uuid) ORDER BY a.id`);
      expect(rejectedBefore).toEqual(expect.arrayContaining([
        expect.objectContaining({ valid_for_polar: false, current_result_attempt_id: null, accepted_attempt: false, accepted_result: false }),
      ]));
      expect(f.selectedResultId).not.toBe(f.resultId);
      expect(f.selectedResultId).not.toBe(f.secondary.resultId);

      const preview = await register(f), secondaryPreview = await register(f.secondary);
      for (const [candidate, plan, count, duration] of [[f, preview, 27, 27 / 5], [f.secondary, secondaryPreview, 25, 25 / 5]] as const) {
        expect(plan).toMatchObject({ mode: "dry-run", idempotent: false, plan: { resultId: candidate.resultId, attemptId: candidate.attemptId,
          frameCount: count, renderProfileKey: `diagnostic:v1:${candidate.attemptId}:${plan.plan.checkedMediaSha256}` } });
        expect(plan.plan.files).toHaveLength(16);
        expect(new Set(plan.plan.files.map(file => file.field))).toEqual(new Set([
          "velocity_magnitude", "velocity_x", "velocity_y", "pressure", "pressure_coefficient", "vorticity",
          "turbulent_kinetic_energy", "turbulent_viscosity",
        ]));
        expect(plan.plan.files.filter(file => file.kind === "image")).toHaveLength(8);
        expect(plan.plan.files.filter(file => file.kind === "video")).toHaveLength(8);
        expect(plan.plan.files.filter(file => file.kind === "video").every(file => file.frameCount === count && file.durationS === duration)).toBe(true);
        expect(candidate.putFile).not.toHaveBeenCalled();
      }
      expect(f.verify).toHaveBeenCalledTimes(1); expect(f.secondary.verify).toHaveBeenCalledTimes(1);
      expect(f.verify).toHaveBeenCalledWith(expect.objectContaining({ remote: f.remote }), { timeoutMs: ENGINE_EVIDENCE_VERIFY_TIMEOUT_MS });
      expect(f.secondary.verify).toHaveBeenCalledWith(expect.objectContaining({ remote: f.secondary.remote }), { timeoutMs: ENGINE_EVIDENCE_VERIFY_TIMEOUT_MS });
      expect(await scientificState(f)).toEqual(science); expect(await mediaState(f)).toEqual(media); expect(await mediaState(f.secondary)).toEqual(secondaryMedia);

      const registered = await register(f, { mode: "apply", expectedSignature: preview.plan.signature });
      const secondaryRegistered = await register(f.secondary, { mode: "apply", expectedSignature: secondaryPreview.plan.signature });
      expect(registered.idempotent).toBe(false); expect(secondaryRegistered.idempotent).toBe(false);
      expect(registered.media).toHaveLength(16); expect(secondaryRegistered.media).toHaveLength(16);
      expect(f.putFile).toHaveBeenCalledTimes(32); expect(f.reads).toHaveLength(32);
      expect(await mediaState(f)).not.toEqual(media); expect(await mediaState(f.secondary)).not.toEqual(secondaryMedia);
      expect(await scientificState(f)).toEqual(science);
      const rejectedAfter = await f.db.execute(sql`SELECT a.id,a.valid_for_polar,r.current_result_attempt_id,
          EXISTS(SELECT FROM result_classifications c WHERE c.result_attempt_id=a.id AND c.state='accepted') AS accepted_attempt,
          EXISTS(SELECT FROM result_classifications c WHERE c.result_id=r.id AND c.state='accepted') AS accepted_result
        FROM result_attempts a JOIN results r ON r.id=a.result_id
        WHERE a.id IN (${f.attemptId}::uuid,${f.secondary.attemptId}::uuid) ORDER BY a.id`);
      expect(rejectedAfter).toEqual(rejectedBefore);
    });
  });

  it.each([
    ["accepted result verdict", async (f: RecordedRegistrationFixture & { secondary: RecordedRegistrationFixture }) =>
      f.db.execute(sql`UPDATE result_classifications SET state='accepted'
        WHERE result_id=${f.resultId}::uuid AND result_attempt_id IS NULL`)],
    ["other-version result verdict", async (f: RecordedRegistrationFixture & { secondary: RecordedRegistrationFixture }) =>
      f.db.execute(sql`UPDATE result_classifications SET classifier_version='fidelity-ladder-v8'
        WHERE result_id=${f.resultId}::uuid AND result_attempt_id IS NULL`)],
    ["changed attempt classification ownership", async (f: RecordedRegistrationFixture & { secondary: RecordedRegistrationFixture }) => {
      await f.db.execute(sql`DELETE FROM result_classifications WHERE result_id=${f.resultId}::uuid AND result_attempt_id IS NULL`);
      await f.db.execute(sql`UPDATE result_classifications SET result_id=${f.resultId}::uuid
        WHERE result_attempt_id=${f.attemptId}::uuid`);
    }],
    ["ambiguous result verdict", async (f: RecordedRegistrationFixture & { secondary: RecordedRegistrationFixture }) =>
      f.db.execute(sql`UPDATE result_classifications SET reasons=ARRAY['not-solved','missing-coefficients','not-converged','ambiguous']::text[]
        WHERE result_id=${f.resultId}::uuid AND result_attempt_id IS NULL`)],
    ["current result pointer", async (f: RecordedRegistrationFixture & { secondary: RecordedRegistrationFixture }) =>
      f.db.execute(sql`UPDATE results SET current_result_attempt_id=${f.attemptId}::uuid WHERE id=${f.resultId}::uuid`)],
    ["wrong execution-stop job proof", async (f: RecordedRegistrationFixture & { secondary: RecordedRegistrationFixture }) =>
      replaceMh44StopWithWrongJob(f)],
  ] as const)("refuses MH44 registration after %s without changing evidence or media", async (_label, mutate) => {
    await withMh44RecordedRegistrationFixture(client.db, async f => {
      await mutate(f);
      await assertRefusedWithoutWrites(f, {}, /Recorded diagnostic registration refused:/);
      expect(f.verify).not.toHaveBeenCalled(); expect(f.putFile).not.toHaveBeenCalled();
      const [rejected] = await f.db.execute(sql`SELECT a.valid_for_polar,r.current_result_attempt_id,
          EXISTS(SELECT FROM result_classifications c WHERE c.result_attempt_id=a.id AND c.state='accepted') AS accepted_attempt,
          EXISTS(SELECT FROM result_classifications c WHERE c.result_id=r.id AND c.state='accepted') AS accepted_result
        FROM result_attempts a JOIN results r ON r.id=a.result_id WHERE a.id=${f.attemptId}::uuid`);
      expect(rejected.valid_for_polar).toBe(false);
      if (_label !== "current result pointer") expect(rejected.current_result_attempt_id).toBeNull();
      expect(rejected.accepted_attempt).toBe(false); expect(rejected.accepted_result).toBe(_label === "accepted result verdict");
    });
  });

  it.each(["attempt rejection", "result placeholder", "signed progressive receipt"])("rechecks the MH44 %s after uploads before committing media", async drift => {
    await withMh44RecordedRegistrationFixture(client.db, async f => {
      const preview = await register(f), before = await mediaState(f), upload = f.putFile.getMockImplementation()!;
      let changed = false, science: unknown;
      f.putFile.mockImplementation(async input => {
        const object = await upload(input);
        if (!changed) {
          changed = true;
          if (drift === "attempt rejection") await f.db.execute(sql`UPDATE result_classifications
            SET reasons=ARRAY['changed-after-preview']::text[] WHERE result_attempt_id=${f.attemptId}::uuid`);
          else if (drift === "result placeholder") await f.db.execute(sql`UPDATE result_classifications
            SET reasons=ARRAY['changed-after-preview']::text[] WHERE result_id=${f.resultId}::uuid AND result_attempt_id IS NULL`);
          else await replaceMh44Receipt(f, sql`jsonb_build_object('remote_result_id',${randomUUID()}::text)`);
          science = await scientificState(f);
        }
        return object;
      });
      const refusal = drift === "attempt rejection"
        ? "Recorded diagnostic registration refused: partial completed URANS classification changed or became ambiguous while locking its scope"
        : drift === "result placeholder"
          ? "Recorded diagnostic registration refused: partial completed URANS requires an unselected result without a conflicting verdict"
          : "Recorded diagnostic registration refused: owner, selection, setup, provenance or original evidence changed since preview";
      await expect(register(f, { mode: "apply", expectedSignature: preview.plan.signature })).rejects.toThrow(refusal);
      expect(changed).toBe(true); expect(f.putFile).toHaveBeenCalledTimes(preview.plan.files.length);
      expect(f.reads).toHaveLength(preview.plan.files.length);
      expect(await mediaState(f)).toEqual(before); expect(await scientificState(f)).toEqual(science);
    });
  });

  it("previews an exact public failed attempt without uploads, scientific writes, or rendering", async () => {
    await withRecordedRegistrationFixture(client.db, async f => {
      const science = await scientificState(f), media = await mediaState(f);
      expect(f.selectedJobId).not.toBe(f.jobId);
      // Keep the private AG09/native proof's unclassified attempt path
      // distinct from the MH44 partial queued classification path below.
      expect(await f.db.execute(sql`SELECT count(*)::int AS count FROM result_classifications
        WHERE result_attempt_id=${f.attemptId}::uuid`)).toEqual([{ count: 0 }]);
      expect(science).toMatchObject({
        results: [{ id: f.resultId, current_result_attempt_id: f.selectedAttemptId, sim_job_id: f.selectedJobId, engine_job_id: f.selectedJobId }],
        attempts: expect.arrayContaining([
          { id: f.selectedAttemptId, result_id: f.resultId, sim_job_id: f.selectedJobId, engine_job_id: f.selectedJobId, status: "done", valid_for_polar: true },
          { id: f.attemptId, result_id: f.resultId, sim_job_id: f.jobId, engine_job_id: f.jobId, status: "failed", valid_for_polar: false },
        ].map(attempt => expect.objectContaining(attempt))),
        jobs: expect.arrayContaining([
          expect.objectContaining({ id: f.selectedJobId, reference_chord_m: f.referenceChordM }),
          expect.objectContaining({ id: f.jobId, reference_chord_m: f.referenceChordM }),
        ]),
      });
      const [physical] = await f.db.execute(sql`SELECT bc.reynolds::float8 AS legacy_reynolds,revision.reynolds::float8 AS revision_reynolds,
        revision.reference_length_m,revision.snapshot->'flowState' AS flow
        FROM results r JOIN boundary_conditions bc ON bc.id=r.bc_id
        JOIN simulation_preset_revisions revision ON revision.id=r.simulation_preset_revision_id WHERE r.id=${f.resultId}::uuid`);
      expect(Number.isSafeInteger(physical.legacy_reynolds)).toBe(true);
      expect(physical.legacy_reynolds).toBe(physical.revision_reynolds);
      expect(physical.reference_length_m).toBe(f.referenceChordM);
      expect(physical.flow).toMatchObject({ speedMps: f.speedMps });
      const preview = await register(f);
      expect(preview).toMatchObject({ mode: "dry-run", idempotent: false, media: [], plan: {
        kind: "recorded-diagnostic-registration-v1", resultId: f.resultId, attemptId: f.attemptId,
        archiveId: f.archiveId, archiveGeneration: diagnosticGeneration, frameCount: 2,
        sourceManifestSha256: diagnosticSha(f.manifestBytes), renderProfileKey: `diagnostic:v1:${f.attemptId}:${f.input.proof.expectedManifestSha256}`,
      } });
      expect(preview.plan.files).toHaveLength(4);
      expect(preview.plan.files.map(file => `${file.field}:${file.kind}`).sort()).toEqual([
        "pressure:image", "pressure:video", "pressure_coefficient:image", "pressure_coefficient:video",
      ].sort());
      expect(preview.plan.files.filter(file => file.kind === "video")).toMatchObject([
        { frameCount: 2, durationS: 4, width: 16, height: 16 }, { frameCount: 2, durationS: 4, width: 16, height: 16 },
      ]);
      expect(f.verify).toHaveBeenCalledTimes(1);
      expect(f.verify).toHaveBeenCalledWith(expect.objectContaining({ remote: f.remote }), { timeoutMs: ENGINE_EVIDENCE_VERIFY_TIMEOUT_MS });
      expect(f.putFile).not.toHaveBeenCalled(); expect(f.reads).toEqual([]);
      expect(await scientificState(f)).toEqual(science); expect(await mediaState(f)).toEqual(media);
      expect((await register(f)).plan.signature).toBe(preview.plan.signature);
    });
  });

  it.each([false, true])("atomically stores exact still/video bindings and replays both modes without duplication or acceptance changes (queued origin=%s)", async queuedOrigin => {
    await withRecordedRegistrationFixture(client.db, async f => {
      // Another render profile on the failed attempt and media on the selected
      // accepted attempt must survive, even when the field names overlap.
      const untouched = await f.db.insert(schema.resultMedia).values([
        { resultId: f.resultId, resultAttemptId: f.attemptId, field: "pressure", kind: "image", role: "instantaneous",
          storageKey: `${f.attemptId}/other-profile.png`, mimeType: "image/png", renderProfileKey: "another:profile" },
        { resultId: f.selectedResultId, resultAttemptId: f.selectedAttemptId, field: "pressure", kind: "image", role: "instantaneous",
          storageKey: `${f.selectedAttemptId}/selected.png`, mimeType: "image/png", renderProfileKey: "default:v1:zoom2" },
      ]).returning();
      const science = await scientificState(f), preview = await register(f);
      if (queuedOrigin) {
        const [attempt] = await f.db.select().from(schema.resultAttempts).where(eq(schema.resultAttempts.id, f.attemptId));
        expect(science).toMatchObject({
          results: expect.arrayContaining([
            expect.objectContaining({ id: f.resultId, status: "pending", source: "queued", cl: null, cd: null, cm: null,
              current_result_attempt_id: null, current_result_interpretation_id: null, current_canonical_selection_id: null }),
            expect.objectContaining({ id: f.selectedResultId, status: "done", current_result_attempt_id: f.selectedAttemptId }),
          ]),
          attempts: expect.arrayContaining([expect.objectContaining({ id: f.attemptId, status: "failed", source: "queued",
            cl: -0.4, cd: 0.02, cm: -0.03, valid_for_polar: false, sim_job_id: f.jobId, engine_job_id: f.jobId })]),
          jobs: expect.arrayContaining([expect.objectContaining({ id: f.jobId, status: "failed", engine_state: "failed", ingestedAt: expect.any(String) })]),
          execution: [expect.objectContaining({ token: f.scope.units[0].token, sim_job_id: f.jobId, outcome: "failed", active_seconds: 12548.5, finished_at: expect.any(String) })],
          units: [expect.objectContaining({ id: f.scope.units[0].id, aoa_deg: -4, state: "gap", active_seconds: 12548.5,
            active_budget_seconds: 32400, attempts: 1, lease_token: null, lease_owner: null, lease_until: null })],
          work: expect.objectContaining({ stage: 3 }),
          receipts: [expect.objectContaining({ result_attempt_id: f.attemptId, attempt_token: f.scope.units[0].token,
            evidence_signature: analysisContentHash(attempt.evidencePayload), solver_active_seconds: 12548.5, budget_guard_exhausted: false })],
          stops: expect.objectContaining({ sim_job_id: f.jobId, engine_job_id: f.jobId }),
        });
        const [stop] = await f.db.execute(sql`SELECT proof,proof_signature,observed_at=(proof->>'observed_at')::timestamptz AS proof_time_matches
          FROM progressive_cfd_execution_stops WHERE sim_job_id=${f.jobId}::uuid`);
        expect(stop.proof).toMatchObject({ version: 1, job_id: f.jobId, execution_stopped: true, producer_stopped: true,
          namespace_verified: true, remaining: [], error: null, fence: "terminal_result", ownership_basis: "recorded_execution_namespace" });
        expect(stop.proof_signature).toBe(analysisContentHash(stop.proof));
        expect(stop.proof_time_matches).toBe(true);
      }
      expect(preview.plan.frameCount).toBe(2); expect(f.input.proof.expectedSourceTimes).toEqual(["1.2500", "2.5"]);
      expect(f.putFile).not.toHaveBeenCalled(); expect(await scientificState(f)).toEqual(science);
      const registered = await register(f, { mode: "apply", expectedSignature: preview.plan.signature });
      expect(registered.idempotent).toBe(false); expect(registered.media).toHaveLength(4);
      expect(f.putFile).toHaveBeenCalledTimes(4); expect(f.reads).toHaveLength(4);
      for (const media of registered.media) {
        const file = registered.plan.files.find(file => file.field === media.field && file.kind === media.kind)!;
        expect(media).toMatchObject({ resultId: f.resultId, resultAttemptId: f.attemptId, role: "instantaneous",
          storageKey: file.storageKey, sha256: file.sha256, byteSize: file.byteSize, mimeType: file.mimeType,
          frameCount: file.frameCount, durationS: file.durationS, evidenceSha256: diagnosticSha(f.manifestBytes),
          renderProfileKey: preview.plan.renderProfileKey, colorScaleId: null, colorScaleVersion: null,
          scaleVmin: null, scaleVmax: null, scalePolicy: null, engineUrl: null });
        const [binding] = await f.db.execute(sql`SELECT b.local_storage_key,b.state,u.state AS upload_state,blob.*
          FROM result_media_storage_bindings b JOIN result_media_blobs blob ON blob.id=b.blob_id
          JOIN result_media_storage_uploads u ON u.result_media_id=b.result_media_id WHERE b.result_media_id=${media.id}::uuid`);
        expect(binding).toMatchObject({ local_storage_key: file.storageKey, state: "pending", upload_state: "bound",
          generation: diagnosticGeneration, sha256: file.sha256, mime_type: file.mimeType });
        expect(Number(binding.byte_size)).toBe(file.byteSize);
      }
      const committed = await mediaState(f), ids = registered.media.map(row => row.id).sort();
      for (const mode of ["dry-run", "apply"] as const) {
        const replay = await register(f, { mode, expectedSignature: preview.plan.signature });
        expect(replay.idempotent).toBe(true); expect(replay.plan.signature).toBe(preview.plan.signature);
        expect(replay.media.map(row => row.id).sort()).toEqual(ids);
        expect(await mediaState(f)).toEqual(committed);
      }
      expect(f.putFile).toHaveBeenCalledTimes(4); expect(f.reads).toHaveLength(12);
      expect(await scientificState(f)).toEqual(science);
      expect(await f.db.select().from(schema.resultMedia).where(sql`${schema.resultMedia.id} IN (${sql.join(untouched.map(row => sql`${row.id}::uuid`), sql`,`)})`).orderBy(schema.resultMedia.id))
        .toEqual([...untouched].sort((a, b) => a.id.localeCompare(b.id)));
    }, { queuedOrigin });
  });

  it("registers one genuine saved state as stills without inventing video, velocity or turbulence", async () => {
    await withRecordedRegistrationFixture(client.db, async f => {
      const science = await scientificState(f), registered = await apply(f);
      expect(registered.plan.frameCount).toBe(1); expect(registered.media).toHaveLength(2);
      expect(registered.media.every(row => row.kind === "image" && row.frameCount === 1 && row.durationS === null)).toBe(true);
      expect(registered.media.map(row => row.field).sort()).toEqual(["pressure", "pressure_coefficient"]);
      expect(await scientificState(f)).toEqual(science);
    }, { singleState: true });
  });

  it.each(["result", "attempt", "generation", "setup", "provenance", "archive", "source manifest", "source bytes", "source time spelling"])(
    "refuses a mismatched %s authority before uploads", async pin => {
      await withRecordedRegistrationFixture(client.db, async f => {
        const proof = { ...f.input.proof };
        const overrides: Partial<RecordedDiagnosticRegistrationOptions> = { proof };
        if (pin === "result") overrides.resultId = randomUUID();
        if (pin === "attempt") overrides.attemptId = f.selectedAttemptId;
        if (pin === "generation") overrides.archiveGeneration = "9007199254740993124";
        if (pin === "setup") overrides.expectedSetupSha256 = diagnosticSha("different setup");
        if (pin === "provenance") proof.expectedProvenanceSignature = diagnosticSha("different provenance");
        if (pin === "archive") proof.expectedArchiveSha256 = diagnosticSha("different archive");
        if (pin === "source manifest") proof.expectedSourceManifestSha256 = diagnosticSha("different manifest");
        if (pin === "source bytes") overrides.sourceManifestBytes = Buffer.from(f.manifestBytes.toString().replace("files", "other"));
        if (pin === "source time spelling") proof.expectedSourceTimes = ["1.25", "2.5"];
        await assertRefusedWithoutWrites(f, overrides);
        expect(f.verify).not.toHaveBeenCalled();
      });
    },
  );

  it.each(["selected", "classified", "successful attempt", "polar-eligible attempt", "private benchmark", "cancelled generation", "stale plan", "unlinked evidence", "foreign public execution", "wrong request snapshot", "ambiguous manifest"])(
    "refuses %s database state rather than repairing authority", async fault => {
      await withRecordedRegistrationFixture(client.db, async f => {
        if (fault === "selected") await f.db.update(schema.results).set({ currentResultAttemptId: f.attemptId }).where(eq(schema.results.id, f.resultId));
        if (fault === "successful attempt") await f.db.update(schema.resultAttempts).set({ status: "done" }).where(eq(schema.resultAttempts.id, f.attemptId));
        if (fault === "polar-eligible attempt") await f.db.update(schema.resultAttempts).set({ validForPolar: true }).where(eq(schema.resultAttempts.id, f.attemptId));
        if (fault === "classified") await f.db.execute(sql`INSERT INTO result_classifications(result_attempt_id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,classifier_version,state,region,confidence,reasons)
          VALUES(${f.attemptId}::uuid,${f.airfoilId}::uuid,${f.revisionId}::uuid,-4,'urans','recorded-registration-refusal','rejected','unknown',1,ARRAY['failed-solver'])`);
        if (fault === "private benchmark") await f.db.execute(sql`UPDATE progressive_generations SET benchmark_only=true WHERE id=${f.scope.generationId}::uuid`);
        if (fault === "cancelled generation") await f.db.execute(sql`UPDATE progressive_generations SET status='cancelled' WHERE id=${f.scope.generationId}::uuid`);
        if (fault === "stale plan") {
          const planId = randomUUID();
          await f.db.execute(sql`INSERT INTO sim_campaign_plan_revisions(id,campaign_id,revision_number,kind,plan,summary)
            VALUES(${planId}::uuid,${f.scope.campaignId}::uuid,2,'edit','{}','{}')`);
          await f.db.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=${planId}::uuid WHERE id=${f.scope.campaignId}::uuid`);
        }
        if (fault === "unlinked evidence") await f.db.execute(sql`DELETE FROM progressive_cfd_evidence WHERE result_attempt_id=${f.attemptId}::uuid`);
        if (fault === "foreign public execution") await f.db.execute(sql`UPDATE progressive_cfd_attempts SET sim_job_id=NULL WHERE token=${f.scope.units[0].token}::uuid`);
        if (fault === "wrong request snapshot") await f.db.execute(sql`UPDATE sim_jobs SET request_payload=request_payload || '{"setupSnapshot":{}}'::jsonb WHERE id=${f.jobId}::uuid`);
        if (fault === "ambiguous manifest") {
          const [original] = await f.db.select().from(schema.solverEvidenceArtifacts).where(eq(schema.solverEvidenceArtifacts.id, f.manifestId));
          await f.db.insert(schema.solverEvidenceArtifacts).values({ ...original, id: randomUUID(), storageKey: `${f.attemptId}/another-manifest.json` });
        }
        await assertRefusedWithoutWrites(f); expect(f.verify).not.toHaveBeenCalled();
      });
    },
  );

  it.each(["bundle method", "manifest method", "member method", "archive generation", "incomplete members", "invented field", "omitted field"])("refuses %s original evidence or output", async fault => {
    const options = fault === "bundle method" ? { bundleMethod: "openfoam.rans" }
      : fault === "manifest method" ? { manifestMethod: "openfoam.rans" }
      : fault === "member method" ? { memberMethod: "openfoam.rans" }
      : fault === "archive generation" ? { blobGeneration: "9007199254740993124" }
      : fault === "incomplete members" ? { omitMember: true }
      : fault === "invented field" ? { renderedFields: ["p", "k"] } : { rawFields: ["p", "k"], renderedFields: ["p"] };
    await withRecordedRegistrationFixture(client.db, f => assertRefusedWithoutWrites(f), options);
  });

  it("refuses queued labels without every exact terminal progressive proof, without changing history or visibility", async () => {
    await withRecordedRegistrationFixture(client.db, async f => {
      const mutations: Array<[string, SQL]> = [
        ["outstanding cell", sql`UPDATE results SET status='queued' WHERE id=${f.resultId}::uuid`],
        ["live cell", sql`UPDATE results SET status='running' WHERE id=${f.resultId}::uuid`],
        ["completed cell", sql`UPDATE results SET status='done' WHERE id=${f.resultId}::uuid`],
        ["selected attempt", sql`UPDATE results SET current_result_attempt_id=${f.attemptId}::uuid WHERE id=${f.resultId}::uuid`],
        ["outstanding attempt", sql`UPDATE result_attempts SET status='queued' WHERE id=${f.attemptId}::uuid`],
        ["live attempt", sql`UPDATE result_attempts SET status='running' WHERE id=${f.attemptId}::uuid`],
        ["eligible attempt", sql`UPDATE result_attempts SET valid_for_polar=true WHERE id=${f.attemptId}::uuid`],
        ["live job", sql`UPDATE sim_jobs SET status='running' WHERE id=${f.jobId}::uuid`],
        ["completed job", sql`UPDATE sim_jobs SET status='done' WHERE id=${f.jobId}::uuid`],
        ["live engine", sql`UPDATE sim_jobs SET engine_state='running' WHERE id=${f.jobId}::uuid`],
        ["completed engine", sql`UPDATE sim_jobs SET engine_state='completed' WHERE id=${f.jobId}::uuid`],
        ["unknown engine", sql`UPDATE sim_jobs SET engine_state=NULL WHERE id=${f.jobId}::uuid`],
        ["uningested job", sql`UPDATE sim_jobs SET "ingestedAt"=NULL WHERE id=${f.jobId}::uuid`],
        ["foreign engine", sql`UPDATE sim_jobs SET engine_job_id=${randomUUID()} WHERE id=${f.jobId}::uuid`],
        ["undelivered evidence", sql`DELETE FROM progressive_cfd_evidence WHERE result_attempt_id=${f.attemptId}::uuid`],
        ["changed evidence signature", replaceQueuedReceipt(f, "evidence", sql`jsonb_build_object('evidence_signature',${diagnosticSha("foreign evidence")}::text)`)],
        ["live owner", sql`UPDATE progressive_cfd_attempts SET outcome='running' WHERE token=${f.scope.units[0].token}::uuid`],
        ["completed owner", sql`UPDATE progressive_cfd_attempts SET outcome='complete' WHERE token=${f.scope.units[0].token}::uuid`],
        ["unfinished owner", sql`UPDATE progressive_cfd_attempts SET finished_at=NULL WHERE token=${f.scope.units[0].token}::uuid`],
        ["unstarted owner", sql`UPDATE progressive_cfd_attempts SET active_seconds=0 WHERE token=${f.scope.units[0].token}::uuid`],
        ["unlinked owner", sql`UPDATE progressive_cfd_attempts SET sim_job_id=NULL WHERE token=${f.scope.units[0].token}::uuid`],
        ["pending unit", sql`UPDATE progressive_cfd_units SET state='pending' WHERE id=${f.scope.units[0].id}::uuid`],
        ["leased unit", sql`UPDATE progressive_cfd_units SET state='leased',lease_token=${f.scope.units[0].token}::uuid,
          lease_owner='live owner',lease_until=clock_timestamp()+interval '1 hour' WHERE id=${f.scope.units[0].id}::uuid`],
        ["non-precise work", sql`UPDATE progressive_work SET stage=2 WHERE id=${f.scope.units[0].workId}::uuid`],
        ["missing stop", sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${f.jobId}::uuid`],
        ["foreign stop", replaceQueuedReceipt(f, "stop", sql`jsonb_build_object('engine_job_id',${randomUUID()}::text)`)],
        ["changed stop signature", replaceQueuedReceipt(f, "stop", sql`jsonb_build_object('proof_signature',${diagnosticSha("foreign stop")}::text)`)],
        ["unstopped producer", replaceQueuedReceipt(f, "stop", sql`jsonb_build_object('proof',jsonb_set(original.value->'proof','{producer_stopped}','false'))`)],
        ["foreign stop proof", replaceQueuedReceipt(f, "stop", sql`jsonb_build_object('proof',jsonb_set(original.value->'proof','{job_id}',to_jsonb(${randomUUID()}::text)))`)],
        ["foreign assignment", sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{progressive,executionId}',to_jsonb(${randomUUID()}::text)) WHERE id=${f.jobId}::uuid`],
        ["unassigned owner token", sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{progressive,tokens}','[]') WHERE id=${f.jobId}::uuid`],
        ["private benchmark", sql`UPDATE progressive_generations SET benchmark_only=true WHERE id=${f.scope.generationId}::uuid`],
        ["rejected evidence", sql`INSERT INTO result_classifications(result_attempt_id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,classifier_version,state,region,confidence,reasons)
          VALUES(${f.attemptId}::uuid,${f.airfoilId}::uuid,${f.revisionId}::uuid,-4,'urans','queued-registration-refusal','rejected','unknown',1,ARRAY['failed-solver'])`],
        ...["cl", "cd", "cm"].flatMap(field => [null, "NaN", "Infinity", "-Infinity"].map(value =>
          [`${field}=${value}`, sql`UPDATE result_attempts SET ${sql.identifier(field)}=${value}::float8 WHERE id=${f.attemptId}::uuid`] as [string, SQL])),
      ];
      // Reuse the same genuine setup, changing one fact in a savepoint each
      // time. Every refusal must preserve its complete scientific/media state.
      for (const [label, mutation] of mutations) {
        const rollback = new Error(`restore queued-origin refusal: ${label}`);
        try {
          await f.db.transaction(async rawTx => {
            const db = rawTx as unknown as typeof f.db;
            await db.execute(mutation);
            await assertRefusedWithoutWrites({ ...f, db, input: { ...f.input, db } });
            expect(f.verify, label).not.toHaveBeenCalled();
            throw rollback;
          });
        } catch (error) {
          if (error !== rollback) throw new Error(`Queued-origin refusal failed: ${label}`, { cause: error });
        }
      }
      // Refusing one changed candidate must not poison the genuine candidate.
      expect((await register(f)).plan.frameCount).toBe(2);
    }, { queuedOrigin: true });
  });

  it("refuses an owner whose immutable unit was created for a different alpha", async () => {
    await withRecordedRegistrationFixture(client.db, async f => {
      await assertRefusedWithoutWrites(f, {}, /one exact finished failed progressive owner/);
      expect(f.verify).not.toHaveBeenCalled();
    }, { queuedOrigin: true, queuedUnitAoaDeg: -3 });
  });

  it("keeps native queued evidence, stop and unit scope immutability enforced", async () => {
    await withRecordedRegistrationFixture(client.db, async f => {
      const science = await scientificState(f), media = await mediaState(f);
      for (const [mutation, message] of [
        [sql`UPDATE progressive_cfd_evidence SET solver_active_seconds=solver_active_seconds+1 WHERE result_attempt_id=${f.attemptId}::uuid`,
          "progressive artifacts and sealed scope are immutable"],
        [sql`UPDATE progressive_cfd_execution_stops SET observed_at=observed_at+interval '1 second' WHERE sim_job_id=${f.jobId}::uuid`,
          "progressive artifacts and sealed scope are immutable"],
        [sql`UPDATE progressive_cfd_units SET aoa_deg=-3 WHERE id=${f.scope.units[0].id}::uuid`,
          "CFD unit scope and numerical recipe are immutable"],
      ] as const) {
        await expect(f.db.transaction(rawTx => (rawTx as unknown as typeof f.db).execute(mutation))).rejects.toThrow(message);
        expect(await scientificState(f)).toEqual(science);
        expect(await mediaState(f)).toEqual(media);
      }
      expect(f.putFile).not.toHaveBeenCalled(); expect(f.verify).not.toHaveBeenCalled();
      expect((await register(f)).plan.frameCount).toBe(2);
    }, { queuedOrigin: true });
  });

  it.each(["evidence", "execution", "unit", "work", "generation", "campaign", "stop"])(
    "requires a new queued-origin preview after the %s row changes while remaining eligible", async row => {
      await withRecordedRegistrationFixture(client.db, async f => {
        const preview = await register(f);
        await f.db.execute(queuedOwnerDrift(f, row));
        const fresh = await register(f);
        expect(fresh.plan.contextSha256).not.toBe(preview.plan.contextSha256);
        expect(fresh.plan.signature).not.toBe(preview.plan.signature);
        await assertRefusedWithoutWrites(f, { mode: "apply", expectedSignature: preview.plan.signature }, /dry-run signature changed/);
        expect(f.putFile).not.toHaveBeenCalled();
      }, { queuedOrigin: true });
    },
  );

  it("requires a fresh exact preview signature before the first immutable upload", async () => {
    await withRecordedRegistrationFixture(client.db, async f => {
      await assertRefusedWithoutWrites(f, { mode: "apply" });
      await assertRefusedWithoutWrites(f, { mode: "apply", expectedSignature: diagnosticSha("unrelated preview") }, /dry-run signature changed/);
      const preview = await register(f);
      await f.db.update(schema.results).set({ currentResultAttemptId: null }).where(eq(schema.results.id, f.resultId));
      await assertRefusedWithoutWrites(f, { mode: "apply", expectedSignature: preview.plan.signature }, /dry-run signature changed/);
    });
  });

  it("preserves a real running repair claim and refuses diagnostic registration in the same scope", async () => {
    await withRecordedRegistrationFixture(client.db, async f => {
      const claim = await claimedRepair(f);
      const before = await f.db.select().from(schema.resultMediaRepairs).where(eq(schema.resultMediaRepairs.id, claim.id));
      await assertRefusedWithoutWrites(f);
      expect(await f.db.select().from(schema.resultMediaRepairs).where(eq(schema.resultMediaRepairs.id, claim.id))).toEqual(before);
      expect(await claimNextResultMediaRepair(f.db, { resultId: f.resultId })).toBeNull();
    });
  });

  it.each(["selection", "repair claim", "evidence", "execution", "unit", "work", "generation", "campaign", "stop"])("fences a %s that changes after upload without committing partial media", async drift => {
    await withRecordedRegistrationFixture(client.db, async f => {
      const preview = await register(f), before = await mediaState(f), upload = f.putFile.getMockImplementation()!;
      let changed = false, science: unknown;
      f.putFile.mockImplementation(async input => {
        const object = await upload(input);
        if (!changed) {
          changed = true;
          if (drift === "selection") await f.db.update(schema.results).set({ currentResultAttemptId: null }).where(eq(schema.results.id, f.resultId));
          else if (drift === "repair claim") await claimedRepair(f);
          else await f.db.execute(queuedOwnerDrift(f, drift));
          science = await scientificState(f);
        }
        return object;
      });
      await expect(register(f, { mode: "apply", expectedSignature: preview.plan.signature }))
        .rejects.toThrow(/changed since preview|compatible classification and no repair is required/);
      expect(changed).toBe(true); expect(f.putFile).toHaveBeenCalledTimes(preview.plan.files.length);
      expect(await mediaState(f)).toEqual(before); expect(await scientificState(f)).toEqual(science);
      if (drift === "repair claim") expect(await f.db.select().from(schema.resultMediaRepairs).where(eq(schema.resultMediaRepairs.resultId, f.resultId)))
        .toMatchObject([{ state: "running", attemptCount: 1, maxAttempts: 3 }]);
    }, { queuedOrigin: !["selection", "repair claim"].includes(drift) });
  });

  it("rolls back earlier media, blob, binding and upload writes when a later real PG content conflict refuses binding", async () => {
    await withRecordedRegistrationFixture(client.db, async f => {
      const preview = await register(f), last = preview.plan.files[preview.plan.files.length - 1];
      const checksum = new CRC32C(); checksum.update(await readFile(last.absolutePath));
      await f.db.insert(schema.resultMediaBlobs).values({ backend: "gcs", bucket: `diagnostic-media-${f.attemptId}`,
        objectKey: "other-immutable-generation", generation: "9007199254740993124", sha256: last.sha256,
        byteSize: last.byteSize, mimeType: last.mimeType, crc32c: checksum.toString(), verifiedAt: new Date() });
      const before = await mediaState(f), science = await scientificState(f);
      await expect(register(f, { mode: "apply", expectedSignature: preview.plan.signature })).rejects.toThrow(/content identity conflicts with stored object/);
      expect(f.putFile).toHaveBeenCalledTimes(preview.plan.files.length); expect(f.reads).toHaveLength(preview.plan.files.length);
      expect(await mediaState(f)).toEqual(before); expect(await scientificState(f)).toEqual(science);
    });
  });

  it.each(["upload failure", "changed bytes", "missing generation"])("leaves no registry writes after %s", async fault => {
    await withRecordedRegistrationFixture(client.db, async f => {
      const preview = await register(f), science = await scientificState(f), media = await mediaState(f), upload = f.putFile.getMockImplementation()!;
      f.putFile.mockImplementation(async input => {
        if (fault === "upload failure" && f.putFile.mock.calls.length === 2) throw new Error("external upload failed");
        const object = await upload(input);
        if (fault === "changed bytes") f.objects.get(object.objectKey)!.bytes = Buffer.alloc(input.byteSize, 0);
        if (fault === "missing generation") f.objects.delete(object.objectKey);
        return object;
      });
      await expect(register(f, { mode: "apply", expectedSignature: preview.plan.signature })).rejects.toThrow(/external upload failed|media generation bytes changed|missing exact generation/);
      expect(await mediaState(f)).toEqual(media); expect(await scientificState(f)).toEqual(science);
    });
  });

  it.each(["row", "incomplete profile", "binding", "missing object", "corrupt object"])("refuses a conflicting existing %s without replacing it or reuploading", async fault => {
    await withRecordedRegistrationFixture(client.db, async f => {
      const registered = await apply(f), first = registered.media[0];
      if (fault === "row") await f.db.update(schema.resultMedia).set({ width: 17 }).where(eq(schema.resultMedia.id, first.id));
      if (fault === "incomplete profile") await f.db.delete(schema.resultMedia).where(eq(schema.resultMedia.id, first.id));
      if (fault === "binding") await f.db.delete(schema.resultMediaStorageBindings).where(eq(schema.resultMediaStorageBindings.resultMediaId, first.id));
      const object = [...f.objects.values()].find(item => item.object.sha256 === first.sha256)!;
      if (fault === "missing object") f.objects.delete(object.object.objectKey);
      if (fault === "corrupt object") object.bytes = Buffer.alloc(object.bytes.length, 0);
      await assertRefusedWithoutWrites(f, { mode: "apply", expectedSignature: registered.plan.signature },
        /existing diagnostic media differs|existing diagnostic profile is incomplete|no exact immutable storage binding|missing exact generation|media generation bytes changed/);
    });
  });

  it.each(["generation", "size", "MIME type", "content encoding", "CRC32C"])("refuses changed GCS %s on replay without registry changes", async fault => {
    await withRecordedRegistrationFixture(client.db, async f => {
      const registered = await apply(f), object = [...f.objects.values()][0].object;
      const metadata = fault === "generation" ? { generation: "9007199254740993124" }
        : fault === "size" ? { size: String(object.byteSize + 1) }
        : fault === "MIME type" ? { contentType: "application/octet-stream" }
        : fault === "content encoding" ? { contentEncoding: "gzip" }
        : { crc32c: object.crc32c === "AAAAAA==" ? "AQAAAA==" : "AAAAAA==" };
      f.metadataOverrides.set(object.objectKey, metadata);
      await assertRefusedWithoutWrites(f, { mode: "apply", expectedSignature: registered.plan.signature }, /media generation metadata changed/);
    });
  });

  it("keeps the existing recorded-state and uint64 generation limits before external work", async () => {
    await withRecordedRegistrationFixture(client.db, async f => {
      for (const expectedSourceTimes of [[], ["0"], ["2.5", "1.2500"], Array.from({ length: 221 }, (_, index) => String(index + 1))])
        await assertRefusedWithoutWrites(f, { proof: { ...f.input.proof, expectedSourceTimes } }, /existing frame limit/);
      await assertRefusedWithoutWrites(f, { archiveGeneration: "18446744073709551616" }, /require exact result\/attempt/);
      expect(f.verify).not.toHaveBeenCalled();
    });
  });

  it("authenticates every original archive-verifier response pin before reading or uploading media", async () => {
    await withRecordedRegistrationFixture(client.db, async f => {
      const verify = f.verify.getMockImplementation()!;
      for (const pin of ["state", "remote", "manifestSha256", "manifestByteSize", "manifestMemberSetSha256", "manifestMemberCount"] as const) {
        f.verify.mockImplementationOnce(async request => {
          const proof = await verify(request);
          if (pin === "state") return { ...proof, state: "incomplete" } as unknown as typeof proof;
          if (pin === "remote") return { ...proof, remote: { ...proof.remote, generation: "9007199254740993124" } };
          if (pin === "manifestSha256" || pin === "manifestMemberSetSha256") return { ...proof, [pin]: diagnosticSha("mismatched verifier receipt") };
          return { ...proof, [pin]: proof[pin] + 1 };
        });
        await assertRefusedWithoutWrites(f, {}, /fresh GCS verification did not authenticate/);
      }
    });
  });

  it("uses the real result evidence advisory fence and refuses an occupied lock before external work", async () => {
    await withRecordedRegistrationFixture(client.db, async f => {
      await client.db.transaction(async contender => {
        await acquireResultEvidenceLock(contender as unknown as typeof f.db, f.resultId);
        let failure: unknown;
        try { await register(f); } catch (error) { failure = error; }
        expect(failure).toBeDefined();
        const pg = failure as { code?: string; cause?: { code?: string } };
        expect(pg.cause?.code ?? pg.code).toBe("55P03");
        expect(f.verify).not.toHaveBeenCalled(); expect(f.putFile).not.toHaveBeenCalled();
      });
      await register(f);
      await client.db.transaction(async contender => {
        const [row] = await contender.execute(sql`SELECT pg_try_advisory_xact_lock(hashtextextended(${`result-evidence:${f.resultId}`},0)) AS acquired`);
        expect(row.acquired).toBe(false);
      });
    });
  }, 20_000);

  it("refuses changed local output on apply and keeps all solver evidence unchanged", async () => {
    await withRecordedRegistrationFixture(client.db, async f => {
      const preview = await register(f), media = await mediaState(f), science = await scientificState(f);
      await writeFile(join(f.directory, "pressure.png"), Buffer.from("modified output"), { mode: 0o600 });
      await expect(register(f, { mode: "apply", expectedSignature: preview.plan.signature })).rejects.toThrow(/artifact bytes differ/);
      expect(f.putFile).not.toHaveBeenCalled(); expect(await mediaState(f)).toEqual(media); expect(await scientificState(f)).toEqual(science);
    });
  });
});
