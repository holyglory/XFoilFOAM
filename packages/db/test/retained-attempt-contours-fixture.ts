import { createHash, randomUUID } from "node:crypto";
import { deflateSync } from "node:zlib";
import { eq, sql, type SQL } from "drizzle-orm";
import { expect } from "vitest";
import type { DB } from "../src/client";
import { parseEvidenceManifest } from "../src/evidence-archive-manifest";
import { assertAttemptSourcePins, loadAttemptSourcePins, prepareAttemptSources } from "../src/attempt-receipt-source";
import { readProgressiveRemoteEvidenceReceipt } from "../src/progressive-remote-evidence-receipts";
import { progressiveRetentionReader } from "../src/progressive-remote-retention";
import { storeProgressiveRemoteReport } from "../src/progressive-remote-reports";
import { resolveStoredProgressiveReport } from "../src/progressive-report-reader";
import {
  prepareRetainedAttemptContourScope,
  registerRetainedAttemptContours,
  registerRetainedContourSource,
  readRetainedContourSource,
  readRetainedAttemptContours,
  readRetainedAttemptContour,
  RETAINED_ATTEMPT_CONTOUR_OBJECT_PREFIX,
  type RetainedAttemptContourImageInput,
  type RetainedAttemptContourImportInput,
  type VerifiedRetainedAttemptContourObject,
} from "../src/retained-attempt-contours";
import { ALL_IMAGE_FIELDS, retainedAttemptContours } from "../src/schema";
import { progressiveArchiveManifestBytes } from "./progressive-archive-data";

const sha256 = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");

function crc(bytes: Buffer, polynomial: number) {
  let value = 0xffffffff;
  for (const byte of bytes) {
    value ^= byte;
    for (let bit = 0; bit < 8; bit++)
      value = (value >>> 1) ^ ((value & 1) ? polynomial : 0);
  }
  const result = Buffer.alloc(4);
  result.writeUInt32BE((value ^ 0xffffffff) >>> 0);
  return result;
}

/** Real, fully decodable PNGs for this isolated integration fixture only.
 * Source transport/decoding and GCS readback are verified by the IO suite;
 * the DB boundary consumes the resulting exact verified-object identities. */
function png(index: number) {
  const chunk = (name: string, data: Buffer) => {
    const body = Buffer.concat([Buffer.from(name), data]);
    const size = Buffer.alloc(4);
    size.writeUInt32BE(data.length);
    return Buffer.concat([size, body, crc(body, 0xedb88320)]);
  };
  const header = Buffer.alloc(13);
  header.writeUInt32BE(990, 0);
  header.writeUInt32BE(660, 4);
  header[8] = 8; // Eight-bit grayscale; one filter byte precedes each row.
  const scanlines = Buffer.alloc(991 * 660, index * 29);
  for (let row = 0; row < 660; row++) scanlines[row * 991] = 0;
  return Buffer.concat([
    Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]),
    chunk("IHDR", header), chunk("IDAT", deflateSync(scanlines)), chunk("IEND", Buffer.alloc(0)),
  ]);
}

export function retainedAttemptContourSourceFixture(input: {
  executionId: string;
  caseSlug: string;
  aoaDeg: number;
  sourceInstanceId: string;
  remoteResultId: string;
  remoteResultAttemptId: string;
  originalPaths?: { speedMps: number; chordM: number; scaled: boolean };
}) {
  const root = `jobs/${input.executionId}/cases/${input.caseSlug}/${input.originalPaths ? "a0" : `aoa_${input.aoaDeg}`}/`;
  const bytes = ALL_IMAGE_FIELDS.map((_field, index) => png(index));
  const images: RetainedAttemptContourImageInput[] = ALL_IMAGE_FIELDS.map((field, index) => ({
    remoteMediaId: randomUUID(), field, role: "instantaneous",
    originalPath: `${root}${(input.originalPaths ? input.originalPaths.scaled : index % 2) ? "evidence/scaled_media/default_v1_zoom2/v16" : "images"}/${field}.png`,
    mimeType: "image/png", sha256: sha256(bytes[index]), byteSize: bytes[index].byteLength,
    width: 990, height: 660, metadata: { renderer: "retained-source-fixture", noShedding: true, field },
  }));
  // Keep the legacy proof family. Real older engine manifests only name paths;
  // their media UUIDs and hashes are authenticated later by the registered HZ
  // worker, never inserted into these original bytes.
  const manifestBytes = Buffer.from(JSON.stringify({
    ...JSON.parse(progressiveArchiveManifestBytes.toString("utf8")),
    ...(input.originalPaths ? {
      aoaDeg: input.aoaDeg, speedMps: input.originalPaths.speedMps, chordM: input.originalPaths.chordM, unsteady: false,
      media: { instantaneous: Object.fromEntries(ALL_IMAGE_FIELDS.map(field => [field, `a0/images/${field}.png`])) },
    } : { originalSource: input, retainedMedia: images }),
  }));
  return {
    identity: { executionId: input.executionId, caseSlug: input.caseSlug, aoaDeg: input.aoaDeg,
      sourceInstanceId: input.sourceInstanceId, remoteResultId: input.remoteResultId,
      remoteResultAttemptId: input.remoteResultAttemptId },
    originalPaths: input.originalPaths !== undefined,
    images,
    bytes,
    originalPath: `${root}evidence/evidence_manifest.json`,
    manifestBytes,
    manifestSha256: sha256(manifestBytes),
    memberSet: parseEvidenceManifest(manifestBytes).memberSet,
    objects: images.map((image, index): VerifiedRetainedAttemptContourObject => ({
      remoteMediaId: image.remoteMediaId, backend: "gcs", bucket: "isolated-retained-contours",
      objectKey: `${RETAINED_ATTEMPT_CONTOUR_OBJECT_PREFIX}/sha256/${image.sha256.slice(0, 2)}/${image.sha256}`,
      generation: "9007199254740993123", crc32c: crc(bytes[index], 0x82f63b78).toString("base64"),
      mimeType: "image/png", sha256: image.sha256, byteSize: image.byteSize,
      width: 990, height: 660, verifiedAt: new Date().toISOString(),
    })),
  };
}

/** Fixed fixture stages only: never copy SQL, parameters or source credentials
 * into a diagnostic hint. Preserve the actual failure as the error cause. */
export function retainedContourFixtureError(stage: string, cause: unknown) {
  return new Error(`Retained contour fixture failed at ${stage}`, { cause });
}

async function rollback(db: DB, stage: string, run: (connection: DB) => Promise<void>) {
  const sentinel = new Error("Restore retained contour integration fixture");
  try {
    await db.transaction(async transaction => {
      await run(transaction as unknown as DB);
      throw sentinel;
    });
  } catch (error) {
    if (error === sentinel) return;
    throw retainedContourFixtureError(stage, error);
  }
  throw new Error("Retained contour fixture did not roll back");
}

async function protectedState(db: DB, input: RetainedAttemptContourImportInput) {
  const s = input.scope, job = s.delivery.engineJobId;
  const queries = [
    sql`SELECT to_jsonb(r) AS row FROM results r WHERE r.id=${s.resultId}::uuid`,
    sql`SELECT to_jsonb(a) AS row FROM result_attempts a WHERE a.sim_job_id=${job}::uuid ORDER BY a.id`,
    sql`SELECT to_jsonb(j) AS row FROM sim_jobs j WHERE j.id=${job}::uuid`,
    sql`SELECT to_jsonb(p) AS row FROM sync_sweep_promises p WHERE p.id=${s.delivery.promiseId}::uuid`,
    sql`SELECT to_jsonb(p) AS row FROM sync_sweep_promise_points p WHERE p.promise_id=${s.delivery.promiseId}::uuid ORDER BY p.id`,
    sql`SELECT to_jsonb(r) AS row FROM progressive_remote_evidence_receipts r WHERE r.sim_job_id=${job}::uuid ORDER BY r.point_content_signature`,
    sql`SELECT to_jsonb(r) AS row FROM progressive_remote_reports r WHERE r.sim_job_id=${job}::uuid ORDER BY r.sequence`,
    sql`SELECT to_jsonb(a) AS row FROM progressive_cfd_attempts a WHERE a.unit_id IN
      (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${job}::uuid) ORDER BY a.token`,
    sql`SELECT to_jsonb(u) AS row FROM progressive_cfd_units u WHERE u.id IN
      (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${job}::uuid) ORDER BY u.id`,
    sql`SELECT to_jsonb(w) AS row FROM progressive_work w WHERE w.generation_id IN
      (SELECT id FROM progressive_generations WHERE campaign_id=${s.campaignId}::uuid) ORDER BY w.id`,
    sql`SELECT to_jsonb(c) AS row FROM result_classifications c WHERE c.result_attempt_id IN
      (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid) ORDER BY c.result_attempt_id`,
    sql`SELECT to_jsonb(c) AS row FROM result_canonical_selections c WHERE c.result_attempt_id IN
      (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid) ORDER BY c.result_attempt_id`,
    sql`SELECT to_jsonb(e) AS row FROM progressive_cfd_evidence e WHERE e.result_attempt_id IN
      (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid) ORDER BY e.result_attempt_id`,
    sql`SELECT to_jsonb(e) AS row FROM progressive_cfd_evidence_reuses e WHERE e.source_result_attempt_id IN
      (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid) ORDER BY e.source_result_attempt_id`,
    sql`SELECT to_jsonb(e) AS row FROM progressive_polar_model_evidence e WHERE e.result_attempt_id IN
      (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid) ORDER BY e.result_attempt_id`,
    sql`SELECT to_jsonb(m) AS row FROM progressive_polar_models m WHERE m.prediction_id IN
      (SELECT prediction.id FROM neuralfoil_predictions prediction JOIN progressive_generation_targets target
        ON target.target_id=prediction.target_id JOIN progressive_generations generation ON generation.id=target.generation_id
        WHERE generation.campaign_id=${s.campaignId}::uuid) ORDER BY m.id`,
    sql`SELECT to_jsonb(m) AS row FROM result_media m WHERE m.result_id=${s.resultId}::uuid ORDER BY m.id`,
    sql`SELECT to_jsonb(a) AS row FROM solver_evidence_artifacts a WHERE a.result_id=${s.resultId}::uuid ORDER BY a.id`,
    sql`SELECT to_jsonb(a) AS row FROM solver_evidence_archives a WHERE a.result_id=${s.resultId}::uuid ORDER BY a.id`,
    sql`SELECT to_jsonb(m) AS row FROM solver_evidence_artifact_members m
      WHERE m.archive_id=${s.custody.canonical.archiveId}::uuid ORDER BY m.member_path`,
    sql`SELECT to_jsonb(u) AS row FROM sync_brokered_evidence_uploads u WHERE u.id=${s.custody.brokeredUploadId}::uuid`,
    sql`SELECT enabled,remote_solver_enabled,remote_solver_transfer_paused FROM sync_api_settings WHERE id=1`,
  ];
  const state = [];
  for (const query of queries) state.push([...(await db.execute(query))]);
  return state;
}

async function readOriginalContourReport(db: DB, input: RetainedAttemptContourImportInput) {
  const { delivery, receipt } = input.scope;
  // `report` is also a JSONB column: passing an unqualified alias can pass
  // that envelope instead of the storage row. Cold headers also require the
  // genuine archive reader and the original signed sequence/signature.
  const [stored] = await db.execute(sql`SELECT public.resolve_progressive_report(to_jsonb(r.*)) AS report,r.content_signature
    FROM progressive_remote_reports r WHERE r.sim_job_id=${delivery.engineJobId}::uuid
      AND r.sequence=${receipt.sequence} AND r.content_signature=${delivery.progressiveEvidence.reportContentSignature}`);
  expect(stored).toMatchObject({ content_signature: delivery.progressiveEvidence.reportContentSignature });
  const report = await resolveStoredProgressiveReport(db, "remote", stored, delivery.engineJobId);
  expect(report).toMatchObject({ version: 1, executionId: delivery.engineJobId,
    solverId: delivery.solverId, promiseId: delivery.promiseId, sequence: receipt.sequence });
  return report;
}

/** Real SQL source registration/readback, with the same closed receipt and
 * archive as the importer. No asserted source hash substitutes for ownership. */
async function verifyRegisteredSource(db: DB, input: RetainedAttemptContourImportInput) {
  const s = input.scope;
  const rows = async (connection: DB) => [...await connection.execute(sql`SELECT to_jsonb(source) AS row
    FROM retained_contour_sources source WHERE result_attempt_id=${s.resultAttemptId}::uuid ORDER BY source.result_attempt_id`)];
  // A real missing-column error must survive two savepoint rollbacks, with
  // fixed stage hints and the original PostgreSQL failure still attached.
  let originalFailure: unknown;
  const reportedFailure = await rollback(db, "nested rollback diagnostics", connection =>
    rollback(connection, "missing-column diagnostics", async nested => {
      try {
        await nested.execute(sql`SELECT retained_contour_fixture_missing_column`);
      } catch (error) {
        originalFailure = error;
        throw error;
      }
    })).catch((error: unknown) => error);
  expect(reportedFailure).toMatchObject({
    message: "Retained contour fixture failed at nested rollback diagnostics",
    cause: { message: "Retained contour fixture failed at missing-column diagnostics", cause: expect.any(Error) },
  });
  expect(((reportedFailure as Error).cause as Error).cause).toBe(originalFailure);
  expect(originalFailure).toMatchObject({ code: "42703" });
  await rollback(db, "DB registered-source journey", async connection => {
    const before = await protectedState(connection, input);
    expect(await rows(connection)).toEqual([]);
    await expect(readRetainedContourSource(connection, input)).rejects.toThrow();
    for (const [solver, instance] of [[randomUUID(), s.sourceInstanceId], [s.delivery.solverId, "foreign-instance"]]) {
      await expect(registerRetainedContourSource(connection, input, solver, instance)).rejects.toThrow("Authenticated");
      expect(await rows(connection)).toEqual([]);
    }
    let raced = false;
    const racing = new Proxy(connection, { get(target, property) {
      if (property === "transaction") return (run: (transaction: DB) => Promise<unknown>) =>
        target.transaction(async transaction => {
          const current = transaction as unknown as DB;
          await current.execute(sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp()
            WHERE id=${s.delivery.solverId}::uuid`);
          raced = true;
          return run(current);
        });
      const value = Reflect.get(target, property);
      return typeof value === "function" ? value.bind(target) : value;
    } });
    // Only rejection after the revocation exercises the ownership race.
    // Keep an earlier failure (including the original SQL state) actionable.
    const refusal = await registerRetainedContourSource(racing, input, s.delivery.solverId, s.sourceInstanceId)
      .then(() => null, (cause: unknown) => {
        if (!raced) throw retainedContourFixtureError("before registered-source revocation", cause);
        return cause;
      });
    expect(raced).toBe(true);
    expect(refusal).toBeInstanceOf(Error);
    expect(await rows(connection)).toEqual([]);
    expect(await protectedState(connection, input)).toEqual(before);
    const registered = await registerRetainedContourSource(connection, input, s.delivery.solverId, s.sourceInstanceId);
    expect(registered).toEqual({ version: 1, sourceSha256: expect.stringMatching(/^[a-f0-9]{64}$/) });
    const stored = await rows(connection);
    expect(stored).toHaveLength(1);
    expect(stored[0].row).toMatchObject({ source_sha256: registered.sourceSha256,
      result_attempt_id: s.resultAttemptId, input: expect.objectContaining({ scope: input.scope }) });
    expect(await readRetainedContourSource(connection, input)).toEqual(registered);
    const reordered = structuredClone(input);
    reordered.images = [...reordered.images].reverse();
    expect(await registerRetainedContourSource(connection, reordered, s.delivery.solverId, s.sourceInstanceId)).toEqual(registered);
    expect(await readRetainedContourSource(connection, reordered)).toEqual(registered);
    await expect(readRetainedContourSource(racing, input)).rejects.toThrow();
    expect(await rows(connection)).toEqual(stored);
    await rollback(connection, "DB registered-source report alias", async aliasConnection => {
      const report = structuredClone(await readOriginalContourReport(aliasConnection, input));
      report.sequence++;
      const published = await storeProgressiveRemoteReport(aliasConnection, { executionId: report.executionId,
        solverId: report.solverId, promiseId: report.promiseId, report });
      const alias = structuredClone(input);
      alias.scope.delivery.progressiveEvidence.sequence = report.sequence;
      alias.scope.delivery.progressiveEvidence.reportContentSignature = published.contentSignature;
      alias.scope.receipt.sequence = report.sequence;
      await expect(readRetainedContourSource(aliasConnection, alias)).rejects.toThrow();
      await expect(registerRetainedContourSource(aliasConnection, alias, s.delivery.solverId, s.sourceInstanceId)).rejects.toThrow();
      expect(await readProgressiveRemoteEvidenceReceipt(aliasConnection, s.delivery)).toEqual(s.receipt);
      expect(await rows(aliasConnection)).toEqual(stored);
    });
    const changes: Array<[string, (value: RetainedAttemptContourImportInput) => void]> = [
      ["receipt alias", value => { value.scope.receipt.sequence++; value.scope.delivery.progressiveEvidence.sequence++; }],
      ["receipt time", value => { value.scope.receipt.receivedAt = new Date(0).toISOString(); }],
      ["archive generation", value => { value.scope.custody.remote.generation = String(BigInt(value.scope.custody.remote.generation) + 1n); }],
      ["manifest SHA", value => { value.scope.sourceManifest.sha256 = "0".repeat(64); }],
      ["image SHA", value => { value.images[0].sha256 = "0".repeat(64); }],
      ["media owner", value => { value.images[0].remoteMediaId = randomUUID(); }],
      ["exact metadata", value => { value.images[0].metadata = { ...value.images[0].metadata, changed: true }; }],
      ["provenance", value => { value.provenance.operationId = randomUUID(); }],
    ];
    for (const [label, change] of changes) {
      const changed = structuredClone(input);
      change(changed);
      await expect(readRetainedContourSource(connection, changed), label).rejects.toThrow();
      await expect(registerRetainedContourSource(connection, changed, s.delivery.solverId, s.sourceInstanceId), label).rejects.toThrow();
      expect(await rows(connection), label).toEqual(stored);
    }
    const drift: Array<[string, SQL]> = [
      ["currently revoked solver", sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${s.delivery.solverId}::uuid`],
    ];
    for (const [label, mutation] of drift) await rollback(connection, `DB registered-source drift: ${label}`, async changed => {
      await changed.execute(mutation);
      const snapshot = await protectedState(changed, input);
      await expect(readRetainedContourSource(changed, input), label).rejects.toThrow();
      await expect(registerRetainedContourSource(changed, input, s.delivery.solverId, s.sourceInstanceId), label).rejects.toThrow();
      expect(await protectedState(changed, input), label).toEqual(snapshot);
      expect(await rows(changed), label).toEqual(stored);
    });
    // Bound uploads are immutable. Test chronology on typed row candidates
    // without disabling their guards or editing the bound proof. The scaled
    // fixture also runs the real revoked -> issuing -> verified -> bound path.
    const [chronology] = await connection.execute(sql`SELECT
      retained_contour_bound_upload_valid(jsonb_populate_record(NULL::sync_brokered_evidence_uploads,
        to_jsonb(upload)||jsonb_build_object('revoked_at',upload.verified_at-interval '1 second'))) AS older,
      retained_contour_bound_upload_valid(jsonb_populate_record(NULL::sync_brokered_evidence_uploads,
        to_jsonb(upload)||jsonb_build_object('revoked_at',upload.verified_at))) AS simultaneous,
      retained_contour_bound_upload_valid(jsonb_populate_record(NULL::sync_brokered_evidence_uploads,
        to_jsonb(upload)||jsonb_build_object('revoked_at',upload.verified_at+interval '1 second'))) AS later,
      retained_contour_bound_upload_valid(jsonb_populate_record(NULL::sync_brokered_evidence_uploads,
        to_jsonb(upload)||jsonb_build_object('state','verified','bound_at',NULL))) AS unbound,
      retained_contour_bound_upload_valid(jsonb_populate_record(NULL::sync_brokered_evidence_uploads,
        to_jsonb(upload)||jsonb_build_object('revoked_at',upload.verified_at-interval '1 second',
          'remote_result_attempt_id',${randomUUID()}::uuid))) AS foreign_owner
      FROM sync_brokered_evidence_uploads upload WHERE id=${s.custody.brokeredUploadId}::uuid`);
    expect(chronology).toEqual({ older: true, simultaneous: false, later: false, unbound: false, foreign_owner: false });
    await rollback(connection, "DB revoked upload chronology", async changed => {
      await changed.execute(sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${s.delivery.solverId}::uuid`);
      const [revoked] = await changed.execute(sql`SELECT retained_contour_bound_upload_valid(jsonb_populate_record(
        NULL::sync_brokered_evidence_uploads,to_jsonb(upload)||jsonb_build_object('revoked_at',upload.verified_at-interval '1 second'))) AS permitted
        FROM sync_brokered_evidence_uploads upload WHERE id=${s.custody.brokeredUploadId}::uuid`);
      expect(revoked.permitted).toBe(false);
      await expect(readRetainedContourSource(changed, input)).rejects.toThrow();
    });
    for (const mutation of [
      sql`UPDATE sync_brokered_evidence_uploads SET revoked_at=verified_at+interval '1 second' WHERE id=${s.custody.brokeredUploadId}::uuid`,
      sql`UPDATE sync_brokered_evidence_uploads SET state='verified',bound_at=NULL WHERE id=${s.custody.brokeredUploadId}::uuid`,
      sql`UPDATE sync_brokered_evidence_uploads SET generation='9007199254740993124' WHERE id=${s.custody.brokeredUploadId}::uuid`,
    ]) await expect(connection.transaction(transaction => transaction.execute(mutation))).rejects.toThrow("immutable");
    for (const mutation of [
      sql`UPDATE retained_contour_sources SET input=input WHERE result_attempt_id=${s.resultAttemptId}::uuid`,
      sql`DELETE FROM retained_contour_sources WHERE result_attempt_id=${s.resultAttemptId}::uuid`,
      sql`TRUNCATE retained_contour_sources`,
    ]) {
      await expect(connection.transaction(transaction => transaction.execute(mutation))).rejects.toThrow("immutable");
      expect(await rows(connection)).toEqual(stored);
    }
    expect(await protectedState(connection, input)).toEqual(before);
  });
}

/** Extends the real registered-worker storageOnly import/custody fixture.
 * security-assumptions.md: upstream identity, immutable source/size/hash,
 * closed promises, server-side auth, and no scientific/public promotion. */
export async function verifyRetainedAttemptContourInventory(
  db: DB,
  input: RetainedAttemptContourImportInput,
  source: ReturnType<typeof retainedAttemptContourSourceFixture>,
  sourceRequest?: (body: { version: 1; input: RetainedAttemptContourImportInput }, headers?: Headers) => Promise<{ version: 1; sourceSha256: string }>,
) {
  const previousRole = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
  process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
  const freshObjects = () => source.objects.map(object => ({ ...object, verifiedAt: new Date().toISOString() }));
  const s = input.scope;
  const count = async (connection = db) => [...await connection.execute(sql`
    SELECT id,import_signature,registration_signature,registered_at,input,objects
    FROM retained_attempt_contours WHERE result_attempt_id=${s.resultAttemptId}::uuid ORDER BY id`)];
  let stage = "DB immutable source prerequisites";
  try {
    const original = JSON.parse(source.manifestBytes.toString("utf8"));
    if (source.originalPaths) {
      expect(original).not.toHaveProperty("originalSource");
      expect(original).not.toHaveProperty("retainedMedia");
      expect(Object.keys(original.media.instantaneous).sort()).toEqual([...ALL_IMAGE_FIELDS].sort());
      for (const image of input.images) {
        expect(original.media.instantaneous[image.field]).toBe(`a0/images/${image.field}.png`);
        expect(source.manifestBytes.toString()).not.toContain(image.remoteMediaId);
        expect(source.manifestBytes.toString()).not.toContain(image.sha256);
      }
    } else {
      expect(original.originalSource).toMatchObject({
        executionId: s.delivery.engineJobId, caseSlug: s.delivery.engineCaseSlug, sourceInstanceId: s.sourceInstanceId,
        remoteResultId: s.delivery.remoteResultId, remoteResultAttemptId: s.delivery.remoteResultAttemptId,
      });
      expect(original.retainedMedia).toEqual(input.images);
    }
    expect(source.memberSet.some(member => member.path.endsWith(".png"))).toBe(false);
    expect(s.sourceInstanceId).toBe(source.identity.sourceInstanceId);
    expect(s.delivery).toMatchObject({ engineJobId: source.identity.executionId,
      engineCaseSlug: source.identity.caseSlug, aoaDeg: source.identity.aoaDeg,
      remoteResultId: source.identity.remoteResultId, remoteResultAttemptId: source.identity.remoteResultAttemptId });
    // Mirrored attempts may retain their UUID. A remapped hub UUID is bound
    // to the original by the immutable receipt, not by an inequality check.
    expect(s.receipt).toMatchObject({ storageOnly: true, executionId: source.identity.executionId,
      resultId: s.resultId, resultAttemptId: s.resultAttemptId,
      remoteResultId: source.identity.remoteResultId, remoteResultAttemptId: source.identity.remoteResultAttemptId,
      sequence: s.delivery.progressiveEvidence.sequence,
      pointContentSignature: s.delivery.progressiveEvidence.pointContentSignature });
    const [result] = await db.execute(sql`SELECT status,current_result_attempt_id
      FROM results WHERE id=${s.resultId}::uuid`);
    expect(result).toEqual({ status: "pending", current_result_attempt_id: null });
    const [attempt] = await db.execute(sql`SELECT status,source,converged,stalled,regime,unsteady,valid_for_polar
      FROM result_attempts WHERE id=${s.resultAttemptId}::uuid`);
    expect(attempt).toEqual({ status: "done", source: "solved", converged: true, stalled: false,
      regime: "urans", unsteady: false, valid_for_polar: true });
    const unselectedRows = [
      sql`SELECT to_jsonb(c) AS row FROM result_classifications c WHERE c.result_attempt_id IN
        (SELECT id FROM result_attempts WHERE result_id=${s.resultId}::uuid)`,
      sql`SELECT to_jsonb(c) AS row FROM result_canonical_selections c WHERE c.result_id=${s.resultId}::uuid`,
      sql`SELECT to_jsonb(e) AS row FROM progressive_cfd_evidence e WHERE e.result_attempt_id IN
        (SELECT id FROM result_attempts WHERE result_id=${s.resultId}::uuid)`,
      sql`SELECT to_jsonb(e) AS row FROM progressive_cfd_evidence_reuses e WHERE e.source_result_attempt_id IN
        (SELECT id FROM result_attempts WHERE result_id=${s.resultId}::uuid)`,
      sql`SELECT to_jsonb(e) AS row FROM progressive_polar_model_evidence e WHERE e.result_attempt_id IN
        (SELECT id FROM result_attempts WHERE result_id=${s.resultId}::uuid)`,
    ];
    for (const query of unselectedRows) expect(await db.execute(query)).toEqual([]);
    // The combined worker/hub fixture can contain both owners. A real hub
    // need not store the worker's row, and a mirror has only one local row.
    const localAttemptIds = [...await db.execute(sql`SELECT id FROM result_attempts
      WHERE id IN (${s.resultAttemptId}::uuid,${s.delivery.remoteResultAttemptId}::uuid) ORDER BY id`)]
      .map(row => String(row.id));
    expect(localAttemptIds).toContain(s.resultAttemptId);
    const sourcePins = await loadAttemptSourcePins(db, localAttemptIds);
    expect([...sourcePins.keys()]).toEqual(localAttemptIds);
    const preparedSources = await prepareAttemptSources(db, progressiveRetentionReader() ?? {
      async read() { throw new Error("Original attempt archive reader is unavailable in this fixture"); },
    }, [...sourcePins.values()]);
    const before = await protectedState(db, input);
    const untouchedInput = structuredClone(input);
    stage = "DB registered-source journey";
    await verifyRegisteredSource(db, input);
    // This was an orphaned fixture: exercise the real CLI against this exact
    // closed-receipt DB setup before the first permanent contour registration.
    const { verifyRetainedAttemptContourOperator } = await import("../../../apps/sweeper/test/retained-attempt-contour-import-fixture");
    stage = "operator CLI and API journey";
    await verifyRetainedAttemptContourOperator(db, input, source, sourceRequest);
    expect(await protectedState(db, input)).toEqual(before);
    stage = "DB import preview and input guards";
    const plan = await prepareRetainedAttemptContourScope(db, input);
    expect(plan).toMatchObject({ version: 1, signature: expect.stringMatching(/^[a-f0-9]{64}$/),
      scopeSignature: expect.stringMatching(/^[a-f0-9]{64}$/), inventorySignature: expect.stringMatching(/^[a-f0-9]{64}$/) });
    expect(await count()).toEqual([]);
    expect(await protectedState(db, input)).toEqual(before);
    expect(input).toEqual(untouchedInput);
    // Ordering and object-key presentation do not change signed source content.
    const reordered = structuredClone(input);
    reordered.images = [...reordered.images].reverse();
    reordered.provenance = { reason: reordered.provenance.reason, actor: reordered.provenance.actor,
      operationId: reordered.provenance.operationId };
    expect(await prepareRetainedAttemptContourScope(db, reordered)).toEqual(plan);

    const alteredInputs: Array<[string, (value: RetainedAttemptContourImportInput) => void]> = [
      ["foreign campaign", value => { value.scope.campaignId = randomUUID(); }],
      ["foreign hub result", value => { value.scope.resultId = randomUUID(); }],
      ["foreign hub attempt", value => { value.scope.resultAttemptId = randomUUID(); }],
      ["foreign origin", value => { value.scope.sourceInstanceId = "other-retained-instance"; }],
      ["foreign execution token", value => { value.scope.executionToken = randomUUID(); }],
      ["foreign original result", value => { value.scope.delivery.remoteResultId = randomUUID(); }],
      ["foreign original attempt", value => { value.scope.delivery.remoteResultAttemptId = randomUUID(); }],
      ["foreign solver", value => { value.scope.delivery.solverId = randomUUID(); }],
      ["foreign promise", value => { value.scope.delivery.promiseId = randomUUID(); }],
      ["changed point", value => { value.scope.delivery.progressiveEvidence.pointContentSignature = "0".repeat(64); }],
      ["changed report", value => { value.scope.delivery.progressiveEvidence.reportContentSignature = "0".repeat(64); }],
      ["changed immutable receipt", value => { value.scope.receipt.receivedAt = new Date(0).toISOString(); }],
      ["non-storage receipt", value => { value.scope.receipt.storageOnly = false; }],
      ["foreign manifest", value => { value.scope.sourceManifest.artifactId = randomUUID(); }],
      ["changed manifest hash", value => { value.scope.sourceManifest.sha256 = "0".repeat(64); }],
      ["changed manifest bytes", value => { value.scope.sourceManifest.byteSize++; }],
      ["changed signed manifest path", value => { value.scope.sourceManifest.originalPath = value.scope.sourceManifest.originalPath.replace(/\/(?:aoa_[^/]+|a0)\//, "/aoa_other/"); }],
      ["changed archive", value => { value.scope.custody.canonical.archiveId = randomUUID(); }],
      ["changed archive generation", value => { value.scope.custody.remote.generation = "9007199254740993124"; }],
      ["changed archive hash", value => { value.scope.custody.remote.storedSha256 = "0".repeat(64); }],
      ["changed archive size", value => { value.scope.custody.remote.storedByteSize++; }],
      ["changed archive CRC", value => { value.scope.custody.remote.crc32c = "AAAAAA=="; }],
      ["changed upload", value => { value.scope.custody.brokeredUploadId = randomUUID(); }],
      ["other angle path", value => { value.images[0].originalPath = value.images[0].originalPath.replace(/\/(?:aoa_[^/]+|a0)\//, "/aoa_other/"); }],
      ["traversal path", value => { value.images[0].originalPath = value.images[0].originalPath.replace(/\/([^/]+)$/, "/../$1"); }],
      ["anonymous URL", value => { value.images[0].originalPath = "https://example.invalid/pressure.png"; }],
      ["seven PNGs", value => { value.images = value.images.slice(1); }],
      ["ninth PNG", value => { value.images = [...value.images, value.images[0]]; }],
      ["duplicate media ID", value => { value.images[0].remoteMediaId = value.images[1].remoteMediaId; }],
      ["duplicate field", value => { value.images[0].field = value.images[1].field; }],
      ["wrong PNG dimensions", value => { Object.assign(value.images[0], { width: 989 }); }],
      ["mean role", value => { Object.assign(value.images[0], { role: "mean" }); }],
      ["JPEG metadata", value => { Object.assign(value.images[0], { mimeType: "image/jpeg" }); }],
      ["unsafe byte size", value => { value.images[0].byteSize = Number.MAX_SAFE_INTEGER + 1; }],
      ["missing provenance", value => { value.provenance.reason = ""; }],
    ];
    for (const [label, change] of alteredInputs) {
      const changed = structuredClone(input);
      change(changed);
      expect(changed, label).not.toEqual(input);
      await expect(prepareRetainedAttemptContourScope(db, changed), label).rejects.toThrow();
      expect(await count(), label).toEqual([]);
    }

    stage = "DB import ownership guards";
    const scopeDrifts: Array<[string, SQL]> = [
      ["cancelled campaign", sql`UPDATE sim_campaigns SET status='cancelled' WHERE id=${s.campaignId}::uuid`],
      ["archived campaign", sql`UPDATE sim_campaigns SET status='archived' WHERE id=${s.campaignId}::uuid`],
      ["replaced current plan", sql`UPDATE sim_campaigns SET current_plan_revision_id=NULL WHERE id=${s.campaignId}::uuid`],
      ["old epoch", sql`UPDATE calculation_epochs SET current=false WHERE id IN
        (SELECT generation.epoch_id FROM progressive_generations generation WHERE generation.campaign_id=${s.campaignId}::uuid)`],
      ["benchmark generation", sql`UPDATE progressive_generations SET benchmark_only=true WHERE campaign_id=${s.campaignId}::uuid`],
      ["remote database", sql`UPDATE sync_api_settings SET remote_solver_enabled=true WHERE id=1`],
      ["revoked original solver", sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${s.delivery.solverId}::uuid`],
      ["reopened promise", sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${s.delivery.promiseId}::uuid`],
      ["running original execution", sql`UPDATE progressive_cfd_attempts SET outcome='running',finished_at=NULL WHERE token=${s.executionToken}::uuid`],
      ["live import owner", sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()},
        ingest_lease_expires_at=clock_timestamp()+interval '1 hour' WHERE id=${s.delivery.engineJobId}::uuid`],
    ];
    for (const [label, mutation] of scopeDrifts) {
      await rollback(db, `DB import ownership drift: ${label}`, async connection => {
        await connection.execute(mutation);
        const drifted = await protectedState(connection, input);
        await expect(registerRetainedAttemptContours(connection, input, plan.signature, freshObjects()), label).rejects.toThrow();
        expect(await count(connection), label).toEqual([]);
        expect(await protectedState(connection, input), label).toEqual(drifted);
      });
    }
    // Pausing automatic transfers does not prohibit this explicit operator action.
    await rollback(db, "DB paused automatic transfers", async connection => {
      await connection.execute(sql`UPDATE sync_api_settings SET enabled=false,remote_solver_transfer_paused=true WHERE id=1`);
      expect(await prepareRetainedAttemptContourScope(connection, input)).toEqual(plan);
    });
    for (const role of [undefined, "remote-solver", "worker"]) {
      if (role === undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
      else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = role;
      await expect(prepareRetainedAttemptContourScope(db, input)).rejects.toThrow("hub-only");
    }
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";

    // A genuinely signed later report may repeat the same point. It cannot
    // alias the original immutable receipt sequence or its archive identity.
    await rollback(db, "DB import signed-report alias", async connection => {
      const alias = structuredClone(await readOriginalContourReport(connection, input));
      alias.sequence++;
      const published = await storeProgressiveRemoteReport(connection, { executionId: alias.executionId,
        solverId: alias.solverId, promiseId: alias.promiseId, report: alias });
      const changed = structuredClone(input);
      changed.scope.delivery.progressiveEvidence = { ...changed.scope.delivery.progressiveEvidence,
        sequence: alias.sequence, reportContentSignature: published.contentSignature };
      await expect(prepareRetainedAttemptContourScope(connection, changed)).rejects.toThrow();
      expect(await readProgressiveRemoteEvidenceReceipt(connection, s.delivery)).toEqual(s.receipt);
      expect(await count(connection)).toEqual([]);
    });

    stage = "DB verified-object and registration race guards";
    const objectChanges: Array<[string, (object: VerifiedRetainedAttemptContourObject) => void]> = [
      ["wrong source media", object => { object.remoteMediaId = randomUUID(); }],
      ["different byte hash", object => { object.sha256 = "0".repeat(64); }],
      ["different byte length", object => { object.byteSize++; }],
      ["different width", object => { Object.assign(object, { width: 989 }); }],
      ["different height", object => { Object.assign(object, { height: 659 }); }],
      ["missing generation", object => { object.generation = ""; }],
      ["rounded generation", object => { object.generation = "9.007199254740993e18"; }],
      ["overflow generation", object => { object.generation = "18446744073709551616"; }],
      ["wrong content key", object => { object.objectKey += "/other"; }],
      ["invalid CRC", object => { object.crc32c = "bad"; }],
      ["old readback", object => { object.verifiedAt = new Date(Date.now() - 180_000).toISOString(); }],
      ["future readback", object => { object.verifiedAt = new Date(Date.now() + 60_000).toISOString(); }],
    ];
    for (const [label, change] of objectChanges) {
      const objects = freshObjects();
      change(objects[0]);
      await expect(registerRetainedAttemptContours(db, input, plan.signature, objects), label).rejects.toThrow();
      expect(await count(), label).toEqual([]);
    }
    await expect(registerRetainedAttemptContours(db, input, "0".repeat(64), freshObjects())).rejects.toThrow("prepare again");
    await expect(registerRetainedAttemptContours(db, input, plan.signature, freshObjects().slice(1))).rejects.toThrow("eight");
    const changedMetadata = structuredClone(input);
    changedMetadata.images[0].metadata = { ...changedMetadata.images[0].metadata, changed: true };
    await expect(registerRetainedAttemptContours(db, changedMetadata, plan.signature, freshObjects())).rejects.toThrow("prepare again");
    expect(await count()).toEqual([]);

    // Simulate ownership changing after source preparation, at the exact
    // transaction boundary. Real SQL and real registration rechecks run;
    // only the time of this competing scope change is controlled.
    let injected = false;
    const racing = new Proxy(db, { get(target, property) {
      if (property === "transaction") return (run: (transaction: DB) => Promise<unknown>) =>
        target.transaction(async transaction => {
          const connection = transaction as unknown as DB;
          await connection.execute(sql`UPDATE sync_api_settings SET remote_solver_enabled=true WHERE id=1`);
          injected = true;
          return run(connection);
        });
      const value = Reflect.get(target, property);
      return typeof value === "function" ? value.bind(target) : value;
    } });
    await expect(registerRetainedAttemptContours(racing, input, plan.signature, freshObjects())).rejects.toThrow();
    expect(injected).toBe(true);
    expect(await count()).toEqual([]);
    expect(await protectedState(db, input)).toEqual(before);

    // Two operators can prepare the same source concurrently. Only the exact
    // winning inventory/provenance may replay after the first apply.
    const competing = structuredClone(input);
    competing.provenance = { ...competing.provenance, operationId: randomUUID(), actor: "other-fixture-operator" };
    const [samePlan, competingPlan] = await Promise.all([
      prepareRetainedAttemptContourScope(db, input), prepareRetainedAttemptContourScope(db, competing),
    ]);
    expect(samePlan).toEqual(plan);
    expect(competingPlan.signature).not.toBe(plan.signature);
    stage = "DB immutable registration and replay";
    const applied = await registerRetainedAttemptContours(db, input, plan.signature, freshObjects());
    expect(applied).toMatchObject({ ...plan, inserted: true, inventoryId: expect.any(String) });
    const persisted = await count();
    expect(persisted).toHaveLength(1);
    const [persistedRow] = await db.select().from(retainedAttemptContours)
      .where(eq(retainedAttemptContours.id, applied.inventoryId));
    // The database also refuses a second append when two callers both passed
    // their earlier existence check; the JS preflight is not the final guard.
    await expect(db.transaction(transaction => transaction.insert(retainedAttemptContours)
      .values({ ...persistedRow, id: randomUUID() }))).rejects.toThrow(/already registered|duplicate/i);
    expect(await count()).toEqual(persisted);
    await expect(registerRetainedAttemptContours(db, competing, competingPlan.signature, freshObjects())).rejects.toThrow("immutable");
    expect(await registerRetainedAttemptContours(db, reordered, plan.signature, freshObjects().reverse()))
      .toEqual({ ...applied, inserted: false });
    expect(await count()).toEqual(persisted);

    for (const change of [
      (object: VerifiedRetainedAttemptContourObject) => { object.generation = "9007199254740993124"; },
      (object: VerifiedRetainedAttemptContourObject) => { object.bucket = "another-private-bucket"; },
      (object: VerifiedRetainedAttemptContourObject) => { object.crc32c = "AAAAAA=="; },
    ]) {
      const objects = freshObjects();
      change(objects[0]);
      await expect(registerRetainedAttemptContours(db, input, plan.signature, objects)).rejects.toThrow("immutable registration");
      expect(await count()).toEqual(persisted);
    }
    for (const mutation of [
      sql`UPDATE retained_attempt_contours SET input=input WHERE id=${applied.inventoryId}::uuid`,
      sql`DELETE FROM retained_attempt_contours WHERE id=${applied.inventoryId}::uuid`,
      sql`TRUNCATE retained_attempt_contours`,
    ]) {
      await expect(db.transaction(transaction => transaction.execute(mutation))).rejects.toThrow("immutable");
      expect(await count()).toEqual(persisted);
    }

    stage = "DB private contour readback and evidence preservation";
    const key = { resultId: s.resultId, resultAttemptId: s.resultAttemptId };
    const read = await readRetainedAttemptContours(db, key);
    expect(read).toMatchObject({ inventoryId: applied.inventoryId, signature: plan.signature,
      registrationSignature: applied.registrationSignature, scope: input.scope, provenance: input.provenance });
    expect(read!.attachments).toHaveLength(8);
    for (const image of input.images) {
      const attachment = await readRetainedAttemptContour(db, { ...key, attachmentId: image.remoteMediaId });
      expect(attachment).toMatchObject({ ...image, id: image.remoteMediaId,
        object: { remoteMediaId: image.remoteMediaId, generation: "9007199254740993123", sha256: image.sha256, byteSize: image.byteSize } });
      expect(attachment).not.toHaveProperty("url");
      expect(attachment).not.toHaveProperty("downloadUrl");
    }
    expect(await readRetainedAttemptContour(db, { ...key, attachmentId: randomUUID() })).toBeNull();
    expect(await readRetainedAttemptContours(db, { ...key, resultId: randomUUID() })).toBeNull();
    const sourceRead = await readRetainedAttemptContours(db, { ...key, resultAttemptId: s.delivery.remoteResultAttemptId });
    if (s.resultAttemptId === s.delivery.remoteResultAttemptId) expect(sourceRead).toEqual(read);
    else expect(sourceRead).toBeNull();
    await expect(readRetainedAttemptContours(db, { ...key, resultAttemptId: "0.00" })).rejects.toThrow("exact");
    expect(await protectedState(db, input)).toEqual(before);
    expect(await loadAttemptSourcePins(db, [...sourcePins.keys()])).toEqual(sourcePins);
    await db.transaction(transaction => assertAttemptSourcePins(transaction as unknown as DB,
      [...preparedSources.values()].map(prepared => prepared.pin)));
    expect(input).toEqual(untouchedInput);
  } catch (error) {
    throw retainedContourFixtureError(stage, error);
  } finally {
    if (previousRole === undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = previousRole;
  }
}
