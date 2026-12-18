import cookie from "@fastify/cookie";
import { Storage } from "@google-cloud/storage";
import type { DB } from "@aerodb/db/client";
import type { RetainedAttemptContourImportInput } from "@aerodb/db/retained-attempt-contours";
import Fastify from "fastify";
import { sql } from "drizzle-orm";
import { randomUUID } from "node:crypto";
import { expect, vi } from "vitest";
import type { retainedAttemptContourSourceFixture } from "../../../packages/db/test/retained-attempt-contours-fixture";
import { contourSha256, type RetainedContourCloudFixture } from "../../sweeper/test/retained-attempt-contour-io-fixture";
import { COOKIE_NAME, signSession } from "../src/admin-auth";
import { env } from "../src/env";
import { registerPointHistoryRoutes } from "../src/point-history-routes";
import { registerRoutes } from "../src/routes";
import { registerSyncRoutes } from "../src/sync-routes";
import { verifyRetainedContourSourceSync } from "./retained-contour-source-fixture";

/** Called inside the existing real closed-receipt DB/API fixture, after the
 * operator CLI has uploaded, fully decoded/read back and registered its bytes.
 * The existing API fixture supplies its real transaction through src/db. Only
 * object transport is doubled; no receipt/manifest/DB/authorization is mocked.
 * security-assumptions.md: exact original identity, server-side API auth,
 * immutable custody, closed promises and history without public acceptance. */
export async function verifyRetainedAttemptAdminContours(
  db: DB,
  input: RetainedAttemptContourImportInput,
  source: ReturnType<typeof retainedAttemptContourSourceFixture>,
  cloud: RetainedContourCloudFixture,
) {
  const names = ["ADMIN_AUTH_REQUIRED", "ADMIN_AUTH_DISABLED", "ADMIN_SESSION_SECRET", "AIRFOILFOAM_DEPLOYMENT_ROLE"] as const;
  const previous = new Map(names.map(name => [name, process.env[name]]));
  const priorBucket = env.evidenceBucket;
  const transport = vi.spyOn(Storage.prototype, "bucket").mockImplementation(cloud.sdkBucket);
  const app = Fastify({ logger: false });
  const s = input.scope, exact = `/api/admin/point-history/${s.resultId}`;
  const simUrl = `${exact}/sim?resultAttemptId=${s.resultAttemptId}`;
  const url = (attachmentId: string, resultId = s.resultId, attemptId = s.resultAttemptId) =>
    `/api/admin/point-history/${resultId}/attempts/${attemptId}/contours/${attachmentId}`;
  const artifactUrl = (artifactId: string, resultId = s.resultId) =>
    `/api/admin/point-history/${resultId}/retained-artifacts/${artifactId}`;
  const state = async () => ({
    result: [...await db.execute(sql`SELECT to_jsonb(r) AS row FROM results r WHERE id=${s.resultId}::uuid`)],
    attempts: [...await db.execute(sql`SELECT to_jsonb(a) AS row FROM result_attempts a WHERE sim_job_id=${s.delivery.engineJobId}::uuid ORDER BY id`)],
    promise: [...await db.execute(sql`SELECT to_jsonb(p) AS row FROM sync_sweep_promises p WHERE id=${s.delivery.promiseId}::uuid`)],
    media: [...await db.execute(sql`SELECT to_jsonb(m) AS row FROM result_media m WHERE result_id=${s.resultId}::uuid ORDER BY id`)],
    artifacts: [...await db.execute(sql`SELECT to_jsonb(a) AS row FROM solver_evidence_artifacts a
      WHERE result_id=${s.resultId}::uuid ORDER BY id`)],
    archives: [...await db.execute(sql`SELECT to_jsonb(a) AS row FROM solver_evidence_archives a
      WHERE result_id=${s.resultId}::uuid ORDER BY id`)],
    contours: [...await db.execute(sql`SELECT to_jsonb(c) AS row FROM retained_attempt_contours c
      WHERE result_attempt_id=${s.resultAttemptId}::uuid ORDER BY id`)],
    receipt: [...await db.execute(sql`SELECT to_jsonb(r) AS row FROM progressive_remote_evidence_receipts r WHERE result_attempt_id=${s.resultAttemptId}::uuid`)],
    classifications: [...await db.execute(sql`SELECT to_jsonb(c) AS row FROM result_classifications c
      WHERE c.result_attempt_id IN (SELECT id FROM result_attempts WHERE result_id=${s.resultId}::uuid) ORDER BY c.result_attempt_id`)],
    canonicalSelections: [...await db.execute(sql`SELECT to_jsonb(c) AS row FROM result_canonical_selections c
      WHERE c.result_id=${s.resultId}::uuid ORDER BY c.id`)],
    cfdEvidence: [...await db.execute(sql`SELECT to_jsonb(e) AS row FROM progressive_cfd_evidence e
      WHERE e.result_attempt_id IN (SELECT id FROM result_attempts WHERE result_id=${s.resultId}::uuid) ORDER BY e.result_attempt_id`)],
    evidenceReuses: [...await db.execute(sql`SELECT to_jsonb(e) AS row FROM progressive_cfd_evidence_reuses e
      WHERE e.source_result_attempt_id IN (SELECT id FROM result_attempts WHERE result_id=${s.resultId}::uuid) ORDER BY e.successor_unit_id`)],
    polarModelEvidence: [...await db.execute(sql`SELECT to_jsonb(e) AS row FROM progressive_polar_model_evidence e
      WHERE e.result_attempt_id IN (SELECT id FROM result_attempts WHERE result_id=${s.resultId}::uuid) ORDER BY e.model_id`)],
  });
  try {
    process.env.ADMIN_AUTH_REQUIRED = "true";
    process.env.ADMIN_AUTH_DISABLED = "false";
    process.env.ADMIN_SESSION_SECRET = "disposable-retained-contour-admin-session";
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
    env.evidenceBucket = cloud.bucket;
    await app.register(cookie);
    await registerPointHistoryRoutes(app);
    await registerRoutes(app);
    await registerSyncRoutes(app);
    const before = await state();
    expect(before.classifications).toEqual([]);
    expect(before.canonicalSelections).toEqual([]);
    expect(before.cfdEvidence).toEqual([]);
    expect(before.evidenceReuses).toEqual([]);
    expect(before.polarModelEvidence).toEqual([]);
    const [result] = await db.execute(sql`SELECT status,current_result_attempt_id
      FROM results WHERE id=${s.resultId}::uuid`);
    expect(result).toEqual({ status: "pending", current_result_attempt_id: null });
    const [attempt] = await db.execute(sql`SELECT status,source,converged,stalled,regime,unsteady,valid_for_polar
      FROM result_attempts WHERE id=${s.resultAttemptId}::uuid`);
    expect(attempt).toEqual({ status: "done", source: "solved", converged: true, stalled: false,
      regime: "urans", unsteady: false, valid_for_polar: true });
    const headers = { cookie: `${COOKIE_NAME}=${signSession("operator@example.test")}` };
    await verifyRetainedContourSourceSync(db, app, input, headers);
    const first = source.images[0];
    const artifacts = await db.execute<{
      id: string; kind: string; field: string | null; role: string | null; storage_key: string;
      mime_type: string | null; sha256: string | null; byte_size: number | null;
    }>(sql`SELECT id,kind,field,role,storage_key,mime_type,sha256,byte_size::float8 AS byte_size
      FROM solver_evidence_artifacts WHERE result_id=${s.resultId}::uuid
        AND result_attempt_id=${s.resultAttemptId}::uuid
        AND kind IN ('manifest','engine_bundle','openfoam_bundle','vtk_window','log','force_coefficients','field_data')
      ORDER BY id`);
    expect(artifacts.map(artifact => artifact.kind)).toEqual(expect.arrayContaining(["manifest", "engine_bundle"]));
    expect(artifacts.map(artifact => artifact.id)).toContain(s.sourceManifest.artifactId);
    const reads = cloud.reads;
    const storageCalls = transport.mock.calls.length, storageRequests = cloud.requests.length;
    for (const unauthorized of [undefined, { cookie: `${COOKIE_NAME}=invalid` },
      { cookie: `${COOKIE_NAME}=${signSession("operator@example.test", -1)}` },
      { authorization: "Bearer disposable-worker-token" }, { "x-xfoilfoam-solver-token": "disposable-worker-token" }]) {
      for (const path of [simUrl, url(first.remoteMediaId), ...artifacts.map(artifact => artifactUrl(artifact.id))])
        expect((await app.inject({ url: path, headers: unauthorized })).statusCode).toBe(401);
    }
    expect(cloud.reads).toBe(reads);
    expect(transport.mock.calls).toHaveLength(storageCalls);
    expect(cloud.requests).toHaveLength(storageRequests);

    const response = await app.inject({ url: simUrl, headers });
    expect(response.statusCode, response.body).toBe(200);
    expect(response.headers["cache-control"]).toBe("private, no-store");
    const detail = response.json();
    expect(detail).toMatchObject({ resultAttemptId: s.resultAttemptId, status: "evidence", renderTarget: null,
      observation: { method: "URANS", converged: true } });
    expect(detail.availableFields.slice().sort()).toEqual(source.images.map(image => image.field).sort());
    expect(Object.keys(detail.media).sort()).toEqual(source.images.map(image => image.field).sort());
    expect(response.body.split(s.resultAttemptId).length - 1).toBe(1 + source.images.length * 2);
    // Keep every real artifact, its immutable identity and both working-link
    // affordances; sanitizing storage must never suppress the evidence list.
    expect(detail.evidenceArtifacts.map((artifact: { id: string }) => artifact.id).sort())
      .toEqual(artifacts.map(artifact => artifact.id).sort());
    for (const artifact of artifacts) {
      const path = artifactUrl(artifact.id);
      expect(path).not.toContain(s.resultAttemptId);
      expect(detail.evidenceArtifacts.find((candidate: { id: string }) => candidate.id === artifact.id))
        .toMatchObject({ id: artifact.id, kind: artifact.kind, field: artifact.field, role: artifact.role,
          url: path, downloadUrl: path, mimeType: artifact.mime_type, sha256: artifact.sha256, byteSize: artifact.byte_size });
      expect(response.body).not.toContain(artifact.storage_key);
      expect(response.body).not.toContain(encodeURIComponent(artifact.storage_key));
    }
    // Inspect the complete serialized response, including nested metadata.
    for (const property of ["storageKey", "storage_key", "objectKey", "bucket", "generation", "crc32c",
      "storageBackend", "remoteEvidenceUploadId", "evidenceBase", "originalPath"])
      expect(response.body).not.toContain(`"${property}":`);
    for (let index = 0; index < source.images.length; index++) {
      const image = source.images[index], path = url(image.remoteMediaId);
      expect(detail.media[image.field]).toEqual({ field: image.field, kind: "image", url: path, imageUrl: path });
      const imageResponse = await app.inject({ url: path, headers });
      expect(imageResponse.statusCode, imageResponse.body).toBe(200);
      expect(imageResponse.headers).toMatchObject({ "content-type": "image/png", "cache-control": "private, no-store",
        "x-content-type-options": "nosniff", "content-length": String(image.byteSize), "x-content-sha256": image.sha256,
        "content-disposition": `inline; filename="${image.field}.png"` });
      expect(imageResponse.headers.location).toBeUndefined();
      expect(imageResponse.rawPayload).toEqual(source.bytes[index]);
      expect(contourSha256(imageResponse.rawPayload)).toBe(image.sha256);
      for (const privateValue of [image.originalPath, source.objects[index].objectKey]) expect(response.body).not.toContain(privateValue);
    }
    const privateValues = [cloud.bucket, s.custody.remote.bucket, s.custody.remote.generation, s.custody.remote.crc32c,
      s.sourceManifest.originalPath, s.custody.remote.objectKey, input.provenance.reason,
      ...(s.delivery.remoteResultAttemptId === s.resultAttemptId ? [] : [s.delivery.remoteResultAttemptId])];
    for (const privateValue of privateValues) expect(response.body).not.toContain(privateValue);

    const beforeInvalid = cloud.reads;
    const beforeInvalidStorageCalls = transport.mock.calls.length, beforeInvalidRequests = cloud.requests.length;
    const invalidAttemptPaths = [url(first.remoteMediaId, randomUUID()), url(first.remoteMediaId, s.resultId, randomUUID()),
      ...(s.resultAttemptId === s.delivery.remoteResultAttemptId ? [] : [url(first.remoteMediaId, s.resultId, s.delivery.remoteResultAttemptId)]),
      url(randomUUID())];
    for (const invalid of invalidAttemptPaths)
      expect((await app.inject({ url: invalid, headers })).statusCode).toBe(404);
    for (const invalid of [url(first.remoteMediaId, s.resultId, "0.00"), url("pressure"),
      `${url(first.remoteMediaId)}?bucket=${cloud.bucket}`, `${url(first.remoteMediaId)}?generation=9007199254740993124`,
      `${url(first.remoteMediaId)}?key=${encodeURIComponent(source.objects[0].objectKey)}`])
      expect((await app.inject({ url: invalid, headers })).statusCode).toBe(400);
    expect(cloud.reads).toBe(beforeInvalid);

    // Include real sibling artifacts which have no retained contour inventory:
    // a known artifact UUID in the same result is not sufficient authority.
    const otherAttemptArtifacts = await db.execute<{ id: string }>(sql`SELECT artifact.id
      FROM solver_evidence_artifacts artifact WHERE artifact.result_id=${s.resultId}::uuid
        AND artifact.result_attempt_id<>${s.resultAttemptId}::uuid
        AND NOT EXISTS (SELECT 1 FROM retained_attempt_contours retained
          WHERE retained.result_attempt_id=artifact.result_attempt_id)`);
    const invalidArtifactPaths = [artifactUrl(randomUUID()), artifactUrl(first.remoteMediaId), artifactUrl(s.resultAttemptId),
      ...otherAttemptArtifacts.map(artifact => artifactUrl(artifact.id)),
      ...artifacts.flatMap(artifact => [artifactUrl(artifact.id, randomUUID()),
        ...(s.delivery.remoteResultId === s.resultId ? [] : [artifactUrl(artifact.id, s.delivery.remoteResultId)])])];
    for (const invalid of invalidArtifactPaths) {
      const refused = await app.inject({ url: invalid, headers });
      expect(refused.statusCode, refused.body).toBe(404);
      expect(refused.headers["cache-control"]).toBe("private, no-store");
      expect(refused.headers.location).toBeUndefined();
      for (const privateValue of privateValues) expect(refused.body).not.toContain(privateValue);
    }
    const firstArtifactUrl = artifactUrl(artifacts[0].id);
    for (const invalid of [artifactUrl("force_coefficients"), artifactUrl(artifacts[0].id, "0.00"),
      `${firstArtifactUrl}?resultAttemptId=${s.resultAttemptId}`, `${firstArtifactUrl}?bucket=${cloud.bucket}`,
      `${firstArtifactUrl}?generation=9007199254740993124`,
      `${firstArtifactUrl}?key=${encodeURIComponent(s.custody.remote.objectKey)}`]) {
      const refused = await app.inject({ url: invalid, headers });
      expect(refused.statusCode, refused.body).toBe(400);
      expect(refused.headers["cache-control"]).toBe("private, no-store");
      expect(refused.headers.location).toBeUndefined();
      for (const privateValue of privateValues) expect(refused.body).not.toContain(privateValue);
    }
    expect(cloud.reads).toBe(beforeInvalid);
    expect(transport.mock.calls).toHaveLength(beforeInvalidStorageCalls);
    expect(cloud.requests).toHaveLength(beforeInvalidRequests);

    const [airfoil] = await db.execute(sql`SELECT a.slug FROM airfoils a JOIN results r ON r.airfoil_id=a.id WHERE r.id=${s.resultId}::uuid`);
    expect(airfoil).toBeDefined();
    for (const publicHeaders of [undefined, headers]) {
      const publicResult = await app.inject({ url: `/api/airfoils/${airfoil.slug}/sim?resultId=${s.resultId}&resultAttemptId=${s.resultAttemptId}`, headers: publicHeaders });
      expect(publicResult.statusCode, publicResult.body).toBe(404);
      const publicImage = await app.inject({ url: `/api/media/${first.remoteMediaId}`, headers: publicHeaders });
      expect(publicImage.statusCode, publicImage.body).toBe(404);
    }
    expect(cloud.reads).toBe(beforeInvalid);

    for (const failure of ["generation", "metadata-size", "metadata-crc", "encoding", "hash", "truncated", "trailing", "late"] as const) {
      cloud.state.metadata = metadata => ({ ...metadata,
        ...(failure === "generation" ? { generation: "9007199254740993124" } : {}),
        ...(failure === "metadata-size" ? { size: String(first.byteSize + 1) } : {}),
        ...(failure === "metadata-crc" ? { crc32c: "AAAAAA==" } : {}),
        ...(failure === "encoding" ? { contentEncoding: "gzip" } : {}),
      });
      cloud.state.readBytes = bytes => {
        if (failure === "truncated") return bytes.subarray(0, -1);
        if (failure === "trailing") return Buffer.concat([bytes, Buffer.from([0])]);
        if (failure === "hash") bytes[bytes.length - 1] ^= 1;
        return bytes;
      };
      cloud.state.lateReadError = failure === "late";
      const refused = await app.inject({ url: url(first.remoteMediaId), headers });
      expect(refused.statusCode, refused.body).toBe(failure === "late" ? 503 : 502);
      expect(refused.headers["content-type"]).toContain("application/json");
      expect(refused.headers.location).toBeUndefined();
      expect(refused.body).not.toContain(source.objects[0].objectKey);
      expect(refused.body).not.toContain(cloud.bucket);
      cloud.state.metadata = undefined;
      cloud.state.readBytes = undefined;
      cloud.state.lateReadError = false;
    }
    for (const unavailable of ["missing-bucket", "foreign-bucket", "remote-role"]) {
      env.evidenceBucket = unavailable === "missing-bucket" ? null : unavailable === "foreign-bucket" ? "foreign-contours" : cloud.bucket;
      process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = unavailable === "remote-role" ? "remote-solver" : "hub";
      const priorReads = cloud.reads;
      expect((await app.inject({ url: url(first.remoteMediaId), headers })).statusCode).toBe(503);
      expect(cloud.reads).toBe(priorReads);
    }
    env.evidenceBucket = cloud.bucket;
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
    expect((await app.inject({ url: url(first.remoteMediaId), headers })).rawPayload).toEqual(source.bytes[0]);
    expect(await state()).toEqual(before);
  } finally {
    await app.close();
    transport.mockRestore();
    env.evidenceBucket = priorBucket;
    for (const name of names) {
      const value = previous.get(name);
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }
}
