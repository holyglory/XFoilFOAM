import type { DB, RetainedAttemptContourImportInput } from "@aerodb/db";
import { sql } from "drizzle-orm";
import type { FastifyInstance } from "fastify";
import { createHash, randomUUID } from "node:crypto";
import { expect } from "vitest";
import { retainedContourFixtureError } from "../../../packages/db/test/retained-attempt-contours-fixture";

/** Extends the real closed-receipt fixture through the production sync router.
 * No authentication, signed source, archive proof or DB registration is mocked.
 * All temporary auth/permission changes and source rows roll back together.
 * security-assumptions.md: existing registered origin, private immutable custody,
 * closed scheduling leases and unchanged scientific/public eligibility. */
export async function verifyRetainedContourSourceSync(
  db: DB,
  app: FastifyInstance,
  input: RetainedAttemptContourImportInput,
  adminHeaders: { cookie: string },
): Promise<void> {
  const rollback = new Error("Restore exact retained contour source API fixture");
  const priorRole = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
  const s = input.scope;
  const token = `isolated-retained-contour-source-${randomUUID()}`;
  const headers = { "x-xfoilfoam-solver-token": token };
  const url = `/api/sync/v1/progressive-executions/${s.delivery.engineJobId}/retained-contour-source`;
  const sourceRows = async (connection: DB) => [...await connection.execute(sql`
    SELECT to_jsonb(source) AS row FROM retained_contour_sources source
    WHERE result_attempt_id=${s.resultAttemptId}::uuid ORDER BY result_attempt_id`)];
  const scientificState = async (connection: DB) => {
    const queries = [
      sql`SELECT to_jsonb(r) AS row FROM results r WHERE id=${s.resultId}::uuid`,
      sql`SELECT to_jsonb(a) AS row FROM result_attempts a WHERE sim_job_id=${s.delivery.engineJobId}::uuid ORDER BY id`,
      sql`SELECT to_jsonb(j) AS row FROM sim_jobs j WHERE id=${s.delivery.engineJobId}::uuid`,
      sql`SELECT to_jsonb(p) AS row FROM sync_sweep_promises p WHERE id=${s.delivery.promiseId}::uuid`,
      sql`SELECT to_jsonb(p) AS row FROM sync_sweep_promise_points p WHERE promise_id=${s.delivery.promiseId}::uuid ORDER BY id`,
      sql`SELECT to_jsonb(r) AS row FROM progressive_remote_evidence_receipts r WHERE sim_job_id=${s.delivery.engineJobId}::uuid ORDER BY point_content_signature`,
      sql`SELECT to_jsonb(a) AS row FROM progressive_cfd_attempts a WHERE sim_job_id=${s.delivery.engineJobId}::uuid ORDER BY token`,
      sql`SELECT to_jsonb(u) AS row FROM progressive_cfd_units u WHERE id IN
        (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${s.delivery.engineJobId}::uuid) ORDER BY id`,
      sql`SELECT to_jsonb(m) AS row FROM result_media m WHERE result_id=${s.resultId}::uuid ORDER BY id`,
      sql`SELECT to_jsonb(c) AS row FROM result_classifications c WHERE result_attempt_id=${s.resultAttemptId}::uuid ORDER BY id`,
      sql`SELECT to_jsonb(c) AS row FROM result_canonical_selections c WHERE result_attempt_id=${s.resultAttemptId}::uuid ORDER BY id`,
      sql`SELECT to_jsonb(c) AS row FROM retained_attempt_contours c WHERE result_attempt_id=${s.resultAttemptId}::uuid ORDER BY id`,
    ];
    const state: unknown[][] = [];
    for (const query of queries) state.push([...await connection.execute(query)]);
    return state;
  };
  const originalSources = await sourceRows(db);
  const originalState = await scientificState(db);
  let stage = "source API authentication";
  try {
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
    await db.transaction(async transaction => {
      const connection = transaction as unknown as DB;
      const [owner] = await connection.execute(sql`UPDATE registered_remote_solvers
        SET auth_token_hash=${createHash("sha256").update(token).digest("hex")}
        WHERE id=${s.delivery.solverId}::uuid AND instance_id=${s.sourceInstanceId} AND revoked_at IS NULL RETURNING id`);
      expect(owner).toBeDefined();
      await connection.execute(sql`UPDATE sync_api_settings SET enabled=true WHERE id=1`);
      await connection.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type='evidence_artifacts'`);
      const payload = { version: 1, input: structuredClone(input) };
      const post = (body: unknown = payload, path = url) => app.inject({ method: "POST", url: path, payload: JSON.stringify(body),
        headers: { ...headers, "content-type": "application/json" } });
      for (const unauthorized of [undefined, adminHeaders, { "x-xfoilfoam-solver-token": "invalid-worker" },
        { authorization: "Bearer invalid-worker" }]) {
        const response = await app.inject({ method: "POST", url, headers: unauthorized, payload });
        expect(response.statusCode, response.body).toBe(401);
      }
      stage = "source API malformed input guards";
      const malformed: unknown[] = [
        { ...payload, version: 2 },
        { ...payload, solverToken: token },
        { ...payload, input: { ...input, receiptHmac: "a".repeat(64) } },
        { ...payload, input: { ...input, images: input.images.slice(0, -1) } },
        { ...payload, input: { ...input, scope: { ...s, receipt: { ...s.receipt, storageOnly: false } } } },
        { ...payload, input: { ...input, images: input.images.map((image, index) => index ? image : { ...image, width: 989 }) } },
        { ...payload, input: { ...input, images: input.images.map((image, index) => index ? image : { ...image, bytes: "raw PNG bytes" }) } },
        { ...payload, input: { ...input, images: input.images.map((image, index) => index ? image : { ...image, metadata: { authToken: token } }) } },
        { ...payload, input: { ...input, scope: { ...s, custody: { ...s.custody, receiptHmac: "a".repeat(64) } } } },
        { ...payload, input: { ...input, scope: { ...s, custody: { ...s.custody, remote: { ...s.custody.remote, generation: "18446744073709551616" } } } } },
      ];
      for (const invalid of malformed) {
        const response = await post(invalid);
        expect(response.statusCode, response.body).toBe(400);
        expect(response.body).not.toContain(token);
      }
      for (const path of [`${url}?sourceSha256=${"a".repeat(64)}`, url.replace(s.delivery.engineJobId, randomUUID()),
        url.replace(s.delivery.engineJobId, "not-an-execution")]) {
        const response = await post(payload, path);
        expect(response.statusCode, response.body).toBe(400);
      }
      const oversized = await app.inject({ method: "POST", url, headers: { ...headers, "content-type": "application/json" },
        payload: JSON.stringify({ padding: "x".repeat(131_072) }) });
      expect(oversized.statusCode, oversized.body).toBe(413);
      const binary = await app.inject({ method: "POST", url, headers: { ...headers, "content-type": "image/png" },
        payload: Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]) });
      expect(binary.statusCode, binary.body).toBe(415);
      for (const claim of [{ ...s, sourceInstanceId: "foreign-instance" },
        { ...s, delivery: { ...s.delivery, solverId: randomUUID() } }]) {
        const response = await post({ ...payload, input: { ...input, scope: claim } });
        expect(response.statusCode, response.body).toBe(403);
      }
      expect(await sourceRows(connection)).toEqual(originalSources);

      stage = "source API exact registration and replay";
      const registered = await post();
      expect(registered.statusCode, registered.body).toBe(200);
      expect(registered.headers["cache-control"]).toBe("private, no-store");
      expect(registered.json()).toEqual({ version: 1, sourceSha256: expect.stringMatching(/^[a-f0-9]{64}$/) });
      const stored = await sourceRows(connection);
      expect(stored).toHaveLength(1);
      expect(stored[0].row).toMatchObject({ source_sha256: registered.json().sourceSha256,
        result_attempt_id: s.resultAttemptId, solver_id: s.delivery.solverId, source_instance_id: s.sourceInstanceId });
      for (const privateValue of [token, s.custody.remote.bucket, s.custody.remote.objectKey,
        s.sourceManifest.originalPath, input.provenance.reason, ...input.images.map(image => image.originalPath)])
        expect(registered.body).not.toContain(privateValue);
      const replay = await post();
      expect(replay.statusCode, replay.body).toBe(200);
      expect(replay.json()).toEqual(registered.json());
      const reordered = structuredClone(input);
      reordered.images = [...reordered.images].reverse();
      const reorderedReplay = await post({ version: 1, input: reordered });
      expect(reorderedReplay.statusCode, reorderedReplay.body).toBe(200);
      expect(reorderedReplay.json()).toEqual(registered.json());
      expect(await sourceRows(connection)).toEqual(stored);

      stage = "source API ownership drift guards";
      const otherHash = (hash: string) => `${hash[0] === "a" ? "b" : "a"}${hash.slice(1)}`;
      const drift: Array<[string, (value: RetainedAttemptContourImportInput) => void]> = [
        ["campaign", value => { value.scope.campaignId = randomUUID(); }],
        ["result", value => { value.scope.resultId = randomUUID(); }],
        ["attempt", value => { value.scope.resultAttemptId = randomUUID(); }],
        ["execution token", value => { value.scope.executionToken = randomUUID(); }],
        ["promise", value => { value.scope.delivery.promiseId = randomUUID(); }],
        ["remote result", value => { value.scope.delivery.remoteResultId = randomUUID(); }],
        ["remote attempt", value => { value.scope.delivery.remoteResultAttemptId = randomUUID(); }],
        ["signed sequence", value => { value.scope.delivery.progressiveEvidence.sequence++; }],
        ["signed report", value => { value.scope.delivery.progressiveEvidence.reportContentSignature = otherHash(s.delivery.progressiveEvidence.reportContentSignature); }],
        ["signed point", value => { value.scope.delivery.progressiveEvidence.pointContentSignature = otherHash(s.delivery.progressiveEvidence.pointContentSignature); }],
        ["receipt time", value => { value.scope.receipt.receivedAt = new Date(Date.parse(s.receipt.receivedAt) + 1000).toISOString(); }],
        ["manifest", value => { value.scope.sourceManifest.sha256 = otherHash(s.sourceManifest.sha256); }],
        ["manifest bytes", value => { value.scope.sourceManifest.byteSize++; }],
        ["manifest artifact", value => { value.scope.sourceManifest.artifactId = randomUUID(); }],
        ["archive generation", value => { value.scope.custody.remote.generation = String(BigInt(s.custody.remote.generation) + 1n); }],
        ["archive SHA", value => { value.scope.custody.remote.storedSha256 = otherHash(s.custody.remote.storedSha256); }],
        ["image SHA", value => { value.images[0].sha256 = otherHash(value.images[0].sha256); }],
        ["image bytes", value => { value.images[0].byteSize++; }],
        ["image owner", value => { value.images[0].remoteMediaId = randomUUID(); }],
        ["image metadata", value => { value.images[0].metadata = { ...value.images[0].metadata, changed: true }; }],
        ["image path", value => { value.images[0].originalPath = value.images[1].originalPath; }],
        ["duplicate field", value => { value.images[0].field = value.images[1].field; }],
        ["duplicate media owner", value => { value.images[0].remoteMediaId = value.images[1].remoteMediaId; }],
      ];
      for (const [label, mutate] of drift) {
        const changed = structuredClone(input);
        mutate(changed);
        const response = await post({ version: 1, input: changed });
        expect(response.statusCode, `${label}: ${response.body}`).toBe(409);
        expect(await sourceRows(connection), label).toEqual(stored);
      }
      const unknownExecution = structuredClone(input);
      unknownExecution.scope.delivery.engineJobId = randomUUID();
      const unknown = await post({ version: 1, input: unknownExecution }, url.replace(s.delivery.engineJobId, unknownExecution.scope.delivery.engineJobId));
      expect(unknown.statusCode, unknown.body).toBe(409);
      // The existing archive reader reports a missing registered binding as
      // unavailable. It must not be accepted as a fresh source attestation.
      const missingBinding = structuredClone(input);
      missingBinding.scope.custody.brokeredUploadId = randomUUID();
      const unbound = await post({ version: 1, input: missingBinding });
      expect(unbound.statusCode, unbound.body).toBe(503);
      expect(await sourceRows(connection)).toEqual(stored);

      stage = "source API permissions and revocation guards";
      await connection.execute(sql`UPDATE sync_api_permissions SET can_push=false WHERE data_type='evidence_artifacts'`);
      expect((await post()).statusCode).toBe(403);
      await connection.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type='evidence_artifacts'`);
      await connection.execute(sql`UPDATE sync_api_settings SET enabled=false WHERE id=1`);
      expect((await post()).statusCode).toBe(403);
      await connection.execute(sql`UPDATE sync_api_settings SET enabled=true WHERE id=1`);
      for (const role of ["remote-solver", "unexpected-role"]) {
        process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = role;
        expect((await post()).statusCode).toBe(403);
      }
      process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
      await connection.execute(sql`UPDATE registered_remote_solvers
        SET auth_token_hash=${createHash("sha256").update(`rotated-${token}`).digest("hex")}
        WHERE id=${s.delivery.solverId}::uuid`);
      expect((await post()).statusCode).toBe(401);
      await connection.execute(sql`UPDATE registered_remote_solvers
        SET auth_token_hash=${createHash("sha256").update(token).digest("hex")}
        WHERE id=${s.delivery.solverId}::uuid`);
      await connection.execute(sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${s.delivery.solverId}::uuid`);
      expect((await post()).statusCode).toBe(401);
      expect(await sourceRows(connection)).toEqual(stored);
      expect(await scientificState(connection)).toEqual(originalState);
      throw rollback;
    });
  } catch (error) {
    if (error !== rollback) throw retainedContourFixtureError(stage, error);
  } finally {
    if (priorRole === undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = priorRole;
  }
  expect(await sourceRows(db)).toEqual(originalSources);
  expect(await scientificState(db)).toEqual(originalState);
}
