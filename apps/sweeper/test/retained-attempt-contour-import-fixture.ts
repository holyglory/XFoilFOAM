import * as dbClient from "@aerodb/db/client";
import type { DB } from "@aerodb/db/client";
import { readRetainedContourSource, type RetainedAttemptContourImportInput } from "@aerodb/db/retained-attempt-contours";
import { sql } from "drizzle-orm";
import { mkdir, mkdtemp, readFile, rename, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { randomUUID } from "node:crypto";
import { expect, vi } from "vitest";
import { retainedContourFixtureError, type retainedAttemptContourSourceFixture } from "../../../packages/db/test/retained-attempt-contours-fixture";
import { verifyRetainedAttemptAdminContours } from "../../api/test/retained-attempt-admin-contours-fixture";
import { retainedAttemptContourCli } from "../src/retained-attempt-contour-cli";
import { retainedAttemptContourExportCli } from "../src/retained-attempt-contour-export-cli";
import type { RetainedAttemptContourExportApplied, RetainedAttemptContourExportDryRun, RetainedAttemptContourExportInventory } from "../src/retained-attempt-contour-export";
import type { RetainedContourApplyReceipt, RetainedContourDryRunReceipt, RetainedContourMediaProof, RetainedContourReadbackReceipt,
  RetainedContourRegisteredSourceInventory } from "../src/retained-attempt-contour-import";
import { CONTOUR_FIXTURE_ACCOUNT, CONTOUR_FIXTURE_GENERATION, retainedContourCloudFixture } from "./retained-attempt-contour-io-fixture";

type SourceRequest = (body: RetainedAttemptContourExportInventory, headers?: Headers) => Promise<{ version: 1; sourceSha256: string }>;
type LegacyInventory = { version: 1; input: RetainedAttemptContourImportInput; mediaProofs: RetainedContourMediaProof[] };

/** Use the existing combined worker/hub DB fixture in two explicit views.
 * Only fixture setup changes the selected pointer and owner mirror; source
 * export and authenticated hub registration execute their real SQL unchanged.
 * The mirror savepoint rolls back, then the identical authenticated request is
 * replayed in the hub view for the importer. No source validator is mocked. */
async function verifySourceExport(db: DB, input: RetainedAttemptContourImportInput,
  source: ReturnType<typeof retainedAttemptContourSourceFixture>, sourceRequest: SourceRequest,
  scratch: string, sourceRoot: string, useDatabase: (connection: DB) => void,
  useFetch: (request: typeof fetch) => void, cloudRequest: typeof fetch) {
  const s = input.scope, d = s.delivery;
  const scopeFile = join(scratch, "export-scope.json"), inventoryFile = join(scratch, "worker-inventory.json");
  await writeFile(scopeFile, JSON.stringify(s), { mode: 0o600 });
  const options = ["--execution-id", d.engineJobId, "--remote-attempt-id", d.remoteResultAttemptId,
    "--hub-scope", scopeFile, "--source-root", sourceRoot, "--inventory", inventoryFile,
    "--operation-id", input.provenance.operationId, "--actor", input.provenance.actor, "--reason", input.provenance.reason];
  const outputs: unknown[] = [];
  const invoke = async (mode: "dry-run" | "apply", signature?: string) => {
    const before = outputs.length;
    await retainedAttemptContourExportCli([mode, ...options, ...(signature ? ["--signature", signature] : [])], value => outputs.push(value));
    expect(outputs).toHaveLength(before + 1);
    return outputs.at(-1);
  };
  const [solver] = await db.execute(sql`SELECT auth_token_hash,credential_version,metadata
    FROM registered_remote_solvers WHERE id=${d.solverId}::uuid`);
  const [settings] = await db.execute(sql`SELECT remote_solver_enabled,upstream_base_url FROM sync_api_settings WHERE id=1`);
  const [selected] = await db.execute(sql`SELECT current_result_attempt_id,speed,chord,reynolds,mach
    FROM results WHERE id=${d.remoteResultId}::uuid`);
  const mode = async (connection: DB, worker: boolean) => {
    // These are reversible fixture views of two deployments, never product
    // behavior or a way for a worker to override the hub's current owner.
    await connection.execute(sql`UPDATE registered_remote_solvers SET auth_token_hash=${worker ? null : solver.auth_token_hash},
      credential_version=${worker ? 0 : solver.credential_version},
      metadata=${JSON.stringify(worker ? { source: "local-remote-solver-owner-mirror", upstreamBaseUrl: settings.upstream_base_url } : solver.metadata)}::jsonb
      WHERE id=${d.solverId}::uuid`);
    await connection.execute(sql`UPDATE sync_api_settings SET remote_solver_enabled=${worker ? true : settings.remote_solver_enabled} WHERE id=1`);
    // The unselected hub row has no solved coefficients or flow values.
    // The worker has the projected physical cell of its own selected attempt.
    await connection.execute(sql`UPDATE results r SET
      current_result_attempt_id=${worker ? d.remoteResultAttemptId : selected.current_result_attempt_id}::uuid,
      speed=${worker ? sql`(revision.snapshot#>>'{flowState,speedMps}')::float8` : selected.speed},
      chord=${worker ? sql`(revision.snapshot#>>'{referenceGeometry,referenceLengthM}')::float8` : selected.chord},
      reynolds=${worker ? sql`(revision.snapshot#>>'{derived,reynolds}')::bigint` : selected.reynolds},
      mach=${worker ? sql`COALESCE(revision.snapshot#>>'{derived,mach}',revision.snapshot#>>'{flowState,mach}')::float8` : selected.mach}
      FROM simulation_preset_revisions revision
      WHERE r.id=${d.remoteResultId}::uuid AND revision.id=r.simulation_preset_revision_id`);
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = worker ? "remote-solver" : "hub";
  };
  const rollback = new Error("Restore exact HZ source mirror");
  let exported: RetainedAttemptContourExportInventory | undefined;
  let sourceReceipt: Awaited<ReturnType<SourceRequest>> | undefined;
  let requests = 0;
  let stage = "worker source mirror setup";
  try {
    await db.transaction(async transaction => {
      const connection = transaction as unknown as DB;
      useDatabase(connection);
      await mode(connection, true);
      // A dry run may not contact either upstream or cloud storage.
      useFetch(async () => { throw new Error("Source preview attempted an HTTP request"); });
      stage = "worker source export preview";
      const dry = await invoke("dry-run") as RetainedAttemptContourExportDryRun;
      exported = JSON.parse(await readFile(inventoryFile, "utf8")) as RetainedAttemptContourExportInventory;
      expect(Object.keys(exported).sort()).toEqual(["input", "version"]);
      expect(exported).toMatchObject({ version: 1, input: { scope: s, provenance: input.provenance } });
      expect([...exported.input.images].sort((a, b) => a.field.localeCompare(b.field)))
        .toEqual([...input.images].sort((a, b) => a.field.localeCompare(b.field)));
      expect(dry).toMatchObject({ version: 1, imageCount: 8, executionId: d.engineJobId,
        remoteResultAttemptId: d.remoteResultAttemptId, signature: expect.stringMatching(/^[a-f0-9]{64}$/) });
      expect(new Set(dry.images.map(image => image.pixelSha256)).size).toBe(8);
      expect(JSON.stringify(dry)).not.toContain(sourceRoot);
      expect(JSON.stringify(exported)).not.toContain("receiptHmac");
      await expect(invoke("apply", "0".repeat(64))).rejects.toThrow();
      expect(requests).toBe(0);
      // Both an intact-looking final PNG mutation and changed DB metadata
      // invalidate the exact export preview before an authenticated POST.
      const path = join(sourceRoot, source.images[0].originalPath), original = await readFile(path), changed = Buffer.from(original);
      changed[changed.length - 1] ^= 1;
      await writeFile(path, changed);
      await expect(invoke("apply", dry.signature)).rejects.toThrow();
      await writeFile(path, original);
      stage = "worker source export ownership guards";
      for (const mutation of [
        sql`UPDATE results SET speed=speed+0.125 WHERE id=${d.remoteResultId}::uuid`,
        sql`UPDATE results SET chord=chord+0.01 WHERE id=${d.remoteResultId}::uuid`,
        sql`UPDATE results SET reynolds=reynolds+1 WHERE id=${d.remoteResultId}::uuid`,
        sql`UPDATE results SET mach=mach+0.001 WHERE id=${d.remoteResultId}::uuid`,
        sql`UPDATE result_media SET evidence_sha256=${"0".repeat(64)} WHERE id=${source.images[0].remoteMediaId}::uuid`,
        sql`UPDATE result_media SET color_scale_version=1 WHERE id=${source.images[0].remoteMediaId}::uuid`,
        sql`DELETE FROM result_media WHERE id=${source.images[0].remoteMediaId}::uuid`,
        sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${d.solverId}::uuid`,
      ]) {
        const restore = new Error("Restore invalid original worker source");
        try {
          await connection.transaction(async nested => {
            useDatabase(nested as unknown as DB);
            await nested.execute(mutation);
            await expect(invoke("apply", dry.signature)).rejects.toThrow();
            throw restore;
          });
        } catch (error) { if (error !== restore) throw error; }
        finally { useDatabase(connection); }
        expect(requests).toBe(0);
      }
      useFetch(async (url, init) => {
        expect(new URL(String(url)).pathname).toBe(`/api/sync/v1/progressive-executions/${d.engineJobId}/retained-contour-source`);
        expect(init?.method).toBe("POST");
        expect(init?.redirect).toBe("error");
        expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBeTruthy();
        const body = JSON.parse(String(init?.body)) as RetainedAttemptContourExportInventory;
        expect(body).toEqual(exported);
        expect(Object.keys(body).sort()).toEqual(["input", "version"]);
        for (const image of body.input.images) expect(Object.keys(image).sort()).toEqual([
          "byteSize", "field", "height", "metadata", "mimeType", "originalPath", "remoteMediaId", "role", "sha256", "width",
        ].sort());
        requests++;
        try {
          // The real API sees the authoritative hub view and existing worker
          // authentication. It independently checks the exact receipt/archive.
          await mode(connection, false);
          stage = "worker authenticated source registration";
          sourceReceipt = await sourceRequest(body, new Headers(init?.headers));
          expect(await readRetainedContourSource(connection, body.input)).toEqual(sourceReceipt);
          return Response.json(sourceReceipt);
        } finally { await mode(connection, true); }
      });
      stage = "worker source export apply";
      const applied = await invoke("apply", dry.signature) as RetainedAttemptContourExportApplied;
      expect(applied).toMatchObject({ version: 1, kind: "retained-attempt-contour-export-applied",
        sourceSha256: sourceReceipt!.sourceSha256, requestSha256: dry.requestSha256, imageCount: 8 });
      expect(requests).toBe(1);
      expect(await readFile(inventoryFile, "utf8")).toBe(JSON.stringify(exported) + "\n");
      throw rollback;
    });
  } catch (error) { if (error !== rollback) throw retainedContourFixtureError(stage, error); }
  finally { process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub"; useDatabase(db); useFetch(cloudRequest); }
  expect(exported).toBeDefined();
  expect(sourceReceipt).toBeDefined();
  await expect(readRetainedContourSource(db, input)).rejects.toThrow();
  expect(await sourceRequest(exported!)).toEqual(sourceReceipt);
  expect(await readRetainedContourSource(db, input)).toEqual(sourceReceipt);
  return { ...exported!, sourceProof: { kind: "registered-worker-source" as const, sourceSha256: sourceReceipt!.sourceSha256 } };
}

/** Extend the real closed-progressive receipt family BEFORE its first registry
 * insertion. A savepoint rolls this whole operator/API journey back, so the
 * existing DB tests still start with an empty registry. No source receipt,
 * verifier, decoder, registration, auth or eligibility check is replaced.
 * security-assumptions.md: original trusted identities, exact custody,
 * immutable receipts, closed promises, server-side auth and private history. */
export async function verifyRetainedAttemptContourOperator(
  db: DB,
  input: RetainedAttemptContourImportInput,
  source: ReturnType<typeof retainedAttemptContourSourceFixture>,
  sourceRequest?: SourceRequest,
) {
  const scratch = await mkdtemp(join(tmpdir(), "retained-contour-operator-"));
  const sourceRoot = join(scratch, "source"), inventoryFile = join(scratch, "inventory.json"), receiptFile = join(scratch, "applied.json");
  const cloud = retainedContourCloudFixture();
  const legacy: LegacyInventory = { version: 1, input: structuredClone(input),
    // The complete manifest owns the result and attempt IDs. Individual
    // retainedMedia entries contain image metadata only.
    mediaProofs: source.images.map((image) => ({ remoteMediaId: image.remoteMediaId,
      document: "manifest", pointer: "" })) };
  let inventory: LegacyInventory | RetainedContourRegisteredSourceInventory = source.originalPaths ?
    { version: 1, input: structuredClone(input), sourceProof: { kind: "registered-worker-source", sourceSha256: "0".repeat(64) } } : legacy;
  const priorRole = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE, priorBucket = process.env.AIRFOILFOAM_EVIDENCE_BUCKET;
  const rollback = new Error("Restore real contour operator/API journey");
  let stage = "operator source setup";
  try {
    await mkdir(sourceRoot, { mode: 0o700 });
    for (const [path, bytes] of [[source.originalPath, source.manifestBytes],
      ...source.images.map((image, index) => [image.originalPath, source.bytes[index]] as const)] as const) {
      await mkdir(dirname(join(sourceRoot, path)), { recursive: true, mode: 0o700 });
      await writeFile(join(sourceRoot, path), bytes, { mode: 0o600 });
    }
    await writeFile(inventoryFile, JSON.stringify(inventory), { mode: 0o600 });
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
    process.env.AIRFOILFOAM_EVIDENCE_BUCKET = cloud.bucket;
    try {
      await db.transaction(async rawTransaction => {
        const connection = rawTransaction as unknown as DB;
        // Borrow the fixture's real transaction instead of opening a second
        // session that cannot see its uncommitted signed report and archive.
        // SQL executes unchanged; the CLI closes only its borrowed handle.
        const end = vi.fn(async () => {});
        let borrowedConnection = connection;
        const client = vi.spyOn(dbClient, "createClient").mockImplementation(() => ({
          db: borrowedConnection, sql: { end },
        }) as unknown as ReturnType<typeof dbClient.createClient>);
        const transport = vi.spyOn(globalThis, "fetch").mockImplementation(cloud.request);
        const outputs: unknown[] = [];
        const destination = ["--bucket", cloud.bucket, "--hub-account", CONTOUR_FIXTURE_ACCOUNT];
        const invoke = async (mode: "dry-run" | "apply" | "readback", extra: string[] = []) => {
          const args = mode === "readback" ? [mode, "--receipt", receiptFile, ...destination, ...extra] :
            [mode, "--inventory", inventoryFile, "--source-root", sourceRoot, ...destination, ...extra];
          const previous = outputs.length;
          await retainedAttemptContourCli(args, receipt => outputs.push(receipt));
          expect(outputs).toHaveLength(previous + 1);
          return outputs.at(-1);
        };
        const refused = async (action: () => Promise<unknown>) => {
          const before = outputs.length;
          await expect(action()).rejects.toThrow();
          expect(outputs).toHaveLength(before);
        };
        const registry = async () => [...await connection.execute(sql`SELECT to_jsonb(c) AS row FROM retained_attempt_contours c
          WHERE result_attempt_id=${input.scope.resultAttemptId}::uuid ORDER BY id`)];
        const scientificState = async () => {
          const s = input.scope, job = s.delivery.engineJobId;
          const queries = [
            sql`SELECT to_jsonb(r) AS row FROM results r WHERE id=${s.resultId}::uuid`,
            sql`SELECT to_jsonb(a) AS row FROM result_attempts a WHERE sim_job_id=${job}::uuid ORDER BY id`,
            sql`SELECT to_jsonb(j) AS row FROM sim_jobs j WHERE id=${job}::uuid`,
            sql`SELECT to_jsonb(p) AS row FROM sync_sweep_promises p WHERE id=${s.delivery.promiseId}::uuid`,
            sql`SELECT to_jsonb(p) AS row FROM sync_sweep_promise_points p WHERE promise_id=${s.delivery.promiseId}::uuid ORDER BY id`,
            sql`SELECT to_jsonb(r) AS row FROM progressive_remote_evidence_receipts r WHERE sim_job_id=${job}::uuid ORDER BY point_content_signature`,
            sql`SELECT to_jsonb(a) AS row FROM progressive_cfd_attempts a WHERE sim_job_id=${job}::uuid ORDER BY token`,
            sql`SELECT to_jsonb(u) AS row FROM progressive_cfd_units u WHERE id IN
              (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${job}::uuid) ORDER BY id`,
            sql`SELECT to_jsonb(e) AS row FROM progressive_cfd_evidence e WHERE result_attempt_id IN
              (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid) ORDER BY result_attempt_id`,
            sql`SELECT to_jsonb(c) AS row FROM result_classifications c WHERE result_attempt_id IN
              (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid) ORDER BY result_attempt_id`,
            sql`SELECT to_jsonb(c) AS row FROM result_canonical_selections c WHERE result_attempt_id IN
              (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid) ORDER BY result_attempt_id`,
            sql`SELECT to_jsonb(m) AS row FROM result_media m WHERE result_id=${s.resultId}::uuid ORDER BY id`,
          ];
          return Promise.all(queries.map(async query => [...await connection.execute(query)]));
        };
        const saveInventory = (value: unknown) => writeFile(inventoryFile, JSON.stringify(value));
        const firstPath = join(sourceRoot, source.images[0].originalPath);
        try {
          expect(await registry()).toEqual([]);
          stage = "operator scientific-state snapshot";
          const originalState = await scientificState();
          if (source.originalPaths) {
            expect(sourceRequest).toBeDefined();
            await refused(() => invoke("dry-run"));
            expect(cloud.uploads).toBe(0);
            stage = "worker source export and hub registration";
            inventory = await verifySourceExport(connection, input, source, sourceRequest!, scratch, sourceRoot,
              next => { borrowedConnection = next; }, next => transport.mockImplementation(next), cloud.request);
            await saveInventory(inventory);
            expect(await scientificState()).toEqual(originalState);
          }
          stage = "operator import preview and source guards";
          const dry = await invoke("dry-run") as RetainedContourDryRunReceipt;
          expect(dry).toMatchObject({ version: 1, kind: "retained-attempt-contour-dry-run",
            signature: expect.stringMatching(/^[a-f0-9]{64}$/), originalMediaProofSha256: expect.stringMatching(/^[a-f0-9]{64}$/),
            manifestMemberSetSha256: expect.stringMatching(/^[a-f0-9]{64}$/), destination: { bucket: cloud.bucket } });
          expect(dry.sources).toHaveLength(8);
          if ("sourceProof" in inventory) expect(dry.sourceProof).toEqual(inventory.sourceProof);
          expect(new Set(dry.sources.map(image => image.pixelSha256)).size).toBe(8);
          expect(await registry()).toEqual([]);
          expect(cloud.uploads).toBe(0);
          expect(cloud.reads).toBe(0);
          expect(await scientificState()).toEqual(originalState);
          expect(JSON.stringify(dry)).not.toContain(sourceRoot);
          expect(JSON.stringify(dry)).not.toContain("disposable-fixture-workload-token");

          await refused(() => invoke("apply", ["--signature", "0".repeat(64)]));
          expect(cloud.uploads).toBe(0);
          for (const alter of [
            (value: LegacyInventory) => { value.mediaProofs = value.mediaProofs.slice(1); },
            (value: LegacyInventory) => { value.mediaProofs[0].pointer = "/originalSource/remoteResultAttemptId"; },
            (value: LegacyInventory) => { value.mediaProofs[0].pointer = "/retainedMedia/0"; },
            (value: LegacyInventory) => { value.mediaProofs[0].pointer = "/retainedMedia/1"; },
            (value: LegacyInventory) => { value.mediaProofs[0].pointer = "/__proto__/retainedMedia/0"; },
            (value: LegacyInventory) => { value.input.images[0].metadata = { renderer: "invented" }; },
            (value: LegacyInventory) => {
              value.input.images[0].remoteMediaId = randomUUID();
              value.mediaProofs[0].remoteMediaId = value.input.images[0].remoteMediaId;
            },
          ]) {
            const changed = structuredClone(legacy);
            alter(changed);
            await saveInventory(changed);
            await refused(() => invoke("dry-run"));
            expect(cloud.uploads).toBe(0);
            expect(await registry()).toEqual([]);
          }
          await saveInventory({ ...inventory, verifiedObjects: source.objects });
          await refused(() => invoke("dry-run"));
          if ("sourceProof" in inventory) {
            for (const change of [
              (value: RetainedContourRegisteredSourceInventory) => { value.sourceProof.sourceSha256 = "0".repeat(64); },
              (value: RetainedContourRegisteredSourceInventory) => { value.input.images[0].metadata = { ...value.input.images[0].metadata, changed: true }; },
              (value: RetainedContourRegisteredSourceInventory) => { value.input.images[0].remoteMediaId = randomUUID(); },
              (value: RetainedContourRegisteredSourceInventory) => { value.input.images[0].sha256 = "0".repeat(64); },
              (value: RetainedContourRegisteredSourceInventory) => { value.input.scope.custody.remote.generation = "9007199254740993124"; },
            ]) {
              const changed = structuredClone(inventory);
              change(changed);
              await saveInventory(changed);
              await refused(() => invoke("dry-run"));
              expect(cloud.uploads).toBe(0);
              expect(await registry()).toEqual([]);
            }
            await saveInventory({ ...inventory, mediaProofs: legacy.mediaProofs });
            await refused(() => invoke("dry-run"));
          }
          const originalMetadata = source.originalPaths ? '"kind":"image"' : '"renderer":"retained-source-fixture"';
          for (const invalidJson of [
            JSON.stringify(inventory).replace('{"version":1,', '{"version":2,"version":1,'),
            JSON.stringify(inventory).replace(originalMetadata, `${originalMetadata},"exact":9007199254740993123456789`),
          ]) {
            expect(invalidJson).not.toBe(JSON.stringify(inventory));
            await writeFile(inventoryFile, invalidJson);
            await refused(() => invoke("dry-run"));
            expect(cloud.uploads).toBe(0);
          }
          await saveInventory(inventory);
          const original = await readFile(firstPath), changed = Buffer.from(original);
          changed[changed.length - 1] ^= 1;
          await writeFile(firstPath, changed);
          await refused(() => invoke("dry-run"));
          await writeFile(firstPath, original);

          const secondPath = join(sourceRoot, source.images[1].originalPath);
          for (const target of [firstPath, secondPath, dirname(secondPath), join(sourceRoot, source.originalPath),
            dirname(firstPath), sourceRoot, inventoryFile]) {
            const held = `${target}.original`;
            await rename(target, held);
            try {
              await symlink(held, target);
              await refused(() => invoke("dry-run"));
              expect(cloud.uploads).toBe(0);
            } finally {
              await rm(target);
              await rename(held, target);
            }
          }
          expect(await registry()).toEqual([]);

          // A source changes after create-only upload. All started uploads
          // finish, but no success receipt or registry row may be published.
          let changedDuringUpload = false;
          cloud.state.afterUpload = async () => {
            if (changedDuringUpload) return;
            changedDuringUpload = true;
            await writeFile(firstPath, changed);
          };
          await refused(() => invoke("apply", ["--signature", dry.signature]));
          expect(changedDuringUpload).toBe(true);
          expect(cloud.uploads).toBe(8);
          expect(await registry()).toEqual([]);
          expect(await scientificState()).toEqual(originalState);
          cloud.state.afterUpload = undefined;
          await writeFile(firstPath, original);

          stage = "operator import apply and replay";
          const applied = await invoke("apply", ["--signature", dry.signature]) as RetainedContourApplyReceipt;
          expect(applied).toMatchObject({ version: 1, kind: "retained-attempt-contour-applied", inserted: true,
            dryRunSignature: dry.signature, registration: { resultId: input.scope.resultId, resultAttemptId: input.scope.resultAttemptId,
              inventoryId: expect.any(String), importSignature: dry.scope.signature,
              registrationSignature: expect.stringMatching(/^[a-f0-9]{64}$/) } });
          expect(applied.readback.attachments).toHaveLength(8);
          for (const image of applied.readback.attachments) {
            const decoded = dry.sources.find(candidate => candidate.remoteMediaId === image.remoteMediaId)!;
            expect(image).toMatchObject({ generation: CONTOUR_FIXTURE_GENERATION, sha256: decoded.sha256,
              byteSize: decoded.byteSize, pixelSha256: decoded.pixelSha256 });
          }
          const registered = await registry();
          expect(registered).toHaveLength(1);
          if ("sourceProof" in inventory) {
            expect(applied.registration.sourceProof).toEqual(inventory.sourceProof);
            expect(applied.readback.sourceProof).toEqual(inventory.sourceProof);
          }
          expect(await scientificState()).toEqual(originalState);
          const replay = await invoke("apply", ["--signature", dry.signature]) as RetainedContourApplyReceipt;
          expect(replay.inserted).toBe(false);
          expect(replay.registration).toEqual(applied.registration);
          expect(await registry()).toEqual(registered);
          expect(cloud.uploads).toBe(8);
          expect(await scientificState()).toEqual(originalState);
          stage = "operator pinned readback and receipt guards";
          await writeFile(receiptFile, JSON.stringify(applied), { mode: 0o600 });
          await rename(sourceRoot, sourceRoot + ".unavailable");
          try {
            const readback = await invoke("readback") as RetainedContourReadbackReceipt;
            expect(readback).toMatchObject({ ...applied.registration, version: 1, kind: "retained-attempt-contour-readback" });
            expect(readback.attachments.map(image => [image.remoteMediaId, image.pixelSha256]))
              .toEqual(applied.readback.attachments.map(image => [image.remoteMediaId, image.pixelSha256]));
          } finally {
            await rename(sourceRoot + ".unavailable", sourceRoot);
          }
          for (const key of ["resultId", "resultAttemptId", "inventoryId", "importSignature", "registrationSignature"] as const) {
            const tampered = structuredClone(applied);
            tampered.registration[key] = key.endsWith("Signature") ? "0".repeat(64) : randomUUID();
            await writeFile(receiptFile, JSON.stringify(tampered));
            await refused(() => invoke("readback"));
          }
          await writeFile(receiptFile, JSON.stringify(applied));
          if ("sourceProof" in inventory) {
            const changed = structuredClone(applied);
            changed.registration.sourceProof!.sourceSha256 = "0".repeat(64);
            await writeFile(receiptFile, JSON.stringify(changed));
            await refused(() => invoke("readback"));
            // Removing the source selector cannot turn authenticated-source
            // readback into the legacy path or bypass a current revocation.
            const withoutSelector = structuredClone(applied);
            delete withoutSelector.registration.sourceProof;
            const restore = new Error("Restore currently revoked readback owner");
            try {
              await connection.transaction(async transaction => {
                const current = transaction as unknown as DB;
                borrowedConnection = current;
                await current.execute(sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp()
                  WHERE id=${input.scope.delivery.solverId}::uuid`);
                await writeFile(receiptFile, JSON.stringify(withoutSelector));
                const reads = cloud.reads;
                await refused(() => invoke("readback"));
                expect(cloud.reads).toBe(reads);
                expect(await registry()).toEqual(registered);
                throw restore;
              });
            } catch (error) { if (error !== restore) throw error; }
            finally { borrowedConnection = connection; }
            await writeFile(receiptFile, JSON.stringify(applied));
          }
          stage = "admin private contour API journey";
          await verifyRetainedAttemptAdminContours(connection, input, source, cloud);
          expect(await registry()).toEqual(registered);
          expect(await scientificState()).toEqual(originalState);
          expect(new Set(cloud.pinned)).toEqual(new Set([CONTOUR_FIXTURE_GENERATION]));
          expect(end).toHaveBeenCalled();
          throw rollback;
        } finally {
          transport.mockRestore();
          client.mockRestore();
        }
      });
    } catch (error) {
      if (error !== rollback) throw error;
    }
    stage = "operator rollback preservation";
    expect(await db.execute(sql`SELECT id FROM retained_attempt_contours WHERE result_attempt_id=${input.scope.resultAttemptId}::uuid`)).toHaveLength(0);
    expect(await db.execute(sql`SELECT result_attempt_id FROM retained_contour_sources WHERE result_attempt_id=${input.scope.resultAttemptId}::uuid`)).toHaveLength(0);
  } catch (error) {
    throw retainedContourFixtureError(stage, error);
  } finally {
    if (priorRole === undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = priorRole;
    if (priorBucket === undefined) delete process.env.AIRFOILFOAM_EVIDENCE_BUCKET;
    else process.env.AIRFOILFOAM_EVIDENCE_BUCKET = priorBucket;
    await rm(scratch, { recursive: true, force: true });
  }
}
