import { ALL_IMAGE_FIELDS, airfoils, type DB, resultAttempts, resultMedia, results } from "@aerodb/db";
import { eq, sql } from "drizzle-orm";
import Fastify from "fastify";
import { createHash, randomUUID } from "node:crypto";
import { Readable } from "node:stream";
import { expect, vi } from "vitest";

import { mediaStore } from "../src/media-store";
import { registerRoutes } from "../src/routes";
import { assembleSim } from "../src/services/sim";
import { resolvePublicMediaAttempt } from "../src/services/sim-attempt";

/** Exercise the real read queries/routes against transaction-local copies.
 * Deliberately malformed owners never touch immutable public attempts, and
 * diagnostic access never changes the classifier or publication gate. */
export async function verifyUnselectedFieldMedia(
  db: DB,
  source: { slug: string; resultId: string; attemptId: string },
) {
  const rollback = new Error("Rollback isolated unselected field media fixture");
  try {
    await db.transaction(async transaction => {
      const connection = transaction as unknown as DB;
      for (const [table, predicate] of [
        ["results", sql`id=${source.resultId}::uuid`],
        ["result_attempts", sql`result_id=${source.resultId}::uuid`],
        ["result_media", sql`result_id=${source.resultId}::uuid`],
        ["solver_evidence_artifacts", sql`result_id=${source.resultId}::uuid`],
        ["result_classifications", sql`result_attempt_id=${source.attemptId}::uuid`],
        ["airfoils", sql`id=(SELECT airfoil_id FROM results WHERE id=${source.resultId}::uuid)`],
      ] as const) {
        await connection.execute(sql`CREATE TEMP TABLE ${sql.identifier(table)} ON COMMIT DROP AS
          SELECT * FROM public.${sql.identifier(table)} WHERE ${predicate}`);
      }
      // These isolated read-model rows model visibility, not accepted CFD.
      // No real campaign, current epoch, solver row or publication is changed.
      for (const table of [
        "progressive_cfd_evidence", "progressive_cfd_attempts", "progressive_cfd_units",
        "progressive_work", "progressive_generations", "calculation_epochs", "sim_campaigns",
      ]) {
        await connection.execute(sql`CREATE TEMP TABLE ${sql.identifier(table)} ON COMMIT DROP AS
          SELECT * FROM public.${sql.identifier(table)} WITH NO DATA`);
      }
      const [attempt] = await connection.select().from(resultAttempts)
        .where(eq(resultAttempts.id, source.attemptId));
      const [manifest] = await connection.execute(sql`SELECT id,sha256 FROM solver_evidence_artifacts
        WHERE result_attempt_id=${source.attemptId}::uuid AND kind='manifest'`);
      expect(attempt).toBeTruthy();
      expect(manifest?.sha256).toMatch(/^[a-f0-9]{64}$/);
      const manifestSha = String(manifest.sha256);
      const job = randomUUID();
      const epoch = randomUUID();
      const campaign = randomUUID();
      const plan = randomUUID();
      const generation = randomUUID();
      const work = randomUUID();
      const unit = randomUUID();
      const token = randomUUID();
      await connection.execute(sql`UPDATE results SET current_result_attempt_id=NULL WHERE id=${source.resultId}::uuid`);
      await connection.execute(sql`UPDATE result_attempts SET sim_job_id=${job}::uuid,
        status='failed',valid_for_polar=false,converged=false,unsteady=false,regime='rans',
        cl=NULL,cd=NULL,cm=NULL,cl_cd=NULL,error='retained diagnostic failure',evidence_payload='{}'::jsonb
        WHERE id=${source.attemptId}::uuid`);
      await connection.execute(sql`UPDATE solver_evidence_artifacts SET sim_job_id=${job}::uuid
        WHERE result_attempt_id=${source.attemptId}::uuid`);
      await connection.execute(sql`UPDATE result_classifications SET state='rejected'
        WHERE result_attempt_id=${source.attemptId}::uuid`);
      await connection.execute(sql`INSERT INTO calculation_epochs(id,current,reason) VALUES(${epoch}::uuid,true,'media read fixture')`);
      await connection.execute(sql`INSERT INTO sim_campaigns(id,status,current_plan_revision_id)
        VALUES(${campaign}::uuid,'active',${plan}::uuid)`);
      await connection.execute(sql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,status)
        VALUES(${generation}::uuid,${epoch}::uuid,${campaign}::uuid,${plan}::uuid,'active')`);
      await connection.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id)
        VALUES(${work}::uuid,${generation}::uuid,${"a".repeat(64)})`);
      await connection.execute(sql`INSERT INTO progressive_cfd_units(id,work_id) VALUES(${unit}::uuid,${work}::uuid)`);
      await connection.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,sim_job_id)
        VALUES(${token}::uuid,${unit}::uuid,${job}::uuid)`);
      await connection.execute(sql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id)
        VALUES(${token}::uuid,${source.attemptId}::uuid)`);
      await connection.delete(resultMedia).where(eq(resultMedia.resultId, source.resultId));

      const profile = `attempt-media:v1:${source.attemptId}:zoom2`;
      const imageBytes = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYII=", "base64");
      const videoBytes = Buffer.from("00000018667479706d703432000000006d70343269736f6d", "hex");
      const payloads = new Map<string, Buffer>();
      const media: Array<typeof resultMedia.$inferInsert> = [];
      function add(field: string, kind: "image" | "video", role: "instantaneous" | "mean", renderProfileKey = profile,
        extra: Partial<typeof resultMedia.$inferInsert> = {}) {
        const id = randomUUID();
        const bytes = kind === "video" ? videoBytes : imageBytes;
        const storageKey = `test-fixtures/${source.attemptId}/${id}.bin`;
        const row = {
          id, resultId: source.resultId, resultAttemptId: source.attemptId,
          field, kind, role, renderProfileKey, storageKey,
          mimeType: kind === "video" ? "video/mp4" : "image/png",
          evidenceSha256: manifestSha,
          sha256: createHash("sha256").update(bytes).digest("hex"), byteSize: bytes.length,
          createdAt: new Date("2026-01-01T00:00:00Z"), ...extra,
        };
        media.push(row);
        payloads.set(storageKey, bytes);
        return row;
      }
      const expected = ALL_IMAGE_FIELDS.map(field => {
        const image = add(field, "image", "instantaneous");
        // An unrelated profile must not supply a missing playback role.
        const video = field === "velocity_x" ? null : add(field, "video", "instantaneous");
        const mean = field === "velocity_x" ? null : add(field, "image", "mean");
        add(field, "video", "instantaneous", "unrelated-newer-profile", { createdAt: new Date("2026-02-01T00:00:00Z") });
        add(field, "image", "mean", "unrelated-newer-profile");
        return { field, image, video, mean, primary: video ?? image };
      });
      // Neither a wrong manifest nor an image MIME on a video may win selection.
      add("pressure", "video", "instantaneous", `${profile}:wrong-manifest`, {
        evidenceSha256: "f".repeat(64), createdAt: new Date("2026-03-01T00:00:00Z"),
      });
      add("pressure", "video", "instantaneous", `${profile}:wrong-mime`, {
        mimeType: "image/png", createdAt: new Date("2026-03-01T00:00:00Z"),
      });
      await connection.insert(resultMedia).values(media);
      const otherAttemptId = randomUUID();
      await connection.insert(resultAttempts).values({
        ...attempt, id: otherAttemptId, engineJobId: `other-media-${otherAttemptId}`,
      });
      const otherMediaId = randomUUID();
      await connection.insert(resultMedia).values({
        ...expected[0]!.primary, id: otherMediaId, resultAttemptId: otherAttemptId,
        storageKey: `test-fixtures/${otherAttemptId}/other.bin`,
        createdAt: new Date("2026-04-01T00:00:00Z"),
      });

      // Route/service imports share this object; keep every read on the same
      // transaction, including visibility SQL, without replacing query results.
      const select = vi.spyOn(db, "select").mockImplementation(connection.select.bind(connection));
      const execute = vi.spyOn(db, "execute").mockImplementation(connection.execute.bind(connection));
      const fetch = vi.fn(async () => { throw new Error("A stored-media read must not render or fetch engine data"); });
      vi.stubGlobal("fetch", fetch);
      const stream = vi.spyOn(mediaStore, "stream").mockImplementation(async key => {
        const bytes = payloads.get(key);
        if (!bytes) throw new Error(`Unexpected media owner: ${key}`);
        return { stream: Readable.from(bytes), mime: "application/octet-stream", size: bytes.length };
      });
      const app = Fastify({ logger: false });
      try {
        await registerRoutes(app);
        const simUrl = `/api/airfoils/${source.slug}/sim?resultId=${source.resultId}&resultAttemptId=${source.attemptId}`;
        const mediaUrl = `/api/results/${source.resultId}/media?resultAttemptId=${source.attemptId}`;
        const evidenceUrl = `/api/results/${source.resultId}/evidence?resultAttemptId=${source.attemptId}`;
        const detail = await assembleSim(source.slug, undefined, undefined, source.resultId, source.attemptId);
        expect(detail).toMatchObject({
          resultId: source.resultId, resultAttemptId: source.attemptId,
          status: "evidence", cl: null, cd: null, renderTarget: null,
          observation: { classification: "rejected", error: "retained diagnostic failure" },
        });
        expect(detail?.availableFields.slice().sort()).toEqual([...ALL_IMAGE_FIELDS].sort());
        const response = await app.inject({ url: simUrl });
        expect(response.statusCode, response.body).toBe(200);
        const body = response.json();
        expect(body).toMatchObject({ resultAttemptId: source.attemptId, status: "evidence", renderTarget: null });
        for (const entry of expected) {
          const field = body.media[entry.field];
          expect(field).toMatchObject({
            id: entry.primary.id, resultId: source.resultId, resultAttemptId: source.attemptId,
            field: entry.field, kind: entry.primary.kind, mimeType: entry.primary.mimeType,
            renderProfileKey: profile, evidenceSha256: manifestSha,
            sha256: entry.primary.sha256, byteSize: entry.primary.byteSize,
            url: `/api/result-media/${entry.primary.id}`,
            imageId: entry.image.id, imageMimeType: "image/png", imageUrl: `/api/result-media/${entry.image.id}`,
          });
          if (entry.video && entry.mean) {
            expect(field).toMatchObject({
              videoId: entry.video.id, videoMimeType: "video/mp4", videoUrl: `/api/result-media/${entry.video.id}`,
              meanId: entry.mean.id, meanMimeType: "image/png", meanUrl: `/api/result-media/${entry.mean.id}`,
            });
          } else {
            for (const key of ["videoId", "videoUrl", "meanId", "meanUrl"]) expect(field).not.toHaveProperty(key);
          }
          for (const artifact of [entry.image, entry.video, entry.mean]) {
            if (!artifact) continue;
            const raw = await app.inject({ url: `/api/result-media/${artifact.id}` });
            expect(raw.statusCode, raw.body).toBe(200);
            expect(raw.headers["content-type"]).toBe(artifact.mimeType);
            expect(Number(raw.headers["content-length"])).toBe(artifact.byteSize);
            expect(raw.rawPayload).toEqual(payloads.get(artifact.storageKey));
            expect(stream).toHaveBeenLastCalledWith(artifact.storageKey);
          }
        }
        expect(await resolvePublicMediaAttempt(source.resultId, source.attemptId))
          .toEqual({ id: source.resultId, resultAttemptId: source.attemptId });
        const listed = await app.inject({ url: mediaUrl });
        expect(listed.statusCode, listed.body).toBe(200);
        expect(listed.json().items.map((row: { id: string }) => row.id).sort()).toEqual(media.map(row => row.id).sort());
        for (const row of listed.json().items) {
          const stored = media.find(item => item.id === row.id)!;
          expect(row).toMatchObject({
            resultId: source.resultId, resultAttemptId: source.attemptId,
            field: stored.field, kind: stored.kind, role: stored.role, mimeType: stored.mimeType,
            renderProfileKey: stored.renderProfileKey, evidenceSha256: stored.evidenceSha256,
            sha256: stored.sha256, byteSize: stored.byteSize, url: `/api/result-media/${row.id}`,
          });
        }
        const evidence = await app.inject({ url: evidenceUrl });
        expect(evidence.statusCode, evidence.body).toBe(200);
        expect(evidence.json().media.map((row: { id: string }) => row.id).sort()).toEqual(media.map(row => row.id).sort());
        expect(evidence.json().artifacts).toEqual(expect.arrayContaining([
          expect.objectContaining({ id: manifest.id, kind: "manifest", sha256: manifestSha }),
        ]));
        for (const [url, empty] of [
          [`/api/results/${source.resultId}/media`, { items: [] }],
          [`/api/results/${source.resultId}/evidence`, { artifacts: [], media: [], customRenders: [] }],
        ] as const) {
          const defaultRead = await app.inject({ url });
          expect(defaultRead.statusCode).toBe(200);
          expect(defaultRead.json()).toEqual(empty);
        }
        // Diagnostic access cannot publish this failed attempt as a solved point.
        expect(await assembleSim(source.slug, undefined, undefined, source.resultId)).toBeNull();
        const selectedOnly = await app.inject({ url: `/api/airfoils/${source.slug}/sim?resultId=${source.resultId}` });
        expect(selectedOnly.statusCode).toBe(404);
        // Selecting another attempt must not retarget an explicit historic read.
        await connection.update(results).set({ currentResultAttemptId: otherAttemptId }).where(eq(results.id, source.resultId));
        const historic = await app.inject({ url: simUrl });
        expect(historic.statusCode, historic.body).toBe(200);
        expect(historic.json().media).toEqual(body.media);
        expect(historic.json().renderTarget).toBeNull();
        const selectedMedia = await app.inject({ url: `/api/results/${source.resultId}/media` });
        expect(selectedMedia.statusCode).toBe(200);
        expect(selectedMedia.json().items.map((row: { id: string }) => row.id)).toEqual([otherMediaId]);
        await connection.update(results).set({ currentResultAttemptId: null }).where(eq(results.id, source.resultId));

        // A media checksum alone cannot confer a different manifest's owner.
        await connection.execute(sql`UPDATE solver_evidence_artifacts SET engine_job_id='unrelated-engine-job'
          WHERE id=${manifest.id}::uuid`);
        const wrongManifest = await app.inject({ url: simUrl });
        expect(wrongManifest.statusCode, wrongManifest.body).toBe(200);
        expect(wrongManifest.json()).toMatchObject({ status: "evidence", availableFields: [], media: {}, renderTarget: null });
        await connection.execute(sql`UPDATE solver_evidence_artifacts SET engine_job_id=${attempt.engineJobId}
          WHERE id=${manifest.id}::uuid`);
        const restoredManifest = await app.inject({ url: simUrl });
        expect(restoredManifest.statusCode).toBe(200);
        expect(restoredManifest.json().media).toEqual(body.media);

        for (const status of ["active", "attention", "paused", "completed"]) {
          await connection.execute(sql`UPDATE sim_campaigns SET status=${status}`);
          for (const url of [simUrl, mediaUrl, evidenceUrl]) expect((await app.inject({ url })).statusCode).toBe(200);
        }
        await connection.execute(sql`UPDATE sim_campaigns SET status='active'`);

        const forbidden = async () => {
          expect(await assembleSim(source.slug, undefined, undefined, source.resultId, source.attemptId)).toBeNull();
          expect(await resolvePublicMediaAttempt(source.resultId, source.attemptId)).toBeNull();
          for (const url of [simUrl, mediaUrl, evidenceUrl]) {
            const denied = await app.inject({ url });
            expect(denied.statusCode, `${url}: ${denied.body}`).toBe(404);
          }
        };
        for (const column of ["result_id", "airfoil_id", "bc_id", "simulation_preset_revision_id", "aoa_deg"] as const) {
          const value = column === "aoa_deg" ? sql`${attempt.aoaDeg + 1}` : sql`${randomUUID()}::uuid`;
          await connection.execute(sql`UPDATE result_attempts SET ${sql.identifier(column)}=${value}
            WHERE id=${source.attemptId}::uuid`);
          await forbidden();
          const original = {
            result_id: attempt.resultId, airfoil_id: attempt.airfoilId, bc_id: attempt.bcId,
            simulation_preset_revision_id: attempt.simulationPresetRevisionId, aoa_deg: attempt.aoaDeg,
          }[column];
          await connection.execute(sql`UPDATE result_attempts SET ${sql.identifier(column)}=${original}
            WHERE id=${source.attemptId}::uuid`);
        }
        for (const status of ["cancelled", "archived"]) {
          await connection.execute(sql`UPDATE sim_campaigns SET status=${status}`);
          await forbidden();
        }
        await connection.execute(sql`UPDATE sim_campaigns SET status='active'`);
        await connection.execute(sql`UPDATE progressive_generations SET status='cancelled'`);
        await forbidden();
        await connection.execute(sql`UPDATE progressive_generations SET status='active'`);
        await connection.execute(sql`UPDATE calculation_epochs SET current=false`);
        await forbidden();
        await connection.execute(sql`UPDATE calculation_epochs SET current=true`);
        await connection.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=${randomUUID()}::uuid`);
        await forbidden();
        await connection.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=${plan}::uuid`);
        for (const column of ["archivedAt", "deletedAt"] as const) {
          await connection.update(airfoils).set({ [column]: new Date() }).where(eq(airfoils.id, attempt.airfoilId));
          await forbidden();
          await connection.update(airfoils).set({ [column]: null }).where(eq(airfoils.id, attempt.airfoilId));
        }
        await connection.execute(sql`DELETE FROM progressive_cfd_evidence`);
        await forbidden();
        for (const suffix of ["media", "evidence"]) {
          const unknownAttempt = await app.inject({ url: `/api/results/${source.resultId}/${suffix}?resultAttemptId=${randomUUID()}` });
          expect(unknownAttempt.statusCode).toBe(404);
          const unknownResult = await app.inject({ url: `/api/results/${randomUUID()}/${suffix}?resultAttemptId=${source.attemptId}` });
          expect(unknownResult.statusCode).toBe(404);
        }
        for (const url of [
          `/api/results/not-a-uuid/media`,
          `/api/results/${source.resultId}/media?resultAttemptId=not-a-uuid`,
          `/api/results/${source.resultId}/evidence?resultAttemptId=not-a-uuid`,
          `/api/result-media/not-a-uuid`,
        ]) expect((await app.inject({ url })).statusCode).toBe(400);
        expect(fetch).not.toHaveBeenCalled();
        const [unchanged] = await connection.select().from(results).where(eq(results.id, source.resultId));
        expect(unchanged.currentResultAttemptId).toBeNull();
      } finally {
        await app.close();
        stream.mockRestore();
        execute.mockRestore();
        select.mockRestore();
        vi.unstubAllGlobals();
      }
      throw rollback;
    });
  } catch (error) {
    if (error !== rollback) throw error;
  }
}
