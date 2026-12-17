import type { FastifyInstance } from "fastify";
import { createReadStream } from "node:fs";
import { z } from "zod";
import { requireAdmin } from "./admin-auth";
import { db } from "./db";
import {
  readRetainedAttemptContourBytes,
  RetainedAttemptContourReadError,
} from "./retained-attempt-contour-reader";
import { readRetainedAttemptArtifact } from "./retained-attempt-artifact";

const paramsSchema = z.object({
  id: z.string().uuid(),
  resultAttemptId: z.string().uuid(),
  attachmentId: z.string().uuid(),
}).strict();

export async function registerRetainedAttemptContourRoutes(app: FastifyInstance): Promise<void> {
  app.get(
    "/api/admin/point-history/:id/retained-artifacts/:artifactId",
    {
      onRequest: async (_req, reply) => {
        reply.header("cache-control", "private, no-store")
          .header("cross-origin-resource-policy", "same-origin");
      },
      preHandler: requireAdmin,
    },
    async (req, reply) => {
      const origin = String(req.headers.origin ?? "").replace(/\/+$/g, "");
      const configuredOrigin = String(process.env.ADMIN_PUBLIC_ORIGIN ?? process.env.PUBLIC_ORIGIN ?? "").replace(/\/+$/g, "");
      const fetchSite = String(req.headers["sec-fetch-site"] ?? "").toLowerCase();
      if ((origin && (!configuredOrigin || origin !== configuredOrigin)) ||
          (fetchSite && fetchSite !== "same-origin" && fetchSite !== "none"))
        return reply.code(403).send({ error: "Retained artifacts require an exact-origin admin request" });
      const params = z.object({ id: z.string().uuid(), artifactId: z.string().uuid() }).strict().safeParse(req.params);
      if (!params.success || !z.object({}).strict().safeParse(req.query).success)
        return reply.code(400).send({ error: "An exact retained result and artifact are required" });
      const disconnected = new AbortController();
      const closed = () => disconnected.abort();
      reply.raw.once("close", closed);
      let file: Awaited<ReturnType<typeof readRetainedAttemptArtifact>> = null;
      try {
        file = await readRetainedAttemptArtifact(db, params.data.id, params.data.artifactId,
          AbortSignal.any([disconnected.signal, AbortSignal.timeout(30 * 60_000)]));
        if (!file) return reply.code(404).send({ error: "No artifact is retained for this exact result and owner" });
        if (reply.raw.destroyed) {
          await file.remove();
          return;
        }
        const body = createReadStream(file.path), remove = file.remove;
        const stop = () => body.destroy();
        reply.raw.once("close", stop);
        body.once("close", () => {
          reply.raw.off("close", stop);
          void remove().catch(() => undefined);
        });
        return reply.header("x-content-type-options", "nosniff")
          .header("content-disposition", `attachment; filename="${file.filename}"`)
          .header("content-length", String(file.byteSize))
          .header("x-content-sha256", file.sha256)
          .type(file.mimeType).send(body);
      } catch (error) {
        await file?.remove();
        if (error instanceof RetainedAttemptContourReadError)
          return reply.code(error.statusCode).send({ error: error.message });
        return reply.code(503).send({ error: "The exact retained artifact is unavailable" });
      } finally {
        reply.raw.off("close", closed);
      }
    },
  );
  app.get(
    "/api/admin/point-history/:id/attempts/:resultAttemptId/contours/:attachmentId",
    { preHandler: requireAdmin },
    async (req, reply) => {
      reply.header("cache-control", "private, no-store");
      const params = paramsSchema.safeParse(req.params);
      if (!params.success || !z.object({}).strict().safeParse(req.query).success)
        return reply.code(400).send({ error: "An exact retained result, attempt and attachment are required" });
      try {
        const image = await readRetainedAttemptContourBytes(db, {
          resultId: params.data.id,
          resultAttemptId: params.data.resultAttemptId,
          attachmentId: params.data.attachmentId,
        });
        if (!image) return reply.code(404).send({ error: "No contour is retained for this exact attempt and attachment" });
        return reply
          .header("x-content-type-options", "nosniff")
          .header("content-disposition", `inline; filename="${image.field}.png"`)
          .header("content-length", String(image.bytes.length))
          .header("x-content-sha256", image.sha256)
          .type("image/png")
          .send(image.bytes);
      } catch (error) {
        if (error instanceof RetainedAttemptContourReadError)
          return reply.code(error.statusCode).send({ error: error.message });
        return reply.code(503).send({ error: "The exact retained contour is unavailable" });
      }
    },
  );
}
