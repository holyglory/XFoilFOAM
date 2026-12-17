import type { FastifyInstance } from "fastify";
import { z } from "zod";
import { requireAdmin } from "./admin-auth";
import { db } from "./db";
import {
  readRetainedAttemptContourBytes,
  RetainedAttemptContourReadError,
} from "./retained-attempt-contour-reader";

const paramsSchema = z.object({
  id: z.string().uuid(),
  resultAttemptId: z.string().uuid(),
  attachmentId: z.string().uuid(),
}).strict();

export async function registerRetainedAttemptContourRoutes(app: FastifyInstance): Promise<void> {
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
