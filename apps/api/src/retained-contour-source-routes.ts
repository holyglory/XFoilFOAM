import {
  ALL_IMAGE_FIELDS,
  ProgressiveRemoteEvidenceConflict,
  registerRetainedContourSource,
  RetainedAttemptContourConflict,
  type DB,
  type RetainedAttemptContourImportInput,
} from "@aerodb/db";
import { sql } from "drizzle-orm";
import type { FastifyInstance, FastifyReply, FastifyRequest } from "fastify";
import { z } from "zod";
import { apiAttemptEvidenceReader } from "./attempt-evidence-reader";
import { assertSyncClientActive } from "./sync-admission";

const MAX_SOURCE_BYTES = 131_072;
const uuid = z.string().uuid();
const sha256 = z.string().regex(/^[a-f0-9]{64}$/);
const positiveInteger = z.number().int().positive().safe();
const originalPath = z.string().min(1).max(2048);
const timestamp = z.string().max(40).datetime({ offset: true });
const generation = z.string().regex(/^[1-9][0-9]{0,19}$/)
  .refine(value => BigInt(value) <= 18_446_744_073_709_551_615n);
const delivery = z.object({
  solverId: uuid,
  promiseId: uuid,
  engineJobId: uuid,
  aoaDeg: z.number().finite().min(-180).max(180),
  engineCaseSlug: z.string().min(1).max(200).regex(/^[A-Za-z0-9_.-]+$/),
  progressiveEvidence: z.object({
    sequence: positiveInteger,
    reportContentSignature: sha256,
    pointContentSignature: sha256,
  }).strict(),
  remoteResultId: uuid,
  remoteResultAttemptId: uuid,
}).strict();

// Metadata stays JSON and is retained exactly. Transport bytes and credentials
// have no place in this source document, including inside image metadata.
function metadataOnly(value: unknown, depth = 0): boolean {
  if (depth > 12) return false;
  if (value === null || typeof value === "boolean" || typeof value === "number")
    return typeof value !== "number" || Number.isFinite(value);
  if (typeof value === "string") return value.length <= 4096;
  if (Array.isArray(value)) return value.length <= 256 && value.every(item => metadataOnly(item, depth + 1));
  if (typeof value !== "object") return false;
  const entries = Object.entries(value);
  return entries.length <= 256 && entries.every(([key, item]) => key.length <= 200 &&
    !/(?:secret|password|credential|authorization|hmac)|(?:auth|access|refresh)[_-]?token|^(?:token|bytes|rawBytes|imageBytes|base64|dataBase64)$/i.test(key) &&
    metadataOnly(item, depth + 1));
}

const inputSchema: z.ZodType<RetainedAttemptContourImportInput> = z.object({
  scope: z.object({
    campaignId: uuid,
    resultId: uuid,
    resultAttemptId: uuid,
    sourceInstanceId: z.string().regex(/^[A-Za-z0-9._:-]{1,200}$/),
    executionToken: uuid,
    delivery,
    receipt: z.object({
      version: z.literal(1),
      kind: z.literal("retained-progressive-attempt"),
      executionId: uuid,
      sequence: positiveInteger,
      pointContentSignature: sha256,
      resultId: uuid,
      resultAttemptId: uuid,
      remoteResultId: uuid,
      remoteResultAttemptId: uuid,
      storageOnly: z.literal(true),
      receivedAt: timestamp,
    }).strict(),
    custody: z.object({
      schemaVersion: z.literal(1),
      kind: z.literal("hub-progressive-evidence-custody"),
      source: delivery,
      brokeredUploadId: uuid,
      remote: z.object({
        bucket: z.string().min(1).max(222),
        objectKey: originalPath,
        generation,
        crc32c: z.string().regex(/^[A-Za-z0-9+/]{6}==$/),
        storedSha256: sha256,
        storedByteSize: positiveInteger,
        tarSha256: sha256,
        tarByteSize: positiveInteger,
        manifestSha256: sha256,
        manifestByteSize: positiveInteger,
        zstdLevel: z.number().int().min(1).max(22),
        bundledFileCount: positiveInteger,
      }).strict(),
      canonical: z.object({ resultId: uuid, resultAttemptId: uuid, artifactId: uuid, archiveId: uuid }).strict(),
      boundAt: timestamp,
    }).strict(),
    sourceManifest: z.object({ artifactId: uuid, originalPath, sha256, byteSize: positiveInteger }).strict(),
  }).strict(),
  images: z.array(z.object({
    remoteMediaId: uuid,
    field: z.enum(ALL_IMAGE_FIELDS),
    role: z.literal("instantaneous"),
    originalPath,
    mimeType: z.literal("image/png"),
    sha256,
    byteSize: positiveInteger,
    width: z.literal(990),
    height: z.literal(660),
    metadata: z.custom<Record<string, unknown>>(value => value !== null && typeof value === "object" &&
      !Array.isArray(value) && metadataOnly(value)),
  }).strict()).length(ALL_IMAGE_FIELDS.length),
  provenance: z.object({
    operationId: uuid,
    actor: z.string().min(1).max(200).refine(value => value.trim() === value),
    reason: z.string().min(1).max(2000).refine(value => value.trim() === value),
  }).strict(),
}).strict();
const requestSchema = z.object({ version: z.literal(1), input: inputSchema }).strict();
const paramsSchema = z.object({ executionId: uuid }).strict();
const responseSchema = z.object({ version: z.literal(1), sourceSha256: sha256 }).strict();

export function registerRetainedContourSourceRoutes(app: FastifyInstance, access: {
  db: DB;
  authenticate: (req: FastifyRequest, reply: FastifyReply) => Promise<{
    id: string;
    instanceId: string;
    authTokenHash: string | null;
  } | null>;
  permit: (direction: "push" | "fetch") => Promise<boolean>;
}): void {
  app.post(
    "/api/sync/v1/progressive-executions/:executionId/retained-contour-source",
    { bodyLimit: MAX_SOURCE_BYTES },
    async (req, reply) => {
      reply.header("cache-control", "private, no-store");
      const solver = await access.authenticate(req, reply);
      if (!solver) return;
      if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "hub" || !await access.permit("push"))
        return reply.code(403).send({ error: "Retained contour source registration is unavailable" });
      const params = paramsSchema.safeParse(req.params);
      const body = requestSchema.safeParse(req.body);
      if (!params.success || !body.success || !z.object({}).strict().safeParse(req.query).success ||
          params.data.executionId !== body.data.input.scope.delivery.engineJobId)
        return reply.code(400).send({ error: "An exact retained contour source document is required" });
      const input = body.data.input;
      if (input.scope.delivery.solverId !== solver.id || input.scope.sourceInstanceId !== solver.instanceId)
        return reply.code(403).send({ error: "Retained contour source differs from the authenticated worker" });
      try {
        // security-assumptions.md: the registered worker owns remote identity.
        // Keep its exact current credential/instance locked through registration;
        // the DB contract independently locks and rechecks the signed original
        // point, storage-only receipt, bound archive and complete image inventory.
        const source = await access.db.transaction(async transaction => {
          const db = transaction as unknown as DB;
          await db.execute(sql`SET LOCAL lock_timeout='2s'`);
          await db.execute(sql`SET LOCAL statement_timeout='15s'`);
          const [owner] = await db.execute(sql`SELECT id FROM registered_remote_solvers
            WHERE id=${solver.id}::uuid AND instance_id=${solver.instanceId}
              AND auth_token_hash=${solver.authTokenHash} AND revoked_at IS NULL FOR SHARE`);
          if (!owner) throw new RetainedAttemptContourConflict("Registered contour source owner changed");
          assertSyncClientActive();
          return responseSchema.parse(await registerRetainedContourSource(db, input, solver.id, solver.instanceId,
            { attemptReader: apiAttemptEvidenceReader }));
        });
        return reply.send(source);
      } catch (error) {
        if (error instanceof RetainedAttemptContourConflict || error instanceof ProgressiveRemoteEvidenceConflict)
          return reply.code(409).send({ error: "The exact retained contour source is unavailable or conflicts" });
        return reply.code(503).send({ error: "Retained contour source registration is temporarily unavailable" });
      }
    },
  );
}
