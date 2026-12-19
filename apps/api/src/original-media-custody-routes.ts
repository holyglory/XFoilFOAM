import {
  ORIGINAL_MEDIA_MAX_BYTES,
  ORIGINAL_MEDIA_SOURCE_HEADER,
  originalMediaSourceHeader,
  parseOriginalMediaSourceHeader,
  type OriginalMediaCustodyReceipt,
  type OriginalMediaObject,
  type OriginalMediaSource,
} from "@aerodb/core/original-media-custody";
import { analysisContentHash, type DB } from "@aerodb/db";
import {
  assertOriginalMediaOwner,
  OriginalMediaCustodyConflict,
  prepareOriginalMediaCustody,
  readOriginalMediaCustody,
  recheckOriginalMediaCustody,
  recordOriginalMediaCustody,
  type OriginalMediaOwner,
} from "@aerodb/db/original-media-custody";
import type { FastifyInstance, FastifyReply, FastifyRequest } from "fastify";
import { createHash } from "node:crypto";
import { createReadStream, createWriteStream } from "node:fs";
import { mkdtemp, rm, statfs } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { Readable, Transform } from "node:stream";
import { pipeline } from "node:stream/promises";
import { z } from "zod";
import {
  ResultMediaObjectStore,
  type StoredResultMediaObject,
} from "../../sweeper/src/media-object-store";
import { env } from "./env";
import { assertSyncClientActive, syncRequestSignal } from "./sync-admission";

const route =
  "/api/sync/v1/progressive-executions/:executionId/original-media/:mediaId";
const paramsSchema = z
  .object({ executionId: z.string().uuid(), mediaId: z.string().uuid() })
  .strict();
const emptyQuerySchema = z.object({}).strict();
const sourceSha256Schema = z.string().regex(/^[a-f0-9]{64}$/);
const uploadReceiptSchema = z
  .object({ sourceSha256: sourceSha256Schema })
  .strict();
const verifySchema = z
  .object({
    sourceSha256: sourceSha256Schema,
    generation: z.string().regex(/^[1-9][0-9]{0,19}$/),
    challengeId: z.string().uuid(),
  })
  .strict();
const prefix = "worker-original-media/v1";
const putSqlStates = new Set([
  "57014",
  "55P03",
  "40P01",
  "40001",
  "53300",
  "08001",
  "08003",
  "08006",
]);
const putHttpStatuses = new Set([
  404, 408, 409, 412, 413, 429, 500, 502, 503, 504,
]);
function putFailureCode(error: unknown) {
  const safe: { sqlState?: string; httpStatus?: number } = {};
  // Database adapters may wrap the driver's error. Inspect codes only, to a
  // fixed depth; never hand an Error (or its cause) to the logger.
  for (
    let depth = 0;
    depth < 3 && error && typeof error === "object";
    depth++
  ) {
    const e = error as {
      code?: unknown;
      status?: unknown;
      statusCode?: unknown;
      cause?: unknown;
    };
    const status = e.statusCode ?? e.status ?? e.code;
    if (typeof e.code === "string" && putSqlStates.has(e.code))
      safe.sqlState ??= e.code;
    if (typeof status === "number" && putHttpStatuses.has(status))
      safe.httpStatus ??= status;
    error = e.cause;
  }
  return safe;
}
const wireObject = (o: StoredResultMediaObject): OriginalMediaObject => ({
  ...o,
  verifiedAt: o.verifiedAt.toISOString(),
});
const storedObject = (o: OriginalMediaObject): StoredResultMediaObject => ({
  ...o,
  verifiedAt: new Date(o.verifiedAt),
});
function uploadSource(req: FastifyRequest): OriginalMediaSource | null {
  const params = paramsSchema.safeParse(req.params);
  if (!params.success || !emptyQuerySchema.safeParse(req.query).success)
    return null;
  try {
    const source = parseOriginalMediaSourceHeader(
      req.headers[ORIGINAL_MEDIA_SOURCE_HEADER],
    );
    return params.data.executionId === source.executionId &&
      params.data.mediaId === source.mediaId
      ? source
      : null;
  } catch {
    return null;
  }
}

async function stagingSpace(byteSize: number) {
  const space = await statfs(tmpdir());
  if (space.bavail * space.bsize < byteSize + 2 * 1024 ** 3)
    throw Error("Insufficient private staging space");
}

async function withMediaRequest<T>(
  req: FastifyRequest,
  reply: FastifyReply,
  action: (signal: AbortSignal) => Promise<T>,
) {
  const client = new AbortController();
  const abort = () => client.abort();
  req.raw.once("aborted", abort);
  reply.raw.once("close", abort);
  try {
    const signals = [client.signal, AbortSignal.timeout(10 * 60_000)];
    const ticket = syncRequestSignal();
    if (ticket) signals.push(ticket);
    const signal = AbortSignal.any(signals);
    if (req.raw.aborted || reply.raw.destroyed) client.abort();
    signal.throwIfAborted();
    return await action(signal);
  } finally {
    req.raw.removeListener("aborted", abort);
    reply.raw.removeListener("close", abort);
  }
}

/** Storage-only API. Uses the existing registered worker and evidence permission;
 * no new principal, credentials on HZ, canonical media write, or cleanup action. */
export async function registerOriginalMediaCustodyRoutes(
  app: FastifyInstance,
  access: {
    db: DB;
    authenticate: (
      req: FastifyRequest,
      reply: FastifyReply,
    ) => Promise<OriginalMediaOwner | null>;
    permit: (direction: "push" | "fetch") => Promise<boolean>;
    store?: ResultMediaObjectStore;
  },
): Promise<void> {
  await app.register(async (routes) => {
    const owners = new WeakMap<FastifyRequest, OriginalMediaOwner>();
    const guard =
      (direction: "push" | "fetch") =>
      async (req: FastifyRequest, reply: FastifyReply) => {
        reply.header("cache-control", "private, no-store");
        const owner = await access.authenticate(req, reply);
        if (!owner) return;
        if (
          process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "hub" ||
          !(await access.permit(direction))
        )
          return reply
            .code(403)
            .send({ error: "Original media custody is unavailable" });
        owners.set(req, owner);
      };
    const store = () => {
      if (access.store) return access.store;
      if (!env.evidenceBucket)
        throw new Error("Original media store is unavailable");
      return new ResultMediaObjectStore(env.evidenceBucket, prefix);
    };
    routes.addContentTypeParser(
      "application/octet-stream",
      (_req, body, done) => done(null, body),
    );
    const fail = (reply: FastifyReply, error: unknown) =>
      reply
        .code(error instanceof OriginalMediaCustodyConflict ? 409 : 503)
        .send({
          error: "Original media custody or exact cloud verification failed",
        });
    const locked = async <T>(
      owner: OriginalMediaOwner,
      source: OriginalMediaSource,
      prepared: Awaited<ReturnType<typeof prepareOriginalMediaCustody>>,
      action: (db: DB) => Promise<T>,
    ) =>
      access.db.transaction(async (transaction) => {
        const db = transaction as unknown as DB;
        const { sql } = await import("drizzle-orm");
        await db.execute(sql`SET LOCAL lock_timeout='2s'`);
        await db.execute(sql`SET LOCAL statement_timeout='15s'`);
        assertSyncClientActive();
        await recheckOriginalMediaCustody(db, owner, source, prepared);
        return action(db);
      });
    const readReceipt = async (
      owner: OriginalMediaOwner,
      executionId: string,
      mediaId: string,
    ) => readOriginalMediaCustody(access.db, owner, executionId, mediaId);
    const existing = async (req: FastifyRequest, owner: OriginalMediaOwner) => {
      const p = paramsSchema.parse(req.params);
      const receipt = await readReceipt(owner, p.executionId, p.mediaId);
      if (!receipt)
        throw new OriginalMediaCustodyConflict("No original media receipt");
      return receipt;
    };
    const exactReceipt = async (
      owner: OriginalMediaOwner,
      source: OriginalMediaSource,
    ) => {
      const receipt = await readReceipt(
        owner,
        source.executionId,
        source.mediaId,
      );
      const digest = analysisContentHash(source);
      if (
        !receipt ||
        receipt.sourceSha256 !== digest ||
        analysisContentHash(receipt.source) !== digest
      )
        throw new OriginalMediaCustodyConflict(
          "No acknowledgement for the exact original media source",
        );
      return receipt;
    };
    const verifyReceipt = async (
      req: FastifyRequest,
      reply: FastifyReply,
      owner: OriginalMediaOwner,
      receipt: OriginalMediaCustodyReceipt,
      request: z.infer<typeof verifySchema>,
    ) => {
      if (
        request.sourceSha256 !== receipt.sourceSha256 ||
        request.generation !== receipt.object.generation
      )
        throw new OriginalMediaCustodyConflict(
          "Verification differs from the original acknowledgement",
        );
      const prepared = await prepareOriginalMediaCustody(
        access.db,
        owner,
        receipt.source,
      );
      const object = await withMediaRequest(req, reply, (signal) =>
        store().verifyObject(storedObject(receipt.object), undefined, signal),
      );
      await locked(owner, receipt.source, prepared, async () => {});
      return {
        ...receipt,
        object: wireObject(object),
        challengeId: request.challengeId,
      };
    };
    // Read an existing acknowledgement without creating an object or calling it
    // fresh proof. Retirement must subsequently challenge its exact generation.
    routes.get(
      route + "/receipt",
      { onRequest: guard("fetch") },
      async (req, reply) => {
        const owner = owners.get(req);
        if (!owner) return;
        if (
          !paramsSchema.safeParse(req.params).success ||
          !emptyQuerySchema.safeParse(req.query).success
        )
          return reply
            .code(400)
            .send({ error: "An exact original media identity is required" });
        try {
          const receipt = await existing(req, owner);
          const prepared = await prepareOriginalMediaCustody(
            access.db,
            owner,
            receipt.source,
          );
          await locked(owner, receipt.source, prepared, async () => {});
          return reply.send(receipt);
        } catch (error) {
          return fail(reply, error);
        }
      },
    );
    routes.put(
      route,
      { bodyLimit: ORIGINAL_MEDIA_MAX_BYTES, onRequest: guard("push") },
      async (req, reply) => {
        const owner = owners.get(req);
        if (!owner) return;
        let source: OriginalMediaSource;
        try {
          const p = paramsSchema.parse(req.params);
          source = parseOriginalMediaSourceHeader(
            req.headers[ORIGINAL_MEDIA_SOURCE_HEADER],
          );
          if (
            p.executionId !== source.executionId ||
            p.mediaId !== source.mediaId ||
            !emptyQuerySchema.safeParse(req.query).success ||
            req.headers["content-encoding"] ||
            req.headers["content-length"] !== String(source.byteSize) ||
            !(req.body instanceof Readable)
          )
            throw Error();
        } catch {
          return reply.code(400).send({
            error: "An exact bounded original media upload is required",
          });
        }
        let directory: string | undefined;
        let stage: "prepare" | "lookup" | "body" | "store" | "locked" =
          "prepare";
        try {
          const prepared = await prepareOriginalMediaCustody(
            access.db,
            owner,
            source,
          );
          stage = "lookup";
          const prior = await readOriginalMediaCustody(
            access.db,
            owner,
            source.executionId,
            source.mediaId,
          );
          if (prior && prior.sourceSha256 !== analysisContentHash(source))
            throw new OriginalMediaCustodyConflict(
              "Original media source changed",
            );
          stage = "body";
          await stagingSpace(source.byteSize);
          directory = await mkdtemp(join(tmpdir(), "original-media-custody-"));
          const path = join(directory, "original");
          const hash = createHash("sha256");
          let size = 0;
          const counter = new Transform({
            transform(chunk: Buffer, _encoding, done) {
              size += chunk.length;
              if (size > source.byteSize)
                return done(
                  new OriginalMediaCustodyConflict(
                    "Original media exceeds its declared size",
                  ),
                );
              hash.update(chunk);
              done(null, chunk);
            },
          });
          const signals = [AbortSignal.timeout(10 * 60_000)];
          const requestSignal = syncRequestSignal();
          if (requestSignal) signals.push(requestSignal);
          await pipeline(
            req.body as Readable,
            counter,
            createWriteStream(path, { flags: "wx", mode: 0o600 }),
            { signal: AbortSignal.any(signals) },
          );
          if (size !== source.byteSize || hash.digest("hex") !== source.sha256)
            throw new OriginalMediaCustodyConflict(
              "Original media differs from its declared bytes",
            );
          stage = "store";
          const storage = store();
          const object = await withMediaRequest(req, reply, (signal) =>
            prior
              ? storage.verifyObject(
                  storedObject(prior.object),
                  undefined,
                  signal,
                )
              : storage.putFile({
                  localPath: path,
                  ...source,
                  private: true,
                  signal,
                }),
          );
          stage = "locked";
          const receipt = await locked(owner, source, prepared, (db) =>
            recordOriginalMediaCustody(db, owner, source, wireObject(object)),
          );
          return reply.send({ ...receipt, object: wireObject(object) });
        } catch (error) {
          // Use the app logger to avoid a request child logger's identity fields.
          // Never serialize the error, message, request, source or cloud object.
          app.log.warn({
            event: "original_media_put_failed",
            stage,
            ...putFailureCode(error),
          });
          return fail(reply, error);
        } finally {
          if (directory) await rm(directory, { recursive: true, force: true });
        }
      },
    );
    routes.post(
      route + "/upload/receipt",
      { bodyLimit: 1024, onRequest: guard("push") },
      async (req, reply) => {
        const owner = owners.get(req);
        if (!owner) return;
        const source = uploadSource(req);
        const request = uploadReceiptSchema.safeParse(req.body);
        if (
          !source ||
          !request.success ||
          request.data.sourceSha256 !== analysisContentHash(source)
        )
          return reply.code(400).send({
            error: "An exact original media upload acknowledgement is required",
          });
        try {
          const receipt = await exactReceipt(owner, source);
          const prepared = await prepareOriginalMediaCustody(
            access.db,
            owner,
            source,
          );
          await locked(owner, source, prepared, async () => {});
          return reply.send(receipt);
        } catch (error) {
          return fail(reply, error);
        }
      },
    );
    routes.post(
      route + "/upload/verify",
      { bodyLimit: 1024, onRequest: guard("push") },
      async (req, reply) => {
        const owner = owners.get(req);
        if (!owner) return;
        const source = uploadSource(req);
        const request = verifySchema.safeParse(req.body);
        if (
          !source ||
          !request.success ||
          request.data.sourceSha256 !== analysisContentHash(source)
        )
          return reply.code(400).send({
            error: "An exact original media verification challenge is required",
          });
        try {
          const receipt = await exactReceipt(owner, source);
          return reply.send(
            await verifyReceipt(req, reply, owner, receipt, request.data),
          );
        } catch (error) {
          return fail(reply, error);
        }
      },
    );
    routes.post(
      route + "/verify",
      { bodyLimit: 1024, onRequest: guard("fetch") },
      async (req, reply) => {
        const owner = owners.get(req);
        if (!owner) return;
        const request = verifySchema.safeParse(req.body);
        if (
          !request.success ||
          !paramsSchema.safeParse(req.params).success ||
          !emptyQuerySchema.safeParse(req.query).success
        )
          return reply.code(400).send({
            error: "An exact original media verification challenge is required",
          });
        try {
          const receipt = await existing(req, owner);
          return reply.send(
            await verifyReceipt(req, reply, owner, receipt, request.data),
          );
        } catch (error) {
          return fail(reply, error);
        }
      },
    );
    // The hub binding supplies the full source identity. No job/file/DB row on
    // the worker is needed for restore after it has left the worker.
    routes.get(route, { onRequest: guard("fetch") }, async (req, reply) => {
      const owner = owners.get(req);
      if (!owner) return;
      if (
        !paramsSchema.safeParse(req.params).success ||
        !emptyQuerySchema.safeParse(req.query).success
      )
        return reply
          .code(400)
          .send({ error: "An exact original media identity is required" });
      let directory: string | undefined;
      try {
        const receipt = await existing(req, owner);
        const prepared = await prepareOriginalMediaCustody(
          access.db,
          owner,
          receipt.source,
        );
        await stagingSpace(receipt.source.byteSize);
        directory = await mkdtemp(join(tmpdir(), "original-media-restore-"));
        const path = join(directory, "original");
        const object = await withMediaRequest(req, reply, (signal) =>
          store().verifyObject(storedObject(receipt.object), path, signal),
        );
        await locked(owner, receipt.source, prepared, async () => {});
        const ownedDirectory = directory;
        const body = createReadStream(path);
        const disconnected = () => body.destroy();
        reply.raw.once("close", disconnected);
        body.once("close", () => {
          reply.raw.removeListener("close", disconnected);
          void rm(ownedDirectory, { recursive: true, force: true }).catch(() =>
            req.log.error("Original media restore scratch cleanup failed"),
          );
        });
        directory = undefined;
        return reply
          .header("content-type", object.mimeType)
          .header("content-length", String(object.byteSize))
          .header(
            "content-disposition",
            `attachment; filename="${basename(receipt.source.path)}"`,
          )
          .header(
            ORIGINAL_MEDIA_SOURCE_HEADER,
            originalMediaSourceHeader(receipt.source),
          )
          .header("x-content-sha256", object.sha256)
          .header("x-gcs-generation", object.generation)
          .header(
            "x-original-media-verified-at",
            object.verifiedAt.toISOString(),
          )
          .send(body);
      } catch (error) {
        return fail(reply, error);
      } finally {
        if (directory) await rm(directory, { recursive: true, force: true });
      }
    });
  });
}
