import {
  FRAME_IMAGE_MAX_BYTES,
  FRAME_IMAGE_SOURCE_HEADER,
  frameImageSourceHeader,
  parseFrameImageSourceHeader,
  type FrameImageCustodyReceipt,
  type FrameImageObject,
  type FrameImageSource,
} from "@aerodb/core/frame-image-custody";
import { analysisContentHash, type DB } from "@aerodb/db";
import {
  FrameImageCustodyConflict,
  prepareFrameImageCustody,
  readFrameImageCustody,
  recheckFrameImageCustody,
  recordFrameImageCustody,
  type FrameImageOwner,
} from "@aerodb/db/frame-image-custody";
import type { FastifyInstance, FastifyReply, FastifyRequest } from "fastify";
import { createHash } from "node:crypto";
import { createReadStream, createWriteStream } from "node:fs";
import { mkdtemp, rm, statfs } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { Readable, Transform } from "node:stream";
import { pipeline } from "node:stream/promises";
import { z } from "zod";
import { ResultMediaObjectStore, type StoredResultMediaObject } from "../../sweeper/src/media-object-store";
import { env } from "./env";
import { assertSyncClientActive, syncRequestSignal } from "./sync-admission";

const route = "/api/sync/v1/progressive-executions/:executionId/frame-images/:artifactId";
const paramsSchema = z.object({ executionId: z.string().uuid(), artifactId: z.string().uuid() }).strict();
const emptyQuerySchema = z.object({}).strict();
const sourceSha256Schema = z.string().regex(/^[a-f0-9]{64}$/);
const uploadReceiptSchema = z.object({ sourceSha256: sourceSha256Schema }).strict();
const verifySchema = z.object({ sourceSha256: sourceSha256Schema, generation: z.string().regex(/^[1-9][0-9]{0,19}$/), challengeId: z.string().uuid() }).strict();
const prefix = "worker-frame-images/v1";
const wireObject = (o: StoredResultMediaObject): FrameImageObject => ({ ...o, mimeType: "image/png", verifiedAt: o.verifiedAt.toISOString() });
const storedObject = (o: FrameImageObject): StoredResultMediaObject => ({ ...o, mimeType: "image/png", verifiedAt: new Date(o.verifiedAt) });

function uploadSource(req: FastifyRequest): FrameImageSource | null {
  const params = paramsSchema.safeParse(req.params);
  if (!params.success || !emptyQuerySchema.safeParse(req.query).success) return null;
  try {
    const source = parseFrameImageSourceHeader(req.headers[FRAME_IMAGE_SOURCE_HEADER]);
    return params.data.executionId === source.executionId && params.data.artifactId === source.artifactId ? source : null;
  } catch { return null; }
}

async function stagingSpace(byteSize: number) {
  const space = await statfs(tmpdir());
  if (space.bavail * space.bsize < byteSize + 2 * 1024 ** 3) throw Error("Insufficient private staging space");
}

async function withFrameRequest<T>(req: FastifyRequest, reply: FastifyReply, action: (signal: AbortSignal) => Promise<T>) {
  const client = new AbortController(), abort = () => client.abort();
  req.raw.once("aborted", abort); reply.raw.once("close", abort);
  try {
    const signals = [client.signal, AbortSignal.timeout(10 * 60_000)], ticket = syncRequestSignal();
    if (ticket) signals.push(ticket);
    const signal = AbortSignal.any(signals);
    if (req.raw.aborted || reply.raw.destroyed) client.abort();
    signal.throwIfAborted();
    return await action(signal);
  } finally { req.raw.removeListener("aborted", abort); reply.raw.removeListener("close", abort); }
}

/** Storage-only custody for frame_image evidence. It shares registered-worker
 * auth and campaign authority with original media while keeping a distinct
 * route, GCS prefix and immutable table. */
export async function registerFrameImageCustodyRoutes(
  app: FastifyInstance,
  access: {
    db: DB;
    authenticate: (req: FastifyRequest, reply: FastifyReply) => Promise<FrameImageOwner | null>;
    permit: (direction: "push" | "fetch") => Promise<boolean>;
    store?: ResultMediaObjectStore;
  },
): Promise<void> {
  await app.register(async (routes) => {
    const owners = new WeakMap<FastifyRequest, FrameImageOwner>();
    const guard = (direction: "push" | "fetch") => async (req: FastifyRequest, reply: FastifyReply) => {
      reply.header("cache-control", "private, no-store");
      const owner = await access.authenticate(req, reply);
      if (!owner) return;
      if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "hub" || !(await access.permit(direction)))
        return reply.code(403).send({ error: "Frame image custody is unavailable" });
      owners.set(req, owner);
    };
    const store = () => access.store ?? (!env.evidenceBucket ? (() => { throw Error("Frame image store is unavailable"); })() : new ResultMediaObjectStore(env.evidenceBucket, prefix));
    routes.addContentTypeParser("image/png", (_req, body, done) => done(null, body));
    routes.addContentTypeParser("application/octet-stream", (_req, body, done) => done(null, body));
    const fail = (reply: FastifyReply, error: unknown) => reply.code(error instanceof FrameImageCustodyConflict ? 409 : 503).send({ error: "Frame image custody or exact cloud verification failed" });
    const locked = async <T>(owner: FrameImageOwner, source: FrameImageSource, prepared: Awaited<ReturnType<typeof prepareFrameImageCustody>>, action: (db: DB) => Promise<T>) =>
      access.db.transaction(async (transaction) => {
        const db = transaction as unknown as DB;
        const { sql } = await import("drizzle-orm");
        await db.execute(sql`SET LOCAL lock_timeout='2s'`);
        await db.execute(sql`SET LOCAL statement_timeout='15s'`);
        assertSyncClientActive();
        await recheckFrameImageCustody(db, owner, source, prepared);
        return action(db);
      });
    const existing = async (req: FastifyRequest, owner: FrameImageOwner) => {
      const p = paramsSchema.parse(req.params);
      const receipt = await readFrameImageCustody(access.db, owner, p.executionId, p.artifactId);
      if (!receipt) throw new FrameImageCustodyConflict("No frame image receipt");
      return receipt;
    };
    const readReceipt = (owner: FrameImageOwner, executionId: string, artifactId: string) =>
      readFrameImageCustody(access.db, owner, executionId, artifactId);
    const exactReceipt = async (owner: FrameImageOwner, source: FrameImageSource) => {
      const receipt = await readReceipt(owner, source.executionId, source.artifactId);
      const digest = analysisContentHash(source);
      if (!receipt || receipt.sourceSha256 !== digest || analysisContentHash(receipt.source) !== digest)
        throw new FrameImageCustodyConflict("No acknowledgement for the exact frame image source");
      return receipt;
    };
    const verifyReceipt = async (
      req: FastifyRequest,
      reply: FastifyReply,
      owner: FrameImageOwner,
      receipt: FrameImageCustodyReceipt,
      request: z.infer<typeof verifySchema>,
    ) => {
      if (request.sourceSha256 !== receipt.sourceSha256 || request.generation !== receipt.object.generation)
        throw new FrameImageCustodyConflict("Verification differs from the original acknowledgement");
      const prepared = await prepareFrameImageCustody(access.db, owner, receipt.source);
      const object = await withFrameRequest(req, reply, (signal) => store().verifyObject(storedObject(receipt.object), undefined, signal));
      await locked(owner, receipt.source, prepared, async () => {});
      return { ...receipt, object: wireObject(object), challengeId: request.challengeId };
    };
    routes.get(route + "/receipt", { onRequest: guard("fetch") }, async (req, reply) => {
      const owner = owners.get(req); if (!owner) return;
      if (!paramsSchema.safeParse(req.params).success || !emptyQuerySchema.safeParse(req.query).success)
        return reply.code(400).send({ error: "An exact frame image identity is required" });
      try {
        const receipt = await existing(req, owner);
        const prepared = await prepareFrameImageCustody(access.db, owner, receipt.source);
        await locked(owner, receipt.source, prepared, async () => {});
        return reply.send(receipt);
      } catch (error) { return fail(reply, error); }
    });
    routes.put(route, { bodyLimit: FRAME_IMAGE_MAX_BYTES, onRequest: guard("push") }, async (req, reply) => {
      const owner = owners.get(req); if (!owner) return;
      let source: FrameImageSource;
      try {
        const p = paramsSchema.parse(req.params);
        source = parseFrameImageSourceHeader(req.headers[FRAME_IMAGE_SOURCE_HEADER]);
        if (p.executionId !== source.executionId || p.artifactId !== source.artifactId ||
            !emptyQuerySchema.safeParse(req.query).success || req.headers["content-encoding"] ||
            req.headers["content-length"] !== String(source.byteSize) || !(req.body instanceof Readable)) throw Error();
      } catch { return reply.code(400).send({ error: "An exact bounded frame image upload is required" }); }
      let directory: string | undefined;
      try {
        const prepared = await prepareFrameImageCustody(access.db, owner, source);
        const prior = await readFrameImageCustody(access.db, owner, source.executionId, source.artifactId);
        if (prior && prior.sourceSha256 !== analysisContentHash(source)) throw new FrameImageCustodyConflict("Frame image source changed");
        await stagingSpace(source.byteSize);
        directory = await mkdtemp(join(tmpdir(), "frame-image-custody-"));
        const path = join(directory, "original"), hash = createHash("sha256"); let size = 0;
        const counter = new Transform({ transform(chunk: Buffer, _encoding, done) {
          size += chunk.length; if (size > source.byteSize) return done(new FrameImageCustodyConflict("Frame image exceeds its declared size"));
          hash.update(chunk); done(null, chunk);
        }});
        const signals = [AbortSignal.timeout(10 * 60_000)], requestSignal = syncRequestSignal();
        if (requestSignal) signals.push(requestSignal);
        await pipeline(req.body as Readable, counter, createWriteStream(path, { flags: "wx", mode: 0o600 }), { signal: AbortSignal.any(signals) });
        if (size !== source.byteSize || hash.digest("hex") !== source.sha256) throw new FrameImageCustodyConflict("Frame image differs from its declared bytes");
        const object = await withFrameRequest(req, reply, (signal) => prior
          ? store().verifyObject(storedObject(prior.object), undefined, signal)
          : store().putFile({ localPath: path, mimeType: "image/png", sha256: source.sha256, byteSize: source.byteSize, private: true, signal }));
        const receipt = await locked(owner, source, prepared, (db) => recordFrameImageCustody(db, owner, source, wireObject(object)));
        return reply.send({ ...receipt, object: wireObject(object) });
      } catch (error) { return fail(reply, error); }
      finally { if (directory) await rm(directory, { recursive: true, force: true }); }
    });
    routes.post(route + "/upload/receipt", { bodyLimit: 1024, onRequest: guard("push") }, async (req, reply) => {
      const owner = owners.get(req); if (!owner) return;
      const source = uploadSource(req), request = uploadReceiptSchema.safeParse(req.body);
      if (!source || !request.success || request.data.sourceSha256 !== analysisContentHash(source))
        return reply.code(400).send({ error: "An exact frame image upload acknowledgement is required" });
      try {
        const receipt = await exactReceipt(owner, source);
        const prepared = await prepareFrameImageCustody(access.db, owner, source);
        await locked(owner, source, prepared, async () => {});
        return reply.send(receipt);
      } catch (error) { return fail(reply, error); }
    });
    routes.post(route + "/upload/verify", { bodyLimit: 1024, onRequest: guard("push") }, async (req, reply) => {
      const owner = owners.get(req); if (!owner) return;
      const source = uploadSource(req), request = verifySchema.safeParse(req.body);
      if (!source || !request.success || request.data.sourceSha256 !== analysisContentHash(source))
        return reply.code(400).send({ error: "An exact frame image verification challenge is required" });
      try {
        const receipt = await exactReceipt(owner, source);
        return reply.send(await verifyReceipt(req, reply, owner, receipt, request.data));
      } catch (error) { return fail(reply, error); }
    });
    routes.post(route + "/verify", { bodyLimit: 1024, onRequest: guard("fetch") }, async (req, reply) => {
      const owner = owners.get(req); if (!owner) return;
      const request = verifySchema.safeParse(req.body);
      if (!request.success || !paramsSchema.safeParse(req.params).success || !emptyQuerySchema.safeParse(req.query).success)
        return reply.code(400).send({ error: "An exact frame image verification challenge is required" });
      try {
        const receipt = await existing(req, owner);
        return reply.send(await verifyReceipt(req, reply, owner, receipt, request.data));
      } catch (error) { return fail(reply, error); }
    });
    routes.get(route, { onRequest: guard("fetch") }, async (req, reply) => {
      const owner = owners.get(req); if (!owner) return;
      if (!paramsSchema.safeParse(req.params).success || !emptyQuerySchema.safeParse(req.query).success)
        return reply.code(400).send({ error: "An exact frame image identity is required" });
      let directory: string | undefined;
      try {
        const receipt = await existing(req, owner), prepared = await prepareFrameImageCustody(access.db, owner, receipt.source);
        await stagingSpace(receipt.source.byteSize);
        directory = await mkdtemp(join(tmpdir(), "frame-image-restore-"));
        const path = join(directory, "original");
        const object = await withFrameRequest(req, reply, (signal) => store().verifyObject(storedObject(receipt.object), path, signal));
        await locked(owner, receipt.source, prepared, async () => {});
        const ownedDirectory = directory, body = createReadStream(path), disconnected = () => body.destroy();
        reply.raw.once("close", disconnected);
        body.once("close", () => { reply.raw.removeListener("close", disconnected); void rm(ownedDirectory, { recursive: true, force: true }); });
        directory = undefined;
        return reply.header("content-type", "image/png").header("content-length", String(object.byteSize)).header("content-disposition", `attachment; filename="${basename(receipt.source.path)}"`).header("x-content-sha256", object.sha256).header("x-gcs-generation", object.generation).send(body);
      } catch (error) { if (directory) await rm(directory, { recursive: true, force: true }); return fail(reply, error); }
    });
  });
}
