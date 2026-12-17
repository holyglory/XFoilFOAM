import type { DB } from "@aerodb/db/client";
import { settleRejectedMediaCallback } from "@aerodb/db/rejected-media-callback";
import { resultMedia } from "@aerodb/db/schema";
import { ENGINE_EVIDENCE_VERIFY_TIMEOUT_MS } from "@aerodb/engine-client";
import { and, eq } from "drizzle-orm";
import { createHash } from "node:crypto";
import { Readable } from "node:stream";

import type { MediaStore } from "../../api/src/media-store";
import { loadResultMediaObjectBinding } from "./media-object-store";

type CallbackOptions = Parameters<typeof settleRejectedMediaCallback>[1];
type ByteItem = Parameters<CallbackOptions["verifyBytes"]>[0][number];

export type RejectedMediaSettlementOptions = Omit<CallbackOptions, "verifyBytes">;

export interface RejectedMediaSettlementContext {
  db: DB;
  /** Supply the running server's storage reader. No new client, credentials,
   * renderer, or repair worker is started by this operation. */
  mediaStore: Pick<MediaStore, "stream" | "streamStoredMedia">;
}

const SHA256 = /^[0-9a-f]{64}$/;
const GENERATION = /^[1-9][0-9]{0,19}$/;
const CRC32C = /^[A-Za-z0-9+/]{6}==$/;

function refused(message: string): never {
  throw new Error(`Rejected media settlement refused: ${message}`);
}

function requireManagedKey(key: string): void {
  if (
    typeof key !== "string" ||
    !/^(?:jobs|sync-imports)\//.test(key) ||
    /[\\\u0000-\u0020\u007f%?#]/.test(key) ||
    key.split("/").some((part) => !part || part === "." || part === "..")
  ) {
    refused("the stored path is not a canonical managed storage key");
  }
}

function requireByteItem(item: ByteItem): void {
  if (
    typeof item.id !== "string" ||
    !item.id ||
    !SHA256.test(item.sha256) ||
    !Number.isSafeInteger(item.byteSize) ||
    item.byteSize <= 0 ||
    typeof item.mimeType !== "string" ||
    !/^[a-z0-9!#$&^_.+-]+\/[a-z0-9!#$&^_.+-]+$/.test(item.mimeType)
  ) {
    refused("a requested artifact has incomplete byte identity");
  }
  requireManagedKey(item.storageKey);
}

/** Resolve only existing custody records. In particular, a failed pinned
 * object read must never fall back to another generation or a local copy. */
async function openStoredBytes(
  context: RejectedMediaSettlementContext,
  target: RejectedMediaSettlementOptions,
  item: ByteItem,
): ReturnType<MediaStore["stream"]> {
  // The callback supplies actual media rows. Recheck their exact owner and
  // canonical path before resolving a physical storage binding.
  const [media] = await context.db
    .select()
    .from(resultMedia)
    .where(and(
      eq(resultMedia.id, item.id),
      eq(resultMedia.resultId, target.resultId),
      eq(resultMedia.resultAttemptId, target.resultAttemptId),
      eq(resultMedia.storageKey, item.storageKey),
    ))
    .limit(1);
  if (!media || media.sha256?.toLowerCase() !== item.sha256 || media.byteSize !== item.byteSize || media.mimeType !== item.mimeType) {
    refused("the stored media byte identity changed");
  }
  const binding = await loadResultMediaObjectBinding(context.db, media.id);
  if (binding) {
    const { blob } = binding;
    if (
      binding.localStorageKey !== item.storageKey ||
      blob.sha256.toLowerCase() !== item.sha256 ||
      blob.byteSize !== item.byteSize ||
      blob.mimeType !== item.mimeType ||
      !GENERATION.test(blob.generation) ||
      !CRC32C.test(blob.crc32c) ||
      !blob.bucket ||
      !blob.objectKey
    ) {
      refused("the media object's immutable storage identity changed");
    }
    return context.mediaStore.streamStoredMedia(blob);
  }

  // Unbound preserved media can be read on the shared volume or through the
  // configured engine's file gateway. Authenticate the full response below.
  return context.mediaStore.stream(item.storageKey);
}

async function verifyStoredBytes(
  context: RejectedMediaSettlementContext,
  target: RejectedMediaSettlementOptions,
  item: ByteItem,
): Promise<{ id: string; sha256: string; byteSize: number }> {
  requireByteItem(item);
  let stream: Readable | undefined;
  let expired = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => {
      expired = true;
      stream?.destroy();
      reject(new Error("Stored artifact read timed out"));
    }, ENGINE_EVIDENCE_VERIFY_TIMEOUT_MS);
  });
  const verification = (async () => {
    const source = await openStoredBytes(context, target, item);
    stream = source.stream instanceof Readable
      ? source.stream
      : Readable.from(source.stream, { objectMode: false });
    // Close even a response that arrives after the opening request timed out.
    if (expired) {
      stream.destroy();
      refused("the artifact read timed out");
    }
    if (source.size !== item.byteSize || source.mime !== item.mimeType) {
      refused("the artifact response has a different size or MIME type");
    }
    const hash = createHash("sha256");
    let byteSize = 0;
    for await (const raw of stream) {
      if (!(raw instanceof Uint8Array)) refused("the storage reader did not return raw bytes");
      byteSize += raw.byteLength;
      if (byteSize > item.byteSize) refused("the artifact exceeded its pinned byte size");
      hash.update(raw);
    }
    const sha256 = hash.digest("hex");
    if (byteSize !== item.byteSize || sha256 !== item.sha256) {
      refused("the artifact checksum or byte size changed");
    }
    return { id: item.id, sha256, byteSize };
  })();
  try {
    return await Promise.race([verification, timeout]);
  } catch {
    // Storage providers can include signed URLs or credentials in errors.
    // Neither those errors nor any artifact content belongs in this report.
    return refused("stored bytes are unavailable or could not be authenticated");
  } finally {
    if (timer !== undefined) clearTimeout(timer);
    stream?.destroy();
  }
}

/** Operator-only, one-target preview/apply. The database operation owns every
 * eligibility check, proof pin, lock, receipt and atomic callback marker.
 * This adapter only supplies fresh, nonmutating storage byte attestations.
 * It is deliberately absent from ordinary repair, publication and scheduling. */
export async function settleRejectedMedia(
  context: RejectedMediaSettlementContext,
  options: RejectedMediaSettlementOptions,
): ReturnType<typeof settleRejectedMediaCallback> {
  // Copy the reviewed target before the first await so caller mutation cannot
  // change which single attempt an in-flight invocation authenticates.
  const target: RejectedMediaSettlementOptions = {
    repairId: options.repairId,
    resultId: options.resultId,
    resultAttemptId: options.resultAttemptId,
    unitId: options.unitId,
    jobId: options.jobId,
    mode: options.mode,
    expectedProofHash: options.expectedProofHash,
  };
  if (target.mode !== "dry-run" && target.mode !== "apply") {
    refused("choose dry-run or apply explicitly");
  }
  if (target.mode === "apply" && !SHA256.test(target.expectedProofHash ?? "")) {
    refused("apply requires the reviewed preview's proof hash");
  }
  return settleRejectedMediaCallback(context.db, {
    ...target,
    verifyBytes: async (items: ReadonlyArray<ByteItem>) => {
      // Copy requests too: actual stream measurements, never requested values,
      // form the attestations returned to the database's proof comparison.
      const requested = items.map((item) => ({ ...item }));
      if (!requested.length || new Set(requested.map((item) => item.id)).size !== requested.length) {
        refused("the byte proof must contain distinct artifact identities");
      }
      const verified: Array<{ id: string; sha256: string; byteSize: number }> = [];
      for (const item of requested) verified.push(await verifyStoredBytes(context, target, item));
      return verified;
    },
  });
}
