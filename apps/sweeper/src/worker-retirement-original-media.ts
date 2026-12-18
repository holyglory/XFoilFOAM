import type { DB } from "@aerodb/db";
import { analysisContentHash } from "@aerodb/db";
import {
  ORIGINAL_MEDIA_MAX_BYTES,
  type OriginalMediaCustodyReceipt,
} from "@aerodb/core/original-media-custody";
import { isAbsolute } from "node:path";
import {
  workerOriginalMediaSource,
  readWorkerOriginalMediaCustody,
  putWorkerOriginalMediaCustody,
  verifyWorkerOriginalMediaCustody,
} from "./original-media-custody-client";

export type WorkerRetirementMediaRow = {
  id: string;
  result_id: string;
  result_attempt_id: string;
  storage_key: string;
  mime_type: string;
  sha256: string;
  byte_size: number | string;
};
export type WorkerRetirementOriginalMedia = {
  receipt: OriginalMediaCustodyReceipt;
  challengeId: string;
  readback: OriginalMediaCustodyReceipt & { challengeId: string };
};
type Point = {
  attemptId: string;
  resultId: string | null;
  pointSignature: string;
};
type File = { path: string; sha256: string; byteSize: number };
const content = ({
  verifiedAt: _at,
  ...object
}: OriginalMediaCustodyReceipt["object"]) => object;

/** A 409 is not proof of absence: the receipt API also uses it for authority
 * refusals. Only the existing create-only PUT can decide whether a new binding
 * is allowed, under its current retained-campaign and exact-source checks. */
export function allowsWorkerOriginalMediaPreparation(error: unknown) {
  return (
    error instanceof Error &&
    error.message === "Original media custody request failed (409)"
  );
}

// One serialized retirement turn may copy at most eight originals and 1 GiB.
// A later turn reads immutable acknowledgements and advances the missing tail.
// The byte budget must accommodate the protocol's largest supported original.
const transferFiles = 8;
const transferBytes = ORIGINAL_MEDIA_MAX_BYTES;

/** The native peer independently checks signed image/video paths. Here every
 * original must first match the real worker row, native file inventory and the
 * acknowledged scientific point. Scaled presentation files cannot substitute.
 * Only a new ordinary APPLY may explicitly prepare missing custody. */
export async function prepareWorkerRetirementOriginalMedia(
  db: DB,
  job: string,
  input: {
    rows: WorkerRetirementMediaRow[];
    files?: File[];
    points?: Point[];
    prior?: OriginalMediaCustodyReceipt[];
    transfer?: { mediaRoot: string };
    signal: AbortSignal;
  },
): Promise<WorkerRetirementOriginalMedia[]> {
  const { rows, files, points, prior, transfer, signal } = input;
  if (
    !rows.length ||
    rows.length > 256 ||
    new Set(rows.map((r) => r.id)).size !== rows.length ||
    new Set(rows.map((r) => r.storage_key)).size !== rows.length ||
    (!files && !prior) ||
    (transfer &&
      (prior !== undefined ||
        !files ||
        !points ||
        !isAbsolute(transfer.mediaRoot)))
  )
    throw Error("Incomplete exact original media retirement inventory");
  const originals = files?.filter((f) => !f.path.includes("/scaled_media/"));
  if (
    originals &&
    (originals.length !== rows.length ||
      new Set(originals.map((f) => f.path)).size !== rows.length)
  )
    throw Error("Original media inventory differs from native files");
  if (
    prior &&
    (prior.length !== rows.length ||
      new Set(prior.map((p) => p.source.mediaId)).size !== rows.length)
  )
    throw Error("Original media inventory differs from retirement authority");
  // Validate the entire inventory before transferring any member, including a
  // bad late row. Do not spend cloud IO on a partially authenticated roster.
  const sources = [];
  for (const row of rows) {
    signal.throwIfAborted();
    const source = await workerOriginalMediaSource(db, job, row.id);
    const path = source.path.slice(`jobs/${job}/`.length);
    const file = originals?.find((f) => f.path === path);
    const point = points?.find((p) => p.attemptId === row.result_attempt_id);
    if (
      source.executionId !== job ||
      source.path !== row.storage_key ||
      source.path.includes("/scaled_media/") ||
      source.mediaId !== row.id ||
      source.remoteAttemptId !== row.result_attempt_id ||
      source.remoteResultId !== row.result_id ||
      source.sha256 !== row.sha256 ||
      source.byteSize !== Number(row.byte_size) ||
      source.mimeType !== row.mime_type ||
      !["image/png", "video/mp4"].includes(source.mimeType) ||
      (originals &&
        (!file ||
          file.sha256 !== source.sha256 ||
          file.byteSize !== source.byteSize)) ||
      (points &&
        (!point ||
          point.resultId !== source.remoteResultId ||
          point.pointSignature !== source.pointSignature))
    )
      throw Error(
        "Original media differs from its acknowledged scientific source",
      );
    sources.push(source);
  }
  const receipts: OriginalMediaCustodyReceipt[] = [];
  let copied = 0,
    bytes = 0;
  for (const source of sources) {
    signal.throwIfAborted();
    let receipt: OriginalMediaCustodyReceipt;
    try {
      receipt = await readWorkerOriginalMediaCustody(db, source, signal);
    } catch (error) {
      // The existing receipt API uses 409 for an absent acknowledgement as
      // well as an authority refusal. Never retry transport/verification faults.
      // The create-only PUT rechecks current authority and rejects conflicting
      // bindings; an acknowledged but lost generation takes the readback path
      // below and is never recreated here.
      if (!transfer || !allowsWorkerOriginalMediaPreparation(error))
        throw error;
      if (copied >= transferFiles || bytes + source.byteSize > transferBytes)
        throw Error("Original media preparation reached its transfer budget");
      signal.throwIfAborted();
      receipt = await putWorkerOriginalMediaCustody(
        db,
        transfer.mediaRoot,
        job,
        source.mediaId,
      );
      signal.throwIfAborted();
      copied++;
      bytes += source.byteSize;
    }
    const pinned = prior?.find((p) => p.source.mediaId === source.mediaId);
    if (
      prior &&
      (!pinned ||
        pinned.sourceSha256 !== receipt.sourceSha256 ||
        analysisContentHash(content(pinned.object)) !==
          analysisContentHash(content(receipt.object)))
    )
      throw Error("Original media custody differs from retirement authority");
    receipts.push(receipt);
  }
  // Challenge only when the complete job can proceed. Partial preparation is
  // durable at the hub but never becomes local retirement authorization.
  const result: WorkerRetirementOriginalMedia[] = [];
  for (const receipt of receipts) {
    signal.throwIfAborted();
    const readback = await verifyWorkerOriginalMediaCustody(
      db,
      receipt,
      signal,
    );
    signal.throwIfAborted();
    result.push({ receipt, challengeId: readback.challengeId, readback });
  }
  if (new Set(result.map((p) => p.challengeId)).size !== result.length)
    throw Error("Original media challenges were repeated");
  return result;
}
