import type { DB } from "@aerodb/db";
import { analysisContentHash } from "@aerodb/db";
import type { OriginalMediaCustodyReceipt } from "@aerodb/core/original-media-custody";
import {
  workerOriginalMediaSource,
  readWorkerOriginalMediaCustody,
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

/** The native peer independently checks signed image/video paths. Here every
 * original must first match the real worker row, native file inventory and the
 * acknowledged scientific point. Scaled presentation files cannot substitute.
 * No upload is performed during preview, apply or recovery. */
export async function prepareWorkerRetirementOriginalMedia(
  db: DB,
  job: string,
  input: {
    rows: WorkerRetirementMediaRow[];
    files?: File[];
    points?: Point[];
    prior?: OriginalMediaCustodyReceipt[];
    signal: AbortSignal;
  },
): Promise<WorkerRetirementOriginalMedia[]> {
  const { rows, files, points, prior, signal } = input;
  if (
    !rows.length ||
    rows.length > 256 ||
    new Set(rows.map((r) => r.id)).size !== rows.length ||
    new Set(rows.map((r) => r.storage_key)).size !== rows.length ||
    (!files && !prior)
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
  const result: WorkerRetirementOriginalMedia[] = [];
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
    const receipt = await readWorkerOriginalMediaCustody(db, source, signal);
    const pinned = prior?.find((p) => p.source.mediaId === row.id);
    if (
      prior &&
      (!pinned ||
        pinned.sourceSha256 !== receipt.sourceSha256 ||
        analysisContentHash(content(pinned.object)) !==
          analysisContentHash(content(receipt.object)))
    )
      throw Error("Original media custody differs from retirement authority");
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
