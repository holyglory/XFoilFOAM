import type { DB } from "@aerodb/db";
import { analysisContentHash } from "@aerodb/db";
import {
  ORIGINAL_MEDIA_MAX_BYTES,
  ORIGINAL_MEDIA_RECEIPT_LOOKUP_LIMIT,
  originalMediaPointBinding,
  type OriginalMediaCustodyReceipt,
  type OriginalMediaSource,
} from "@aerodb/core/original-media-custody";
import { isAbsolute } from "node:path";
import {
  workerOriginalMediaSources,
  readWorkerOriginalMediaCustody,
  readWorkerOriginalMediaCustodies,
  exactReceipt,
  putWorkerOriginalMediaCustody,
  verifyWorkerOriginalMediaCustody,
} from "./original-media-custody-client";
import type { LegacyNativeOriginalAuthority } from "./native-original-media-custody-client";
import { unmeasuredRetention, type MeasureRetention } from "./worker-retirement-diagnostics";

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
/** A bounded ordinary APPLY made real authenticated progress but still has a
 * missing tail. The caller may schedule one later bounded pass; it must not
 * turn this into retirement authority or a native deletion. */
export class WorkerOriginalMediaTransferBudget extends Error {
  constructor(
    readonly successfulFiles: number,
    readonly successfulBytes: number,
  ) {
    super("Original media preparation reached its transfer budget");
    this.name = "WorkerOriginalMediaTransferBudget";
  }
}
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
const smallPngBytes = 256 * 1024;
const smallPngWaves = 8;
const smallPngTransferFiles = transferFiles * smallPngWaves;
const smallPngTransferBytes = 16 * 1024 ** 2;

// The hub admits two non-report sync requests (four data DB connections),
// leaving its report/control lanes available. Receipts are capped at 16 KiB;
// challenges stream the entire pinned object. Keep videos and >4 MiB images
// exclusive so neither their bandwidth nor their lifetime is multiplied.
const smallImageBytes = 4 * 1024 ** 2;
const smallImage = (source: OriginalMediaSource) =>
  source.mimeType === "image/png" && source.byteSize <= smallImageBytes;

async function* originalMediaWaves<T, R>(
  items: T[],
  source: (item: T) => OriginalMediaSource,
  signal: AbortSignal,
  action: (item: T, signal: AbortSignal) => Promise<R>,
): AsyncGenerator<{ item: T; value: R }[]> {
  for (let index = 0; index < items.length; ) {
    signal.throwIfAborted();
    const count =
      smallImage(source(items[index]!)) &&
      index + 1 < items.length &&
      smallImage(source(items[index + 1]!))
        ? 2
        : 1;
    const abort = new AbortController();
    const batchSignal = AbortSignal.any([signal, abort.signal]);
    let failure: { error: unknown } | undefined;
    // A wave does not refill around a slow peer. On failure cancel siblings,
    // drain every started operation, and preserve the original error. Never
    // return partial proof or leave work running after the caller releases locks.
    const batch = items.slice(index, index + count);
    const settled = await Promise.allSettled(
      batch.map(async (item) => {
        try {
          batchSignal.throwIfAborted();
          const value = await action(item, batchSignal);
          batchSignal.throwIfAborted();
          return value;
        } catch (error) {
          failure ??= { error };
          abort.abort(error);
          throw error;
        }
      }),
    );
    signal.throwIfAborted();
    if (failure) throw failure.error;
    const result = settled.map((value, offset) => {
      if (value.status === "rejected") throw value.reason;
      return { item: batch[offset]!, value: value.value };
    });
    yield result;
    index += count;
  }
}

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
    allowSmallPngWaves?: boolean;
    legacyNativeAuthority?: LegacyNativeOriginalAuthority;
    signal: AbortSignal;
    measure?: MeasureRetention;
  },
): Promise<WorkerRetirementOriginalMedia[]> {
  const { rows, files, points, prior, transfer, allowSmallPngWaves, signal } = input;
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
  const measure = input.measure ?? unmeasuredRetention;
  const sources = await measure("inventory", () => workerOriginalMediaSources(db, job, rows.map(row => row.id), signal));
  for (const [index, row] of rows.entries()) {
    signal.throwIfAborted();
    const source = sources[index]!;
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
  }
  return prepareWorkerRetirementMediaSources(db, sources.map(source => ({
    source,
    put: () => putWorkerOriginalMediaCustody(db, transfer!.mediaRoot, job, source.mediaId),
    verify: (receipt: OriginalMediaCustodyReceipt, requestSignal: AbortSignal) =>
      verifyWorkerOriginalMediaCustody(db, receipt, requestSignal),
  })), {
    prior, transfer: Boolean(transfer), allowSmallPngWaves, signal, measure,
    // The non-dual branch carries the same explicit legacy prepare authority.
    // Ordinary registered originals retain their existing eight-file boundary.
    allowSelectedSmallPngWaves: Boolean(input.legacyNativeAuthority && allowSmallPngWaves === true),
  });
}

export type WorkerRetirementMediaSource = {
  source: OriginalMediaSource;
  kind?: "native" | "selected";
  put(): Promise<OriginalMediaCustodyReceipt>;
  verify(receipt: OriginalMediaCustodyReceipt, signal: AbortSignal):
    Promise<OriginalMediaCustodyReceipt & { challengeId: string }>;
};

/** Both native originals and registered renditions share this single bounded
 * turn. Every source is authenticated before IO, and no partial set authorizes
 * retirement. The existing row-only entry point retains its strict contract. */
export async function prepareWorkerRetirementMediaSources(
  db: DB,
  entries: WorkerRetirementMediaSource[],
  { prior, transfer, signal, allowSmallPngWaves, allowSelectedSmallPngWaves, measure = unmeasuredRetention }: {
    prior?: OriginalMediaCustodyReceipt[];
    transfer: boolean;
    signal: AbortSignal;
    allowSmallPngWaves?: boolean;
    allowSelectedSmallPngWaves?: boolean;
    measure?: MeasureRetention;
  },
): Promise<WorkerRetirementOriginalMedia[]> {
  if (!entries.length || entries.length > 512 ||
      new Set(entries.map(entry => entry.source.mediaId)).size !== entries.length ||
      new Set(entries.map(entry => entry.source.path)).size !== entries.length ||
      (prior && (prior.length !== entries.length ||
        new Set(prior.map(receipt => receipt.source.mediaId)).size !== prior.length ||
        prior.some(receipt => !entries.some(entry => analysisContentHash(entry.source) === receipt.sourceSha256)))))
    throw Error("Incomplete exact media retirement authority");
  const receipts: { receipt: OriginalMediaCustodyReceipt; entry: WorkerRetirementMediaSource }[] = [];
  // These modes already discover the whole roster before any upload or fresh
  // challenge. Group only that metadata work, then restore the caller's order.
  // Ordinary bounded transfer turns retain their existing traversal and tail.
  const collectDiscovery = Boolean(allowSmallPngWaves || !transfer);
  const discovery = collectDiscovery && !prior
    ? entries.map(entry => ({entry,key:originalMediaPointBinding(entry.source)}))
      .sort((a, b) => a.key < b.key ? -1 : a.key > b.key ? 1 : 0)
      .map(({entry}) => entry)
    : entries;
  let reservedFiles = 0,
    reservedBytes = 0,
    successfulFiles = 0,
    successfulBytes = 0;
  type Acknowledgement = {
    item: WorkerRetirementMediaSource;
    value: OriginalMediaCustodyReceipt | undefined;
  };
  const read = async (entry: WorkerRetirementMediaSource, requestSignal: AbortSignal) => {
    try {
      return await measure("lookup", () => readWorkerOriginalMediaCustody(db, entry.source, requestSignal));
    } catch (error) {
      requestSignal.throwIfAborted();
      // A 409 may also be an authority refusal. Only the existing create-only
      // PUT may decide whether a new binding is allowed; never retry faults.
      if (!transfer || !allowsWorkerOriginalMediaPreparation(error))
        throw error;
      return undefined;
    }
  };
  async function* acknowledgements(): AsyncGenerator<Acknowledgement[]> {
    signal.throwIfAborted();
    if (prior) {
      // Replaying an immutable receipt needs no second discovery request. The
      // verify phase still compares every object pin to hub custody, rechecks
      // local/current signed ownership, and fully reads each exact generation.
      yield entries.map(item => {
        const receipt = prior.find(p => p.source.mediaId === item.source.mediaId);
        return { item, value: exactReceipt(receipt, item.source) };
      });
      return;
    }
    const discovered = new Set<string>();
    for (let index = 0; index < discovery.length;) {
      signal.throwIfAborted();
      let count = 1;
      // Leave space for the immutable object identity and response envelope.
      // Long valid paths must use smaller metadata groups, never a larger cap.
      let receiptBytes = Buffer.byteLength(JSON.stringify(discovery[index]!.source)) + 2048;
      if (smallImage(discovery[index]!.source)) {
        while (count < ORIGINAL_MEDIA_RECEIPT_LOOKUP_LIMIT && index + count < discovery.length &&
               smallImage(discovery[index + count]!.source)) {
          const bytes = Buffer.byteLength(JSON.stringify(discovery[index + count]!.source)) + 2048;
          if (receiptBytes + bytes > 16 * 1024 - 256) break;
          receiptBytes += bytes;
          count++;
        }
      }
      const batch = discovery.slice(index, index + count);
      if (count > 1) {
        const values = await measure("lookup", () => readWorkerOriginalMediaCustodies(db, batch.map(e => e.source), signal));
        if (values === null) {
          // A single absent collection route selects the old bounded contract
          // for the remaining turn, without retrying any other failure.
          yield* originalMediaWaves(entries.filter(e => !discovered.has(e.source.mediaId)), e => e.source, signal, read);
          return;
        }
        // Inspect the entire response before starting a PUT. A 503 or corrupt
        // sibling must not turn a partial lookup into preparation or proof.
        for (const value of values)
          if (value instanceof Error && (!transfer || !allowsWorkerOriginalMediaPreparation(value)))
            throw value;
        yield batch.map((item, offset) => ({
          item, value: values[offset] instanceof Error ? undefined : values[offset] as OriginalMediaCustodyReceipt,
        }));
      } else {
        yield* originalMediaWaves(batch, e => e.source, signal, read);
      }
      for (const entry of batch) discovered.add(entry.source.mediaId);
      index += count;
    }
  }
  let collected: Acknowledgement[][] | undefined;
  if (collectDiscovery) {
    const acknowledgementsById = new Map<string, Acknowledgement>();
    for await (const wave of acknowledgements())
      for (const acknowledgement of wave)
        acknowledgementsById.set(acknowledgement.item.source.mediaId, acknowledgement);
    collected = [entries.map(entry => {
      const acknowledgement = acknowledgementsById.get(entry.source.mediaId);
      if (!acknowledgement) throw Error("Incomplete exact media acknowledgement inventory");
      return acknowledgement;
    })];
  }
  const missing = collected?.flatMap((wave) =>
    wave.filter(({ value }) => !value).map(({ item }) => item),
  );
  // Ordinary preparation retains its native-only small-PNG budget. Only
  // explicit legacy preparation may include selected renditions, after the
  // dual-media caller has established their exact legacy authority.
  const smallPngFastPath = Boolean(
    allowSmallPngWaves && collected &&
      missing?.every(
        (item) =>
          (item.kind === "native" || allowSelectedSmallPngWaves === true) &&
          item.source.mimeType === "image/png" &&
          item.source.byteSize <= smallPngBytes,
      ),
  );
  let smallPngWaveFiles = 0;
  let smallPngWaveBytes = 0;
  let smallPngWavesCompleted = 0;
  const waves = collected ?? acknowledgements();
  for await (const wave of waves) {
    // Finish this wave's missing uploads before reading the next one. A bounded
    // preparation turn must not scan the whole missing tail on every attempt.
    for (const { item: entry, value: acknowledged } of wave) {
      signal.throwIfAborted();
      const source = entry.source;
      let receipt = acknowledged;
      if (!receipt) {
        if (!transfer) throw Error("Missing original media acknowledgement");
        if (smallPngFastPath &&
            (smallPngWaveFiles === transferFiles ||
              smallPngWaveBytes + source.byteSize > transferBytes)) {
          signal.throwIfAborted();
          smallPngWavesCompleted++;
          if (smallPngWavesCompleted >= smallPngWaves)
            throw new WorkerOriginalMediaTransferBudget(
              successfulFiles,
              successfulBytes,
            );
          smallPngWaveFiles = 0;
          smallPngWaveBytes = 0;
        }
        const maxFiles = smallPngFastPath ? smallPngTransferFiles : transferFiles;
        const maxBytes = smallPngFastPath ? smallPngTransferBytes : transferBytes;
        if (
          reservedFiles >= maxFiles ||
          reservedBytes + source.byteSize > maxBytes
        ) {
          if (successfulFiles > 0)
            throw new WorkerOriginalMediaTransferBudget(
              successfulFiles,
              successfulBytes,
            );
          throw Error("Original media preparation reached its transfer budget");
        }
        signal.throwIfAborted();
        // PUT has no caller-signal contract. Keep it serialized and wait for its
        // cleanup even on abort. Reserve before dispatch, including failed PUTs.
        reservedFiles++;
        reservedBytes += source.byteSize;
        receipt = await measure("upload", () => entry.put());
        successfulFiles++;
        successfulBytes += source.byteSize;
        if (smallPngFastPath) {
          smallPngWaveFiles++;
          smallPngWaveBytes += source.byteSize;
        }
        signal.throwIfAborted();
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
      receipts.push({ receipt, entry });
    }
  }
  // Challenge only when the complete job can proceed. Partial preparation is
  // durable at the hub but never becomes local retirement authorization.
  const result: WorkerRetirementOriginalMedia[] = [];
  for await (const wave of originalMediaWaves(
    receipts,
    ({ receipt }) => receipt.source,
    signal,
    async ({ receipt, entry }, requestSignal): Promise<WorkerRetirementOriginalMedia> => {
      const readback = await measure("challenge", () => entry.verify(receipt, requestSignal));
      return { receipt, challengeId: readback.challengeId, readback };
    },
  )) {
    result.push(...wave.map((entry) => entry.value));
  }
  signal.throwIfAborted();
  if (new Set(result.map((p) => p.challengeId)).size !== result.length)
    throw Error("Original media challenges were repeated");
  return result;
}
