import { analysisContentHash, type DB } from "@aerodb/db";
import { unmeasuredRetention, type MeasureRetention } from "./worker-retirement-diagnostics";
import type { OriginalMediaCustodyReceipt, OriginalMediaSource } from "@aerodb/core/original-media-custody";
import {
  workerOriginalMediaSources, putWorkerOriginalMediaCustody, verifyWorkerOriginalMediaCustody,
} from "./original-media-custody-client";
import {
  assertNativeOriginalBinding, nativeOriginalSource, putNativeOriginalMediaCustody,
  preflightNativeOriginalMedia,
  verifyNativeOriginalMediaCustody, legacyNativeOriginalSource,
  type LegacyNativeOriginalAuthority, type NativeMediaAggregate, type NativeMediaFile,
} from "./native-original-media-custody-client";
import {
  prepareWorkerRetirementOriginalMedia, prepareWorkerRetirementMediaSources,
  type WorkerRetirementMediaRow, type WorkerRetirementMediaSource,
} from "./worker-retirement-original-media";

type Point = { attemptId: string; resultId: string | null; pointSignature: string };
const relative = (job: string, path: string) => {
  const prefix = "jobs/" + job + "/";
  if (!path.startsWith(prefix)) throw Error("Foreign retirement media path");
  return path.slice(prefix.length);
};
const nativePath = (path: string) => {
  const match = /^(cases\/[^/]+\/a[0-9]+)\/(?:images\/([^/]+)|evidence\/scaled_media\/default_v1_zoom2\/v[0-9]+\/([^/]+))$/.exec(path);
  if (!match) throw Error("Registered rendition has no exact native image identity");
  return match[1] + "/images/" + (match[2] ?? match[3]);
};
const legacyNativePath = (path: string) => {
  const match = /^(cases\/[^/]+\/a[0-9]+)\/(?:images\/([^/]+)|evidence\/scaled_media\/default_v1_zoom2\/v8\/([^/]+))$/.exec(path);
  if (!match) throw Error("Legacy rendition has no exact v8 native image identity");
  return match[1] + "/images/" + (match[2] ?? match[3]);
};

/** New ordinary jobs can have only selected rendition rows. The authenticated
 * native replay, not those selected bytes, supplies missing original sources.
 * The two inventories and receipt sets remain distinct through crash recovery. */
export async function prepareWorkerRetirementDualMedia(
  db: DB, job: string, input: {
    rows: WorkerRetirementMediaRow[];
    files?: NativeMediaFile[];
    points?: Point[];
    aggregate: NativeMediaAggregate;
    legacyNativeAuthority?: LegacyNativeOriginalAuthority;
    allowSmallPngWaves?: boolean;
    prior?: OriginalMediaCustodyReceipt[];
    selectedPrior?: OriginalMediaCustodyReceipt[];
    transfer?: { mediaRoot: string };
    signal: AbortSignal;
    measure?: MeasureRetention;
  },
) {
  const { rows, files, points, aggregate, legacyNativeAuthority, prior, selectedPrior, transfer, signal } = input;
  if (!rows.some(row => row.storage_key.includes("/scaled_media/"))) {
    if (selectedPrior?.length) throw Error("Selected retirement media authority changed");
    return { originalMedia: await prepareWorkerRetirementOriginalMedia(db, job, input), selectedMedia: [] };
  }
  if (!rows.length || rows.length > 256 || new Set(rows.map(row => row.id)).size !== rows.length ||
      new Set(rows.map(row => row.storage_key)).size !== rows.length || (!files && !prior) ||
      (transfer && (prior !== undefined || selectedPrior !== undefined || !files || !points)))
    throw Error("Incomplete independent native and selected media inventory");
  const fileMap = new Map(files?.map(file => [file.path, file]));
  if (files && (files.length > 512 || fileMap.size !== files.length ||
      files.some(file => !/^[a-f0-9]{64}$/.test(file.sha256) ||
        !Number.isSafeInteger(file.byteSize) || file.byteSize <= 0)))
    throw Error("Invalid native replay media inventory");
  const originals = new Map<string, { row: WorkerRetirementMediaRow; source: OriginalMediaSource }>();
  const selectedIds = new Set<string>();
  const entries: WorkerRetirementMediaSource[] = [];
  const measure = input.measure ?? unmeasuredRetention;
  const sources = await measure("inventory", () => workerOriginalMediaSources(db, job, rows.map(row => row.id), signal));
  for (const [index, row] of rows.entries()) {
    signal.throwIfAborted();
    const source = sources[index]!;
    const path = relative(job, row.storage_key);
    const point = points?.find(point => point.attemptId === row.result_attempt_id);
    const file = fileMap.get(path);
    if (source.executionId !== job || source.mediaId !== row.id || source.path !== row.storage_key ||
        source.remoteResultId !== row.result_id || source.remoteAttemptId !== row.result_attempt_id ||
        source.sha256 !== row.sha256 || source.byteSize !== Number(row.byte_size) || source.mimeType !== row.mime_type ||
        !["image/png", "video/mp4"].includes(source.mimeType) ||
        (files && (!file || file.sha256 !== source.sha256 || file.byteSize !== source.byteSize)) ||
        (points && (!point || point.resultId !== source.remoteResultId || point.pointSignature !== source.pointSignature)))
      throw Error("Registered media differs from its acknowledged scientific source");
    const original = legacyNativeAuthority ? legacyNativePath(path) : nativePath(path);
    if (originals.has(original)) throw Error("Overlapping native original identities");
    originals.set(original, { row, source });
    if (path !== original) selectedIds.add(source.mediaId);
    entries.push({
      source,
      kind: path === original ? "native" : "selected",
      put: () => putWorkerOriginalMediaCustody(db, transfer!.mediaRoot, job, source.mediaId),
      verify: (receipt, requestSignal) => verifyWorkerOriginalMediaCustody(db, receipt, requestSignal),
    });
  }
  if (files && (files.filter(file => !file.path.includes("/scaled_media/")).length !== originals.size ||
      files.some(file => !originals.has((legacyNativeAuthority ? legacyNativePath : nativePath)(file.path)))))
    throw Error("Native originals differ from the complete signed replay");
  if ((prior && prior.length !== originals.size) ||
      (selectedPrior && selectedPrior.length !== selectedIds.size) ||
      (Boolean(prior) !== Boolean(selectedPrior)))
    throw Error("Independent media retirement inventories changed");
  for (const [path, { row, source: parent }] of originals) {
    if (relative(job, row.storage_key) === path) continue;
    const pinned = prior?.find(receipt => receipt.source.path === "jobs/" + job + "/" + path);
    const file = fileMap.get(path) ?? (pinned && {
      path, sha256: pinned.source.sha256, byteSize: pinned.source.byteSize,
    });
    if (!file) throw Error("Native original has no authenticated replay identity");
    const source = legacyNativeAuthority
      ? legacyNativeOriginalSource(parent, file, legacyNativeAuthority)
      : nativeOriginalSource(parent, file, aggregate);
    if (rows.some(row => row.id === source.mediaId) ||
        (pinned && analysisContentHash(source) !== pinned.sourceSha256))
      throw Error("Native original aliases a rendition or changed its pinned identity");
    const binding = {
      aggregate, representativeMediaId: row.id, file, source,
      ...(legacyNativeAuthority ? {legacy: legacyNativeAuthority} : {}),
    };
    await assertNativeOriginalBinding(db, binding);
    if (transfer) await preflightNativeOriginalMedia(transfer.mediaRoot, binding, signal);
    entries.push({
      source,
      kind: "native",
      put: () => putNativeOriginalMediaCustody(db, transfer!.mediaRoot, binding, signal),
      verify: (receipt, requestSignal) => verifyNativeOriginalMediaCustody(db, binding, receipt, requestSignal),
    });
  }
  const nativeEntries = entries.filter(entry => entry.kind === "native");
  const proofs = await prepareWorkerRetirementMediaSources(db, entries, {
    prior: prior && [...prior, ...selectedPrior!], transfer: Boolean(transfer), signal, measure,
    allowSelectedSmallPngWaves: Boolean(legacyNativeAuthority && input.allowSmallPngWaves === true),
    allowSmallPngWaves: input.allowSmallPngWaves ?? Boolean(
      transfer && !prior && !selectedPrior && nativeEntries.length &&
        nativeEntries.every(entry => entry.source.mimeType === "image/png" && entry.source.byteSize <= 256 * 1024),
    ),
  });
  return {
    originalMedia: proofs.filter(proof => !selectedIds.has(proof.receipt.source.mediaId)),
    selectedMedia: proofs.filter(proof => selectedIds.has(proof.receipt.source.mediaId)),
  };
}
