/** Private custody of original worker media; never a public media selection. */
export const ORIGINAL_MEDIA_MAX_BYTES = 1024 ** 3;
export const ORIGINAL_MEDIA_SOURCE_HEADER = "x-original-media-source";
// Metadata lookup only; uploads and fresh object reads keep their own budgets.
export const ORIGINAL_MEDIA_RECEIPT_LOOKUP_LIMIT = 4;
export interface OriginalMediaSource {
  version: 1;
  solverId: string;
  sourceInstanceId: string;
  promiseId: string;
  executionId: string;
  assignmentSignature: string;
  sequence: number;
  reportSignature: string;
  pointSignature: string;
  remoteResultId: string;
  remoteAttemptId: string;
  mediaId: string;
  caseSlug: string;
  aoaDeg: number;
  path: string;
  mimeType: string;
  sha256: string;
  byteSize: number;
}
export interface OriginalMediaObject {
  backend: "gcs";
  bucket: string;
  objectKey: string;
  generation: string;
  mimeType: string;
  sha256: string;
  byteSize: number;
  crc32c: string;
  verifiedAt: string;
}
export interface OriginalMediaCustodyReceipt {
  version: 1;
  sourceSha256: string;
  source: OriginalMediaSource;
  object: OriginalMediaObject;
}
/** Only immutable signed-point validation may be shared. Media identities,
 * object generations and current ownership are checked independently. */
export function originalMediaPointBinding(s: OriginalMediaSource) {
  return JSON.stringify([
    s.solverId, s.sourceInstanceId, s.promiseId, s.executionId,
    s.assignmentSignature, s.sequence, s.reportSignature, s.pointSignature,
    s.remoteResultId, s.remoteAttemptId, s.aoaDeg, s.caseSlug,
  ]);
}
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const HASH = /^[a-f0-9]{64}$/;
export function originalMediaSource(value: unknown): OriginalMediaSource {
  if (!value || typeof value !== "object" || Array.isArray(value))
    throw Error("Invalid original media source");
  const s = value as OriginalMediaSource;
  const keys = [
    "version",
    "solverId",
    "sourceInstanceId",
    "promiseId",
    "executionId",
    "assignmentSignature",
    "sequence",
    "reportSignature",
    "pointSignature",
    "remoteResultId",
    "remoteAttemptId",
    "mediaId",
    "caseSlug",
    "aoaDeg",
    "path",
    "mimeType",
    "sha256",
    "byteSize",
  ];
  if (
    Object.keys(s).length !== keys.length ||
    keys.some((k) => !Object.hasOwn(s, k)) ||
    s.version !== 1 ||
    [
      s.solverId,
      s.promiseId,
      s.executionId,
      s.remoteResultId,
      s.remoteAttemptId,
      s.mediaId,
    ].some((v) => typeof v !== "string" || !UUID.test(v)) ||
    [s.assignmentSignature, s.reportSignature, s.pointSignature, s.sha256].some(
      (v) => typeof v !== "string" || !HASH.test(v),
    ) ||
    typeof s.sourceInstanceId !== "string" ||
    !/^[A-Za-z0-9._:-]{1,200}$/.test(s.sourceInstanceId) ||
    typeof s.caseSlug !== "string" ||
    !/^[A-Za-z0-9_-][A-Za-z0-9_.-]{0,199}$/.test(s.caseSlug) ||
    !Number.isSafeInteger(s.sequence) ||
    s.sequence <= 0 ||
    !Number.isFinite(s.aoaDeg) ||
    Math.abs(s.aoaDeg) > 180 ||
    !Number.isSafeInteger(s.byteSize) ||
    s.byteSize <= 0 ||
    s.byteSize > ORIGINAL_MEDIA_MAX_BYTES ||
    ![
      "image/png",
      "image/jpeg",
      "image/webp",
      "video/mp4",
      "video/webm",
    ].includes(s.mimeType) ||
    typeof s.path !== "string" ||
    s.path.length > 2048 ||
    !/^[A-Za-z0-9_./-]+$/.test(s.path) ||
    s.path.split("/").some((p) => !p || p === "." || p === "..") ||
    !s.path.startsWith(`jobs/${s.executionId}/cases/${s.caseSlug}/`)
  )
    throw Error("Invalid exact original media identity");
  return { ...s };
}
export function originalMediaSourceHeader(source: OriginalMediaSource): string {
  return Buffer.from(JSON.stringify(originalMediaSource(source))).toString(
    "base64url",
  );
}
export function parseOriginalMediaSourceHeader(
  value: unknown,
): OriginalMediaSource {
  if (
    typeof value !== "string" ||
    value.length > 8192 ||
    !/^[A-Za-z0-9_-]+$/.test(value)
  )
    throw Error("Invalid original media source header");
  const bytes = Buffer.from(value, "base64url");
  if (bytes.toString("base64url") !== value)
    throw Error("Noncanonical original media source header");
  return originalMediaSource(JSON.parse(bytes.toString("utf8")));
}
