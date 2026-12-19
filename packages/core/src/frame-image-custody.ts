/** Private custody of separately stored solver frame originals. These are
 * solver evidence artifacts, not result_media and never a public selection. */
export const FRAME_IMAGE_MAX_BYTES = 64 * 1024 * 1024;
export const FRAME_IMAGE_SOURCE_HEADER = "x-frame-image-source";

export interface FrameImageSource {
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
  artifactId: string;
  caseSlug: string;
  aoaDeg: number;
  manifestSha256: string;
  path: string;
  field: string;
  frameIndex: number;
  role: "frame_image";
  mimeType: "image/png";
  sha256: string;
  byteSize: number;
}

export interface FrameImageObject {
  backend: "gcs";
  bucket: string;
  objectKey: string;
  generation: string;
  mimeType: "image/png";
  sha256: string;
  byteSize: number;
  crc32c: string;
  verifiedAt: string;
}

export interface FrameImageCustodyReceipt {
  version: 1;
  sourceSha256: string;
  source: FrameImageSource;
  object: FrameImageObject;
}

const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const HASH = /^[a-f0-9]{64}$/;
const FIELD = /^[a-z][a-z0-9_]*$/;

export function frameImageSource(value: unknown): FrameImageSource {
  if (!value || typeof value !== "object" || Array.isArray(value))
    throw Error("Invalid frame image source");
  const s = value as FrameImageSource;
  const keys = [
    "version", "solverId", "sourceInstanceId", "promiseId", "executionId",
    "assignmentSignature", "sequence", "reportSignature", "pointSignature",
    "remoteResultId", "remoteAttemptId", "artifactId", "caseSlug", "aoaDeg",
    "manifestSha256", "path", "field", "frameIndex", "role", "mimeType",
    "sha256", "byteSize",
  ];
  if (
    Object.keys(s).length !== keys.length ||
    keys.some((key) => !Object.hasOwn(s, key)) ||
    s.version !== 1 ||
    [s.solverId, s.promiseId, s.executionId, s.remoteResultId, s.remoteAttemptId, s.artifactId]
      .some((value) => typeof value !== "string" || !UUID.test(value)) ||
    [s.assignmentSignature, s.reportSignature, s.pointSignature, s.manifestSha256, s.sha256]
      .some((value) => typeof value !== "string" || !HASH.test(value)) ||
    typeof s.sourceInstanceId !== "string" ||
    !/^[A-Za-z0-9._:-]{1,200}$/.test(s.sourceInstanceId) ||
    typeof s.caseSlug !== "string" ||
    !/^[A-Za-z0-9_-][A-Za-z0-9_.-]{0,199}$/.test(s.caseSlug) ||
    !Number.isSafeInteger(s.sequence) || s.sequence <= 0 ||
    !Number.isFinite(s.aoaDeg) || Math.abs(s.aoaDeg) > 180 ||
    typeof s.field !== "string" || !FIELD.test(s.field) ||
    !Number.isSafeInteger(s.frameIndex) || s.frameIndex < 0 || s.frameIndex > 10_000_000 ||
    s.role !== "frame_image" || s.mimeType !== "image/png" ||
    typeof s.path !== "string" || s.path.length > 2048 ||
    !/^[A-Za-z0-9_./-]+$/.test(s.path) ||
    s.path.split("/").some((part) => !part || part === "." || part === "..") ||
    !s.path.startsWith(`jobs/${s.executionId}/cases/${s.caseSlug}/`) ||
    !s.path.includes("/frames/") ||
    !Number.isSafeInteger(s.byteSize) || s.byteSize <= 0 || s.byteSize > FRAME_IMAGE_MAX_BYTES
  )
    throw Error("Invalid exact frame image identity");
  return { ...s };
}

export function frameImageSourceHeader(source: FrameImageSource): string {
  return Buffer.from(JSON.stringify(frameImageSource(source))).toString("base64url");
}

export function parseFrameImageSourceHeader(value: unknown): FrameImageSource {
  if (typeof value !== "string" || value.length > 12_288 || !/^[A-Za-z0-9_-]+$/.test(value))
    throw Error("Invalid frame image source header");
  const bytes = Buffer.from(value, "base64url");
  if (bytes.toString("base64url") !== value) throw Error("Noncanonical frame image source header");
  return frameImageSource(JSON.parse(bytes.toString("utf8")));
}
