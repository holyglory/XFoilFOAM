import { resolve } from "node:path";
import {
  readRecordedDiagnosticProof,
  type ReadRecordedDiagnosticProofInput,
} from "../../apps/sweeper/src/recorded-diagnostic-proof";

// Run from the registered repository root. Read only the operator-provided
// replay; there is no fixture fallback, registration, rendering, or cleanup.
const INPUT = {
  directory: resolve(".codex-artifacts/recorded-ag09-replay/media"),
  expectedAttemptId: "203d06b5-d385-430b-9695-c62c79cab2b2",
  expectedManifestSha256: "311d66ab74acffdd50ba2a1c5d86e0a0a8d660ffa10c8ec889d696e796a46b58",
  expectedArchiveSha256: "93802f27b46930c0d72adfd120679a6c6479d30922502a6d1ff7f7dd5787ac1e",
  expectedSourceManifestSha256: "7cc381d3b754421207270781789b442b083d14a82a90456ba3d4f40ac528ca9b",
  expectedConversionMetadataSha256: "2fca321d8e0dae93a56fe9658dc32aa79902286aab7effa4dab17220968ad165",
  expectedNativeExecutableSha256: "263451215ae6833bd4e5d4bad887521b3a3073276f6ac907183ee983b8c56933",
  expectedProvenanceSignature: "216d9f567bb436dce8b6facd03a3a6695b09dfd0c54610412ab424c524e3a344",
  expectedReferenceSha256: "d1030946dce76dd45f3ea7036254c4cd519fa03f56bfd93b91b6b2d636355ff7",
  expectedSourceTimes: ["0.0160643059331", "0.0240962958187"],
} as const satisfies ReadRecordedDiagnosticProofInput;

const FIELDS = [
  "velocity_magnitude",
  "velocity_x",
  "velocity_y",
  "pressure",
  "pressure_coefficient",
  "vorticity",
  "turbulent_kinetic_energy",
  "turbulent_viscosity",
] as const;

class ReplayVerificationError extends Error {}

function requireReplay(condition: unknown, reason: string): asserts condition {
  if (!condition) throw new ReplayVerificationError(reason);
}

function sanitizedReason(error: unknown): string {
  if (error instanceof ReplayVerificationError) return error.message;
  if (!(error instanceof Error)) return "unexpected proof-reader failure";

  // Never emit filesystem messages/paths, parser excerpts, or arbitrary box
  // types from private bytes. Only fixed messages and categories may escape.
  const code = (error as NodeJS.ErrnoException).code;
  switch (code) {
    case "ENOENT": return "required private replay directory or file is missing";
    case "EACCES": case "EPERM": return "private replay input is not readable";
    case "ENOTDIR": return "private replay path contains a non-directory";
    case "ELOOP": return "private replay path contains a forbidden symbolic link";
    case "EMFILE": case "ENFILE": return "read-only proof could not open the required file handles";
    case "EIO": return "private replay input could not be read completely";
    case "Z_DATA_ERROR": case "Z_BUF_ERROR": return "PNG compressed data validation failed";
  }

  const prefix = "Recorded diagnostic proof: ";
  if (!error.message.startsWith(prefix)) return "unexpected proof-reader failure";
  const reason = error.message.slice(prefix.length);
  const safeReasons = [
    "manifest SHA-256 differs from the explicit pin",
    "manifest is not exact original-attempt diagnostic media",
    "manifest omitted or invented recorded frames",
    "recorded time spelling/order differs from the exact selected times",
    "recorded time and native physical time differ",
    "artifact bytes differ from the pinned manifest",
    "artifact omitted or invented recorded frames",
    "still does not show the latest available recorded time",
    "media path does not belong to its exact field/kind",
    "media MIME type differs from its field/kind",
    "field availability omits or invents a supported contour",
    "unavailable field accounting differs from recorded snapshots",
    "incomplete, extra, or omitted media output",
    "output directory owner differs",
    "manifest/artifact owner or private mode differs",
    "manifest/artifact identity changed during proof",
    "directory identity changed during proof",
    "output directory changed during proof",
    "file was truncated while reading",
    "file changed while reading",
    "directory must be canonical and absolute",
    "path component is not a plain directory",
  ];
  if (safeReasons.includes(reason)) return reason;
  if (/^(?:provenanceSignature|archiveSha256|sourceManifestSha256|referenceSha256|conversionMetadataSha256|nativeExecutableSha256) differs from the explicit pin$/.test(reason)) {
    return reason;
  }
  if (/\bPNG\b/.test(reason)) return "PNG structure or decoded pixel validation failed";
  if (/\b(?:MP4|AVC)\b/.test(reason)) return "MP4/H.264 structure, frame, or timing validation failed";
  if (/\b(?:frame|frames|time|times|playback)\b/.test(reason)) return "recorded source-time/frame proof failed";
  if (/\b(?:field|fields|contour|native)\b/.test(reason)) return "recorded field/dependency proof failed";
  return "pinned manifest, provenance, or private-file proof failed";
}

async function main(): Promise<void> {
  // The real reader authenticates every file against the pinned manifest,
  // verifies provenance/times, and validates PNG scanlines and MP4 avc1/avcC AVC samples.
  // Diagnostic replay does not assess or alter scientific eligibility.
  const proof = await readRecordedDiagnosticProof(INPUT);
  requireReplay(proof.manifestSha256 === INPUT.expectedManifestSha256, "manifest SHA-256 differs from the explicit pin");
  requireReplay(proof.frameCount === 2, "expected exactly two recorded source frames");
  requireReplay(proof.files.length === FIELDS.length * 2, "expected exactly sixteen media files (eight PNG/MP4 pairs)");

  for (const field of FIELDS) {
    for (const kind of ["image", "video"] as const) {
      const matches = proof.files.filter(file => file.field === field && file.kind === kind);
      const file = matches[0];
      requireReplay(matches.length === 1 && file, `expected exactly one ${kind} for ${field}`);
      if (kind === "image") {
        // diagnostic_media.py saves the latest-time 9x6-inch still at 110 dpi.
        requireReplay(file.width === 990 && file.height === 660, `expected 990x660 PNG still for ${field}`);
        requireReplay(file.mimeType === "image/png" && file.frameCount === 1 && file.durationS === null,
          `expected one-frame PNG still for ${field}`);
      } else {
        // images.write_animation_mp4 uses 9x6 inches at 100 dpi. The pinned
        // replay holds each of its two recorded frames for two playback seconds.
        requireReplay(file.width === 900 && file.height === 600, `expected 900x600 MP4 for ${field}`);
        requireReplay(file.mimeType === "video/mp4" && file.frameCount === 2
          && file.durationS !== null && Number.isFinite(file.durationS) && file.durationS === 4,
        `expected two-frame, four-second H.264 MP4 for ${field}`);
      }
    }
  }

  process.stdout.write(`${JSON.stringify({
    result: "passed",
    fieldCount: FIELDS.length,
    pngCount: proof.files.filter(file => file.kind === "image").length,
    videoCount: proof.files.filter(file => file.kind === "video").length,
    sourceFrameCount: proof.frameCount,
    manifestSha256: proof.manifestSha256,
    mediaSha256: proof.files.map(file => file.sha256).sort(),
  })}\n`);
}

void main().catch((error: unknown) => {
  process.stderr.write(`${JSON.stringify({ result: "failed", reason: sanitizedReason(error) })}\n`);
  process.exitCode = 1;
});
