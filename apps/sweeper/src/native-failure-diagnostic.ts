import { createHash } from "node:crypto";
import { analysisContentHash } from "@aerodb/db/analysis-target";

export const NATIVE_FAILURE_DIAGNOSTIC_KEY = "native_failure_diagnostic";

/** Display encoding only. The original UTF-8 bytes live beside this projection. */
export function escapeNativeFailureDiagnostic(value: string | null): string | null {
  return value?.replaceAll("\u0000", "\\u0000") ?? null;
}

function originalText(value: string | null) {
  if (value === null) return null;
  const bytes = Buffer.from(value, "utf8");
  // Refuse a lossy UTF-8 conversion, including an unpaired surrogate.
  if (bytes.toString("utf8") !== value)
    throw new Error("Native failure diagnostic is not lossless UTF-8");
  return {
    encoding: "utf8-base64" as const,
    byteSize: bytes.length,
    sha256: createHash("sha256").update(bytes).digest("hex"),
    base64: bytes.toString("base64"),
  };
}

/** Called only after native ownership is established. Never normalize a signed
 * report or the caller's solver point. This explicitly marked SQL projection
 * can reconstruct and authenticate the complete original evidence payload.
 * The ordinary custody digest still covers the stored representation; the
 * source hash is never a substitute for that digest or an acceptance gate. */
export function nativeFailureEvidencePayload<T extends { error: string | null }>(
  original: T,
  projectedError: string | null,
): T & { native_failure_diagnostic: unknown } {
  if (Object.hasOwn(original, NATIVE_FAILURE_DIAGNOSTIC_KEY))
    throw new Error("Native failure diagnostic encoding collides with solver evidence");
  return {
    ...original,
    error: escapeNativeFailureDiagnostic(original.error),
    native_failure_diagnostic: {
      version: 1,
      sourcePayloadSha256: analysisContentHash(original),
      sourceError: originalText(original.error),
      projectedError: originalText(projectedError),
    },
  };
}
