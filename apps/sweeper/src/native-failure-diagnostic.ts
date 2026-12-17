import { createHash } from "node:crypto";
import { analysisContentHash } from "@aerodb/db/analysis-target";

export const NATIVE_FAILURE_DIAGNOSTIC_KEY = "native_failure_diagnostic";

/** Display encoding only. The original UTF-8 bytes live beside this projection. */
export function escapeNativeFailureDiagnostic(value: string): string;
export function escapeNativeFailureDiagnostic(value: null): null;
export function escapeNativeFailureDiagnostic(value: string | null): string | null;
export function escapeNativeFailureDiagnostic(value: string | null): string | null {
  return value?.replaceAll("\u0000", "\\u0000") ?? null;
}

export function escapeNativeFailureDiagnosticWarnings(
  values: readonly string[] | null | undefined,
): string[] | null | undefined {
  return values?.map((value) => escapeNativeFailureDiagnostic(value));
}

type OriginalText = {
  encoding: "utf8-base64";
  byteSize: number;
  sha256: string;
  base64: string;
};

function originalText(value: string | null): OriginalText | null {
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
  const sourceQualityWarnings = (original as T & {
    quality_warnings?: readonly string[] | null;
  }).quality_warnings;
  const qualityWarningNulPositions = (sourceQualityWarnings ?? []).flatMap(
    (warning, index) => (warning.includes("\u0000") ? [index] : []),
  );
  const hasQualityWarningNul = qualityWarningNulPositions.length > 0;
  const diagnostic = {
    version: hasQualityWarningNul ? 2 : 1,
    sourcePayloadSha256: analysisContentHash(original),
    sourceError: originalText(original.error),
    projectedError: originalText(projectedError),
    ...(hasQualityWarningNul
      ? {
          sourceQualityWarnings: qualityWarningNulPositions.map((index) => {
            const source = sourceQualityWarnings![index]!;
            const projected = escapeNativeFailureDiagnostic(source);
            return {
              index,
              source: originalText(source)!,
              projected: originalText(projected)!,
            };
          }),
        }
      : {}),
  };
  return {
    ...original,
    error: escapeNativeFailureDiagnostic(original.error),
    ...(hasQualityWarningNul
      ? {
          quality_warnings: sourceQualityWarnings!.map((warning) =>
            escapeNativeFailureDiagnostic(warning),
          ),
        }
      : {}),
    native_failure_diagnostic: diagnostic,
  };
}
