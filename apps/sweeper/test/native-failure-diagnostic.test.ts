import { createHash } from "node:crypto";
import { describe, expect, it } from "vitest";
import { analysisContentHash } from "@aerodb/db/analysis-target";
import {
  escapeNativeFailureDiagnostic,
  nativeFailureEvidencePayload,
} from "../src/native-failure-diagnostic";

// The reversible codec is intentionally isolated here; the native database
// ingestion/replay journey lives in campaign-profile-enrollment.test.ts.
describe("native failure diagnostic forensic encoding", () => {
  it("keeps exact original UTF-8 bytes distinct from literal escape sequences", () => {
    const error = "MPI: \\u0000 literal, \u0000 actual, λ 🛩\n\u0000";
    const original = Object.freeze({
      error, cl: null, cd: null, cm: null,
      aoa_deg: -5, failure_disposition: "infrastructure",
      evidence_artifacts: Object.freeze([]),
    });
    const projected = nativeFailureEvidencePayload(original, error);
    const forensic = projected.native_failure_diagnostic as {
      version: number;
      sourcePayloadSha256: string;
      sourceError: { base64: string; byteSize: number; sha256: string };
      projectedError: unknown;
    };
    expect(forensic.version).toBe(1);
    const bytes = Buffer.from(forensic.sourceError.base64, "base64");
    expect(bytes.equals(Buffer.from(error, "utf8"))).toBe(true);
    expect(forensic.sourceError.byteSize).toBe(bytes.length);
    expect(forensic.sourceError.sha256).toBe(createHash("sha256").update(bytes).digest("hex"));
    expect(forensic.projectedError).toEqual(forensic.sourceError);
    const { native_failure_diagnostic: _, ...payload } = projected;
    expect(analysisContentHash({ ...payload, error: bytes.toString("utf8") })).toBe(forensic.sourcePayloadSha256);
    expect(forensic.sourcePayloadSha256).toBe(analysisContentHash(original));
    expect(projected.error).toBe(escapeNativeFailureDiagnostic(error));
    expect(projected.error).not.toContain("\u0000");
    expect(original.error).toBe(error);
    expect(projected.failure_disposition).toBe(original.failure_disposition);
    expect(projected.evidence_artifacts).toBe(original.evidence_artifacts);
    expect(nativeFailureEvidencePayload(original, error)).toEqual(projected);
  });

  it("does not sanitize identifiers, scientific fields, or artifact metadata", () => {
    const source = { error: "failure\u0000", case_slug: "unsafe\u0000path", cl: 0.125,
      evidence_artifacts: [{ metadata: { diagnostic: "raw\u0000" } }] };
    const projected = nativeFailureEvidencePayload(source, source.error);
    expect(projected.case_slug).toBe(source.case_slug);
    expect(projected.cl).toBe(source.cl);
    expect(projected.evidence_artifacts).toBe(source.evidence_artifacts);
  });

  it("refuses producer-key collisions and lossy string conversions", () => {
    expect(() => nativeFailureEvidencePayload({ error: "bad\u0000", native_failure_diagnostic: {} }, null))
      .toThrow("collides");
    expect(() => nativeFailureEvidencePayload({ error: "bad\u0000\ud800" }, null))
      .toThrow("lossless UTF-8");
  });

  it("uses v2 for warning NULs and reconstructs the mixed raw payload by position", () => {
    const nul = String.fromCharCode(0);
    const literalEscape = `${String.fromCharCode(92)}u0000`;
    const error = `native error ${nul} repeated ${nul} ${literalEscape}`;
    const warnings = [
      "ordinary warning",
      `literal ${literalEscape} remains literal`,
      "another ordinary warning",
      `native warning ${nul} repeated ${nul} ${literalEscape}`,
      "trailing warning",
    ];
    const original = Object.freeze({
      error,
      quality_warnings: Object.freeze(warnings),
      cl: null,
      cd: null,
      cm: null,
      failure_disposition: "infrastructure",
    });
    const projected = nativeFailureEvidencePayload(original, error) as typeof original & {
      native_failure_diagnostic: {
        version: number;
        sourcePayloadSha256: string;
        sourceError: { base64: string; sha256: string; byteSize: number };
        sourceQualityWarnings: Array<{
          index: number;
          source: { base64: string; sha256: string; byteSize: number };
          projected: { base64: string; sha256: string; byteSize: number };
        }>;
      };
    };
    const forensic = projected.native_failure_diagnostic;
    expect(forensic.version).toBe(2);
    expect(projected.error).toBe(escapeNativeFailureDiagnostic(error));
    expect(projected.quality_warnings).toEqual(
      warnings.map((warning) => escapeNativeFailureDiagnostic(warning)),
    );
    expect(forensic.sourceQualityWarnings.map((entry) => entry.index)).toEqual([3]);
    const sourceErrorBytes = Buffer.from(forensic.sourceError.base64, "base64");
    expect(sourceErrorBytes.toString("utf8")).toBe(error);
    expect(forensic.sourceError.byteSize).toBe(sourceErrorBytes.length);
    expect(forensic.sourceError.sha256).toBe(
      createHash("sha256").update(sourceErrorBytes).digest("hex"),
    );
    const reconstructedWarnings = projected.quality_warnings!.map((warning, index) => {
      const source = forensic.sourceQualityWarnings.find((entry) => entry.index === index);
      return source
        ? Buffer.from(source.source.base64, "base64").toString("utf8")
        : warning;
    });
    expect(reconstructedWarnings).toEqual(warnings);
    const sourceBytes = Buffer.from(forensic.sourceQualityWarnings[0]!.source.base64, "base64");
    expect(sourceBytes.toString("utf8")).toBe(warnings[3]);
    expect(forensic.sourceQualityWarnings[0]!.source.byteSize).toBe(sourceBytes.length);
    expect(forensic.sourceQualityWarnings[0]!.source.sha256).toBe(
      createHash("sha256").update(sourceBytes).digest("hex"),
    );
    expect(Buffer.from(forensic.sourceQualityWarnings[0]!.projected.base64, "base64").toString("utf8"))
      .toBe(warnings[3]!.replaceAll(nul, literalEscape));
    const { native_failure_diagnostic: _, ...stored } = projected;
    expect(analysisContentHash({
      ...stored,
      error: sourceErrorBytes.toString("utf8"),
      quality_warnings: reconstructedWarnings,
    })).toBe(
      forensic.sourcePayloadSha256,
    );
    expect(original.error).toBe(error);
    expect(original.quality_warnings).toEqual(warnings);
  });

  it("preserves warning-only native failures with the same v2 source proof", () => {
    const nul = String.fromCharCode(0);
    const warning = `warning-only ${nul} ${nul}`;
    const original = { error: null, quality_warnings: ["plain", warning] };
    const projected = nativeFailureEvidencePayload(original, null) as typeof original & {
      native_failure_diagnostic: {
        version: number;
        sourceError: null;
        projectedError: null;
        sourcePayloadSha256: string;
        sourceQualityWarnings: Array<{ index: number; source: { base64: string } }>;
      };
    };
    const forensic = projected.native_failure_diagnostic;
    expect(forensic.version).toBe(2);
    expect(forensic.sourceError).toBeNull();
    expect(forensic.projectedError).toBeNull();
    expect(projected.quality_warnings).toEqual(["plain", escapeNativeFailureDiagnostic(warning)]);
    expect(forensic.sourceQualityWarnings.map((entry) => entry.index)).toEqual([1]);
    expect(Buffer.from(forensic.sourceQualityWarnings[0]!.source.base64, "base64").toString("utf8"))
      .toBe(warning);
    const { native_failure_diagnostic: _, ...stored } = projected;
    expect(analysisContentHash({ ...stored, quality_warnings: original.quality_warnings })).toBe(
      forensic.sourcePayloadSha256,
    );
  });
});
