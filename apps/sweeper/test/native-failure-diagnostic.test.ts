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
      sourcePayloadSha256: string;
      sourceError: { base64: string; byteSize: number; sha256: string };
      projectedError: unknown;
    };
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
});
