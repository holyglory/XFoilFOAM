import { canonicalAnalysisJson } from "@aerodb/db/analysis-target";
import { canonicalReportJson, parseReportJson } from "@aerodb/db/progressive-report-archive";

export type RetainedContourErrorCode = "inventory-conflict" | "png-invalid" | "private-storage-conflict";

/** Messages are authored static text, safe for the operator receipt. Never
 * wrap an upstream error message, payload, URL, path, connection or credential. */
export class RetainedContourOperatorError extends Error {
  constructor(readonly code: RetainedContourErrorCode, message: string) {
    super(message);
    this.name = "RetainedContourOperatorError";
  }
}

/** Operator documents cannot hide duplicate keys or round original metadata
 * numbers before those values become part of the import's CAS signature. */
export function parseRetainedContourOperatorJson(text: string): unknown {
  try {
    const exact = parseReportJson(text);
    const decoded: unknown = JSON.parse(text);
    if (canonicalReportJson(exact) !== canonicalReportJson(parseReportJson(canonicalAnalysisJson(decoded))))
      throw new Error("number round trip differs");
    return decoded;
  } catch {
    throw new RetainedContourOperatorError("inventory-conflict", "Operator JSON has duplicate keys, invalid JSON or metadata numbers that cannot be represented exactly");
  }
}
