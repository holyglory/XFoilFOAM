import { analysisContentHash } from "@aerodb/db";
import type { ProgressiveReportArchiveReadIdentity } from "@aerodb/db/progressive-report-archive";

export const ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT =
  "Archived progressive full report read timed out";
export const EXTENDED_PROGRESSIVE_REPORT_READ_TIMEOUT_MS = 30_000;
export const EXTENDED_PROGRESSIVE_REPORT_READ_MIN_ATTEMPTS = 2;
export const LARGE_LOCAL_PROGRESSIVE_REPORT_BYTES = 8 * 1024 ** 2;
export const LARGE_LOCAL_PROGRESSIVE_REPORT_READ_TIMEOUT_MS = 90_000;

export function isLargeLocalWorkerJsonl(identity: {
  sourceKind: string;
  archiveFormat: string;
  objectKey: string;
  executionId: string;
  storedSha256: string;
  reportByteSize: number;
}) {
  return identity.sourceKind === "worker" &&
    identity.archiveFormat === "jsonl" &&
    identity.objectKey.endsWith(
      `/worker/${identity.executionId}/${identity.storedSha256}.jsonl.gz`,
    ) &&
    !identity.objectKey.includes("/remote/") &&
    Number.isSafeInteger(identity.reportByteSize) &&
    identity.reportByteSize >= LARGE_LOCAL_PROGRESSIVE_REPORT_BYTES;
}

type ArchivePinIdentity = Omit<ProgressiveReportArchiveReadIdentity, "signal">;

export type ArchivedProgressiveReportReadTimeoutPin = {
  archiveBundleId: string;
  identity: ArchivePinIdentity;
};

const UUID = "[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}";
const SHA256 = "[a-f0-9]{64}";
const TIMEOUT_PIN = new RegExp(
  `^${ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT} \\[bundle=(${UUID}); archive=(${SHA256}); format=([a-z0-9-]+); storedBytes=([1-9][0-9]*); memberBytes=([1-9][0-9]*)\\]$`,
);

export function parseArchivedProgressiveReportReadTimeout(
  value: unknown,
) {
  if (typeof value !== "string") return null;
  const match = TIMEOUT_PIN.exec(value);
  if (!match) return null;
  const storedByteSize = Number(match[4]);
  const reportByteSize = Number(match[5]);
  if (!Number.isSafeInteger(storedByteSize) || !Number.isSafeInteger(reportByteSize))
    return null;
  return {
    archiveBundleId: match[1]!,
    archiveIdentity: match[2]!,
    archiveFormat: match[3]!,
    storedByteSize,
    reportByteSize,
  };
}

export function progressiveReportReadTimeoutRetryEligible(
  attemptCount: unknown,
  lastError: unknown,
  pin?: ArchivedProgressiveReportReadTimeoutPin,
) {
  if (
    !Number.isSafeInteger(attemptCount) ||
    Number(attemptCount) < EXTENDED_PROGRESSIVE_REPORT_READ_MIN_ATTEMPTS
  )
    return false;
  // Archive delivery stores the reader's exact message without a pin. The
  // evidence selector has a current database pin and must require the richer
  // persisted form so an unscoped timeout cannot authorize its read extension.
  if (lastError === ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT) return pin === undefined;
  const persisted = parseArchivedProgressiveReportReadTimeout(lastError);
  if (!persisted || !pin) return false;
  return (
    persisted.archiveBundleId === pin.archiveBundleId &&
    persisted.archiveIdentity === analysisContentHash(pin.identity) &&
    persisted.archiveFormat === pin.identity.archiveFormat &&
    persisted.storedByteSize === pin.identity.storedByteSize &&
    persisted.reportByteSize === pin.identity.reportByteSize
  );
}
