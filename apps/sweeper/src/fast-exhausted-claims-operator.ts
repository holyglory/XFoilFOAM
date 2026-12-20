import type { Storage } from "@google-cloud/storage";
import type { DB } from "@aerodb/db/client";
import { settleProgressiveFastExhaustedClaims,validateFastExhaustedClaimsInput,type FastExhaustedClaimsInput } from "@aerodb/db/progressive-fast-exhausted-claims";
import { assertProgressiveStorageEvidenceRecoveryHost } from "@aerodb/db/progressive-storage-recovery-scope";
import { installProgressiveReportArchiveReader,withProgressiveReportReadSignal } from "@aerodb/db/progressive-report-reader";
import { ProgressiveReportArchiveStore } from "./progressive-report-archive-store";
import { AttemptEvidenceStore } from "./attempt-evidence-store";

export const FAST_EXHAUSTED_CLAIMS_OPERATOR_MS = 5 * 60_000;

/** Dedicated, finite HUB operator process. Never import the sweeper daemon.
 * Both production stores use the existing HUB workload identity and bucket.
 * Storage injection is the SDK seam used by local archive transport fixtures;
 * the command has no alternate-reader, credentials, URL or unverified fallback. */
export async function settleFastExhaustedClaimsFromHub(db: DB,input: FastExhaustedClaimsInput,
  options: { signal?: AbortSignal; storage?: Storage } = {}) {
  validateFastExhaustedClaimsInput(input);
  await assertProgressiveStorageEvidenceRecoveryHost(db);
  const bucket = process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim();
  if (!bucket) throw new Error("Existing HUB evidence bucket is required");
  const signal = options.signal
    ? AbortSignal.any([options.signal,AbortSignal.timeout(FAST_EXHAUSTED_CLAIMS_OPERATOR_MS)])
    : AbortSignal.timeout(FAST_EXHAUSTED_CLAIMS_OPERATOR_MS);
  signal.throwIfAborted();
  const reports = new ProgressiveReportArchiveStore(bucket,undefined,options.storage);
  const attempts = new AttemptEvidenceStore(options.storage);
  const combine = (inner?: AbortSignal) => inner ? AbortSignal.any([signal,inner]) : signal;
  installProgressiveReportArchiveReader({
    read: (identity) => {
      if (identity.sourceKind!=="remote")
        throw new Error("HUB operator report archive is outside its configured source");
      return reports.read({ ...identity,signal:combine(identity.signal) });
    },
    visitRemoteJsonl: (identity,owner,visit,readSignal) => {
      if (identity.sourceKind!=="remote")
        throw new Error("HUB operator report archive is outside its configured source");
      return reports.visitRemoteJsonl(identity,owner,visit,combine(readSignal));
    },
  });
  let pending: ReturnType<typeof settleProgressiveFastExhaustedClaims> | undefined;
  try {
    return await withProgressiveReportReadSignal(signal,() => {
      pending = settleProgressiveFastExhaustedClaims(db,input,{
        signal,attemptReader:{ read: (identity,readSignal) => {
          if (identity.bucket!==bucket) throw new Error("HUB operator attempt archive is outside its configured source");
          return attempts.read(identity,combine(readSignal));
        } },
      });
      return pending;
    });
  } finally {
    // An abort must not leave the transaction running after its adapters are
    // removed. SQL retains its existing 20s statement/3s lock bounds; the DB
    // proof also checks cancellation before and after the atomic update.
    if (pending) await pending.catch(() => undefined);
    installProgressiveReportArchiveReader(null);
  }
}
