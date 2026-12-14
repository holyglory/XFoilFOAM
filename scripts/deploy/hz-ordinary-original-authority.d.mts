import type { ReadableStream } from "node:stream/web";
import type { DB } from "../../packages/db/src/client";
import type { registeredWorkerArchiveOwner } from "../../packages/db/src/registered-worker-archive-owner";
import type {
  ProgressiveEvidenceCustodyReceipt,
  signProgressiveEvidenceCustodyReceipt,
} from "../../packages/db/src/progressive-evidence-custody";

type Owner = Awaited<ReturnType<typeof registeredWorkerArchiveOwner>>;
type Archive = Omit<ProgressiveEvidenceCustodyReceipt["remote"], "zstdLevel"> & {
  uploadId: string;
  sourceSolverId: string;
  sourceJobId: string;
  sourceInstanceId: string;
  sourceResultAttemptId: string;
  sourceResultId: string;
  canonicalResultId: string;
  canonicalResultAttemptId: string;
  engineCaseSlug: string;
  evidenceBase: string;
  memberSetSha256: string;
};
type CanonicalSetup = { revisionId: string; signatureHash: string; snapshotSha256: string };
type Selection = { version: 1; nonce: string; ordinaryArchive: Archive;
  kind?: "legacy-checkpoint-live-request-v1"; canonicalSetup?: CanonicalSetup };
type Facts = {
  solverId: string;
  sourceInstanceId: string;
  sourceJobId: string;
  resultAttemptId: string;
  caseSlug: string;
  evidenceBase: string;
  aoaDeg: number;
  setupRevisionId: string;
  canonicalSetup: CanonicalSetup;
  setupSnapshotSha256: string;
  assignmentSignature: string;
  request: Owner["envelope"]["request"];
  requestSha256: string;
  signedReceipt: ReturnType<typeof signProgressiveEvidenceCustodyReceipt>;
  remote: ProgressiveEvidenceCustodyReceipt["remote"];
  stoppedSequence: number;
  stoppedReportSignature: string;
};

export function validateSelection(request: Selection): Archive;
export function ordinarySetupMapping(local: {
  simulation_preset_revision_id: string; setup_preset_id: string; setup_signature: string;
  setup_snapshot: Record<string, any>;
}, canonical: { id: string; signatureHash: string; snapshot: Record<string, any> },
  expected?: CanonicalSetup): { canonicalSetup: CanonicalSetup; setupSnapshotSha256: string };
export function ordinaryAuthority(db: DB, request: Selection, signal?: AbortSignal): Promise<{ facts: Facts; owner: Owner }>;
export function withOrdinarySource<T>(
  db: DB,
  request: Selection,
  perform: (facts: Facts, current: () => Promise<Facts>, download: () => Promise<ReadableStream<Uint8Array>>) => Promise<T>,
): Promise<T>;
export function peer(): Promise<void>;
