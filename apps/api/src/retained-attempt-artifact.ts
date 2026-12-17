import type { DB } from "@aerodb/db/client";
import { analysisContentHash } from "@aerodb/db/analysis-target";
import { readBoundProgressiveRawArchive } from "@aerodb/db/progressive-evidence-custody";
import { readProgressiveRemoteEvidenceReceipt } from "@aerodb/db/progressive-remote-evidence-receipts";
import { registeredRemoteSolvers } from "@aerodb/db/schema";
import { and, eq, isNotNull, isNull } from "drizzle-orm";
import { Readable, addAbortSignal } from "node:stream";
import { mediaStore } from "./media-store";
import { fetchBoundBrokeredEvidenceArchive } from "./remote-evidence-broker";
import { ReportArchiveBrokerError, stageBrokerArchive } from "./report-archive-broker";
import { retainedAttemptArtifactOwner, RetainedAttemptContourReadError } from "./retained-attempt-contour-reader";

/** Private adapter over existing storage custody. It never renders, imports,
 * publishes, renews work, or delegates to a public media/report endpoint.
 * security-assumptions.md requires original identity/provenance and server-only
 * credentials; stageBrokerArchive authenticates the complete bytes on disk,
 * with bounded streaming memory, before the route can send a successful body. */
export async function readRetainedAttemptArtifact(
  db: DB,
  resultId: string,
  artifactId: string,
  signal: AbortSignal,
) {
  let staged: Awaited<ReturnType<typeof stageBrokerArchive>> | undefined;
  try {
    const owner = await retainedAttemptArtifactOwner(db, resultId, artifactId);
    if (!owner) return null;
    const { artifact, inventory } = owner, scope = inventory.scope;
    if (!/^[a-f0-9]{64}$/.test(artifact.sha256) || !Number.isSafeInteger(artifact.byteSize) || artifact.byteSize < 0 ||
        !/^[a-z0-9!#$&^_.+-]+\/[a-z0-9!#$&^_.+-]+$/.test(artifact.mimeType))
      throw new RetainedAttemptContourReadError(409, "Retained artifact byte identity is inconsistent");
    const receipt = await readProgressiveRemoteEvidenceReceipt(db, scope.delivery);
    if (!receipt || receipt.storageOnly !== true || analysisContentHash(receipt) !== analysisContentHash(scope.receipt))
      throw new RetainedAttemptContourReadError(409, "Retained artifact source receipt is inconsistent");
    const custody = await readBoundProgressiveRawArchive(db, scope.delivery, receipt, scope.custody.brokeredUploadId, (manifest) => {
      if (manifest.manifestSha256 !== scope.sourceManifest.sha256 || manifest.manifestByteSize !== scope.sourceManifest.byteSize)
        throw new RetainedAttemptContourReadError(409, "Retained artifact manifest identity is inconsistent");
    });
    if (analysisContentHash({ ...scope.custody, ...custody }) !== analysisContentHash(scope.custody))
      throw new RetainedAttemptContourReadError(409, "Retained artifact custody is inconsistent");
    const [solver] = await db.select().from(registeredRemoteSolvers).where(and(
      eq(registeredRemoteSolvers.id, scope.delivery.solverId),
      eq(registeredRemoteSolvers.instanceId, scope.sourceInstanceId),
      isNull(registeredRemoteSolvers.revokedAt), isNotNull(registeredRemoteSolvers.authTokenHash),
    )).limit(1);
    if (!solver)
      throw new RetainedAttemptContourReadError(409, "Retained artifact source authority is unavailable");

    signal.throwIfAborted();
    let source: Readable;
    let expectedCrc: string | undefined;
    if (artifact.id === custody.canonical.artifactId) {
      // The broker authenticates the engine request and pins the original GCS
      // generation. A local-first media lookup cannot read this object key.
      const archive = await fetchBoundBrokeredEvidenceArchive(db, solver, scope.custody.brokeredUploadId);
      source = Readable.fromWeb(archive.body);
      if (archive.size !== artifact.byteSize || archive.storedSha256 !== artifact.sha256 ||
          archive.mimeType !== artifact.mimeType || archive.generation !== custody.remote.generation) {
        source.destroy();
        throw new RetainedAttemptContourReadError(502, "Retained artifact storage identity verification failed");
      }
      expectedCrc = custody.remote.crc32c;
    } else {
      // Imported manifest/force/log files and preserved legacy bundles remain
      // their original stored artifacts. Never substitute the canonical bundle
      // or a report projection for their exact bytes.
      if (!/^[A-Za-z0-9_./-]+$/.test(artifact.storageKey) ||
          artifact.storageKey.split("/").some(part => !part || part === "." || part === ".."))
        throw new RetainedAttemptContourReadError(409, "Retained artifact storage identity is inconsistent");
      const stored = await mediaStore.stream(artifact.storageKey);
      source = stored.stream instanceof Readable ? stored.stream : Readable.from(stored.stream);
      if (stored.size !== artifact.byteSize) {
        source.destroy();
        throw new RetainedAttemptContourReadError(502, "Retained artifact storage identity verification failed");
      }
    }
    staged = await stageBrokerArchive(addAbortSignal(signal, source), artifact, expectedCrc, artifact.byteSize, signal);
    const current = await retainedAttemptArtifactOwner(db, resultId, artifactId);
    if (!current || analysisContentHash(current) !== analysisContentHash(owner))
      throw new RetainedAttemptContourReadError(409, "Retained artifact owner changed during the read");
    signal.throwIfAborted();
    return { ...staged, mimeType: artifact.mimeType, byteSize: artifact.byteSize, sha256: artifact.sha256,
      filename: `${artifact.kind}-${artifact.id}${artifact.mimeType === "application/zstd" ? ".tar.zst" :
        artifact.mimeType === "application/gzip" ? ".gz" : artifact.mimeType === "application/json" ? ".json" : ""}` };
  } catch (error) {
    await staged?.remove();
    if (error instanceof RetainedAttemptContourReadError) throw error;
    if (error instanceof ReportArchiveBrokerError)
      throw new RetainedAttemptContourReadError(502, "Retained artifact failed complete byte verification");
    // Provider/SQL errors can contain private paths, buckets and credentials.
    throw new RetainedAttemptContourReadError(503, "The exact retained artifact is unavailable or inconsistent");
  }
}
