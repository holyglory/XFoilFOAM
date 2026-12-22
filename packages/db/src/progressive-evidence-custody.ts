import { createHmac, timingSafeEqual } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import type { DB } from "./client";
import {
  solverEvidenceArchives,
  solverEvidenceArtifactMembers,
  solverEvidenceArtifacts,
  solverEvidenceBlobs,
  syncBrokeredEvidenceUploads,
} from "./schema";
import {
  readProgressiveRemoteEvidenceReceipt,
  type ProgressiveRemoteEvidenceDelivery,
} from "./progressive-remote-evidence-receipts";
import {
  assertProgressiveReportedManifest,
  ProgressiveRemoteEvidenceConflict,
  resolveProgressiveRemoteEvidence,
} from "./progressive-remote-evidence";
import { hasFastFiniteDHoldProof, hasFastRhoTailHoldProofV2 } from "../../engine-client/src/fast-wake-hold";
import { fastFiniteDArchivedHoldSql, fastGasSelectorArchivedHoldSql, fastRhoTailArchivedHoldSql, fastWakeArchivedHoldSql } from "./progressive-fast-wake-hold";

export interface ProgressiveEvidenceCustodyReceipt {
  schemaVersion: 1;
  kind: "hub-progressive-evidence-custody";
  source: ProgressiveRemoteEvidenceDelivery;
  brokeredUploadId: string;
  remote: {
    bucket: string;
    objectKey: string;
    generation: string;
    crc32c: string;
    storedSha256: string;
    storedByteSize: number;
    tarSha256: string;
    tarByteSize: number;
    manifestSha256: string;
    manifestByteSize: number;
    zstdLevel: number;
    bundledFileCount: number;
  };
  canonical: {
    resultId: string;
    resultAttemptId: string;
    artifactId: string;
    archiveId: string;
  };
  boundAt: string;
}

function canonicalReceiptJson(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value))
    return `[${value.map(canonicalReceiptJson).join(",")}]`;
  const record = value as Record<string, unknown>;
  return `{${Object.keys(record)
    .sort()
    .map((key) => `${JSON.stringify(key)}:${canonicalReceiptJson(record[key])}`)
    .join(",")}}`;
}

export function signProgressiveEvidenceCustodyReceipt(
  receipt: ProgressiveEvidenceCustodyReceipt,
  solverToken: string,
) {
  if (!solverToken)
    throw new Error("Custody receipt requires the solver credential");
  return {
    receipt,
    receiptHmac: createHmac("sha256", solverToken)
      .update("xfoilfoam-hub-progressive-evidence-custody-v1\n")
      .update(canonicalReceiptJson(receipt))
      .digest("hex"),
  };
}

export function verifyProgressiveEvidenceCustodyReceipt(
  signed: unknown,
  solverToken: string,
  expected: Pick<
    ProgressiveEvidenceCustodyReceipt,
    "source" | "brokeredUploadId" | "remote"
  >,
): ProgressiveEvidenceCustodyReceipt {
  if (!signed || typeof signed !== "object")
    throw new Error("Missing progressive archive custody receipt");
  const { receipt, receiptHmac } = signed as ReturnType<
    typeof signProgressiveEvidenceCustodyReceipt
  >;
  const uuid =
    /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
  if (
    !receipt ||
    receipt.schemaVersion !== 1 ||
    receipt.kind !== "hub-progressive-evidence-custody" ||
    canonicalReceiptJson(receipt.source) !==
      canonicalReceiptJson(expected.source) ||
    receipt.brokeredUploadId !== expected.brokeredUploadId ||
    canonicalReceiptJson(receipt.remote) !==
      canonicalReceiptJson(expected.remote) ||
    !receipt.canonical ||
    ![
      receipt.canonical.resultId,
      receipt.canonical.resultAttemptId,
      receipt.canonical.artifactId,
      receipt.canonical.archiveId,
    ].every((value) => typeof value === "string" && uuid.test(value)) ||
    typeof receipt.boundAt !== "string" ||
    !Number.isFinite(Date.parse(receipt.boundAt)) ||
    typeof receiptHmac !== "string" ||
    !/^[a-f0-9]{64}$/.test(receiptHmac)
  )
    throw new Error(
      "Progressive archive custody receipt does not match the exact delivery",
    );
  const actual = signProgressiveEvidenceCustodyReceipt(
    receipt,
    solverToken,
  ).receiptHmac;
  if (
    !timingSafeEqual(
      Buffer.from(actual, "hex"),
      Buffer.from(receiptHmac, "hex"),
    )
  )
    throw new Error("Progressive archive custody receipt signature is invalid");
  return receipt;
}

export async function readProgressiveEvidenceCustodyReceipt(
  db: DB,
  source: ProgressiveRemoteEvidenceDelivery,
  brokeredUploadId: string,
): Promise<ProgressiveEvidenceCustodyReceipt> {
  const retained = await readProgressiveRemoteEvidenceReceipt(db, source);
  if (!retained)
    throw new Error(
      "Archive custody requires the exact retained source attempt",
    );
  const raw = await readBoundProgressiveRawArchive(
    db,
    source,
    retained,
    brokeredUploadId,
    async (manifest, archiveId) => {
      const reported = await resolveProgressiveRemoteEvidence(db, source);
      if (!reported)
        throw new Error("Archive custody source report is unavailable");
      await assertBoundReportedManifest(db, reported, manifest, retained.resultAttemptId, archiveId);
    },
  );
  return {
    schemaVersion: 1,
    kind: "hub-progressive-evidence-custody",
    source,
    brokeredUploadId,
    ...raw,
  };
}

/** A signed file list can agree with the guard yet disagree with the actual
 * manifest. Check the broker's independently verified members before either
 * a fresh receipt or a retained-point replay can authorize publication. */
export async function assertBoundReportedManifest(
  db: DB,
  source: Parameters<typeof assertProgressiveReportedManifest>[0],
  manifest: Parameters<typeof assertProgressiveReportedManifest>[1],
  attemptId: string,
  archiveId: string,
) {
  assertProgressiveReportedManifest(source, manifest);
  const wake = Object.hasOwn(source.point, "fast_wake_hold_guard");
  const rho = Object.hasOwn(source.point, "fast_rho_tail_hold_guard");
  const gas = Object.hasOwn(source.point, "fast_gas_selector_hold_guard");
  const finite = Object.hasOwn(source.point, "fast_finite_d_hold_guard");
  if (!wake && !rho && !gas && !finite) return;
  const key = finite ? "fast_finite_d_hold_guard" : gas ? "fast_gas_selector_hold_guard" : rho ? "fast_rho_tail_hold_guard" : "fast_wake_hold_guard";
  const guard = source.point[key];
  if (!guard || [wake,rho,gas,finite].filter(Boolean).length!==1)
    throw new ProgressiveRemoteEvidenceConflict("Missing or ambiguous FAST pilot hold guard");
  const compact = rho && guard.version === 2;
  if (compact && !hasFastRhoTailHoldProofV2(source.point))
    throw new ProgressiveRemoteEvidenceConflict("Incomplete compact FAST rho tail hold guard");
  if (finite && !hasFastFiniteDHoldProof(source.point))
    throw new ProgressiveRemoteEvidenceConflict("Incomplete FAST finite D hold guard");
  const archived = finite ? fastFiniteDArchivedHoldSql : gas ? fastGasSelectorArchivedHoldSql : rho ? fastRhoTailArchivedHoldSql : fastWakeArchivedHoldSql;
  const [verified] = await db.execute(sql`
    SELECT 1 FROM result_attempts raw WHERE raw.id=${attemptId}::uuid
      AND raw.evidence_payload->${key}::text=${JSON.stringify(guard)}::jsonb
      ${compact || finite ? sql`AND raw.evidence_payload->'evidence_artifacts'=${JSON.stringify(source.point.evidence_artifacts)}::jsonb
        AND raw.evidence_payload->'n_cells'=to_jsonb(${source.point.n_cells}::bigint)
        AND raw.aoa_deg=${source.point.aoa_deg} AND raw.engine_case_slug=${source.point.case_slug}
        AND EXISTS (SELECT FROM progressive_remote_dispatches owner JOIN sim_jobs job ON job.id=owner.sim_job_id
          WHERE owner.sim_job_id=raw.sim_job_id AND owner.envelope->'request'=job.request_payload->'engineRequest'
            AND owner.envelope->'scope'=job.request_payload->'progressive'
            AND ${finite ? sql`owner.envelope#>'{request,solver,fast_finite_d_version}'='1'::jsonb
              AND owner.envelope#>'{request,aoa,angles}'='[0]'::jsonb AND owner.envelope#>'{request,speeds}'='[166]'::jsonb`
              : sql`owner.envelope#>'{request,solver,fast_rho_tail_version}'='2'::jsonb
              AND owner.envelope#>'{request,speeds}'='[90]'::jsonb`}
            AND owner.envelope#>'{request,mesh,target_y_plus}'='40'::jsonb)` : sql``}
      AND ${archived(sql`raw`, archiveId)}`);
  if (!verified)
    throw new ProgressiveRemoteEvidenceConflict(
      `FAST ${finite ? "finite D" : gas ? "gas selector" : rho ? "rho tail" : "wake"} hold guard differs from the verified archive members`,
    );
}

/** Existing immutable raw bindings only. This does not issue a source
 * receipt or sign a transport acknowledgement. Callers prove the manifest
 * against their separately authenticated original point. */
export async function readBoundProgressiveRawArchive(
  db: DB,
  source: ProgressiveRemoteEvidenceDelivery,
  retained: { resultId: string; resultAttemptId: string },
  brokeredUploadId: string,
  checkManifest: (manifest: {
    manifestSha256: string;
    manifestByteSize: number;
  }, archiveId: string) => void | Promise<void>,
): Promise<
  Pick<ProgressiveEvidenceCustodyReceipt, "remote" | "canonical" | "boundAt">
> {
  const [stored] = await db
    .select({
      upload: syncBrokeredEvidenceUploads,
      archive: solverEvidenceArchives,
      blob: solverEvidenceBlobs,
      artifact: solverEvidenceArtifacts,
    })
    .from(syncBrokeredEvidenceUploads)
    .innerJoin(
      solverEvidenceArchives,
      and(
        eq(
          solverEvidenceArchives.resultId,
          syncBrokeredEvidenceUploads.canonicalResultId,
        ),
        eq(
          solverEvidenceArchives.resultAttemptId,
          syncBrokeredEvidenceUploads.canonicalResultAttemptId,
        ),
        eq(
          solverEvidenceArchives.sourceArtifactId,
          syncBrokeredEvidenceUploads.canonicalArtifactId,
        ),
        eq(solverEvidenceArchives.state, "current"),
      ),
    )
    .innerJoin(
      solverEvidenceBlobs,
      eq(solverEvidenceBlobs.id, solverEvidenceArchives.blobId),
    )
    .innerJoin(
      solverEvidenceArtifacts,
      eq(solverEvidenceArtifacts.id, solverEvidenceArchives.sourceArtifactId),
    )
    .where(eq(syncBrokeredEvidenceUploads.id, brokeredUploadId));
  if (!stored)
    throw new Error("Archive custody requires a complete registered archive");
  const { upload, archive, blob, artifact } = stored;
  if (
    upload.state !== "bound" ||
    !upload.boundAt ||
    !upload.verifiedAt ||
    !upload.generation ||
    !upload.crc32c ||
    upload.solverId !== source.solverId ||
    upload.promiseId !== source.promiseId ||
    upload.engineJobId !== source.engineJobId ||
    upload.engineCaseSlug !== source.engineCaseSlug ||
    upload.aoaDeg !== source.aoaDeg ||
    upload.remoteResultId !== source.remoteResultId ||
    upload.remoteResultAttemptId !== source.remoteResultAttemptId ||
    upload.canonicalResultId !== retained.resultId ||
    upload.canonicalResultAttemptId !== retained.resultAttemptId ||
    blob.backend !== "gcs" ||
    blob.compression !== "zstd" ||
    blob.mimeType !== "application/zstd" ||
    !blob.verifiedAt ||
    blob.bucket !== upload.bucket ||
    blob.objectKey !== upload.objectKey ||
    blob.generation !== upload.generation ||
    blob.sha256 !== upload.storedSha256 ||
    blob.byteSize !== upload.storedByteSize ||
    blob.crc32c !== upload.crc32c ||
    blob.uncompressedTarSha256 !== upload.tarSha256 ||
    blob.uncompressedTarByteSize !== upload.tarByteSize ||
    artifact.kind !== "engine_bundle" ||
    artifact.storageKey !== upload.objectKey ||
    artifact.mimeType !== "application/zstd" ||
    artifact.sha256 !== upload.storedSha256 ||
    artifact.byteSize !== upload.storedByteSize
  )
    throw new Error(
      "Archive custody binding differs from its verified source or storage identity",
    );
  await checkManifest({
    manifestSha256: upload.manifestSha256,
    manifestByteSize: upload.manifestByteSize,
  }, archive.id);
  // Read this attempt's artifacts once, and summarize every archive link.
  // A LEFT JOIN keeps missing or foreign-attempt artifacts in the rejection set.
  const [members] = await db.execute<{
    member_count_matches: boolean;
    manifest_count_matches: boolean;
    manifest_matches: boolean;
    members_valid: boolean;
  }>(sql`WITH artifacts AS MATERIALIZED (
    SELECT id,result_id,result_attempt_id,kind,sha256,byte_size
    FROM ${solverEvidenceArtifacts}
    WHERE result_attempt_id=${retained.resultAttemptId}
  ) SELECT count(*)=${upload.bundledFileCount + 1} AS member_count_matches,
    count(*) FILTER (WHERE m.member_path='evidence_manifest.json')=1 AS manifest_count_matches,
    count(*) FILTER (WHERE m.member_path='evidence_manifest.json'
      AND a.kind='manifest' AND a.sha256=${upload.manifestSha256}
      AND a.byte_size=${upload.manifestByteSize})=1 AS manifest_matches,
    count(*) FILTER (WHERE a.result_id IS DISTINCT FROM ${retained.resultId}
      OR a.result_attempt_id IS DISTINCT FROM ${retained.resultAttemptId}
      OR a.sha256 IS NULL OR octet_length(a.sha256)<>64
      OR translate(a.sha256,'0123456789abcdefABCDEF','')<>''
      OR a.byte_size IS NULL OR a.byte_size<0
      OR a.byte_size>${Number.MAX_SAFE_INTEGER})=0 AS members_valid
    FROM ${solverEvidenceArtifactMembers} m
    LEFT JOIN artifacts a ON a.id=m.artifact_id
    WHERE m.archive_id=${archive.id}`);
  if (
    !members ||
    members.member_count_matches !== true ||
    members.manifest_count_matches !== true ||
    members.manifest_matches !== true ||
    members.members_valid !== true
  )
    throw new Error(
      "Archive custody requires every authenticated manifest member",
    );
  return {
    remote: {
      bucket: upload.bucket,
      objectKey: upload.objectKey,
      generation: upload.generation,
      crc32c: upload.crc32c,
      storedSha256: upload.storedSha256,
      storedByteSize: upload.storedByteSize,
      tarSha256: upload.tarSha256,
      tarByteSize: upload.tarByteSize,
      manifestSha256: upload.manifestSha256,
      manifestByteSize: upload.manifestByteSize,
      zstdLevel: upload.zstdLevel,
      bundledFileCount: upload.bundledFileCount,
    },
    canonical: {
      resultId: retained.resultId,
      resultAttemptId: retained.resultAttemptId,
      artifactId: artifact.id,
      archiveId: archive.id,
    },
    boundAt: upload.boundAt.toISOString(),
  };
}
