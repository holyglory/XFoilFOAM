import { limitSettledReportCandidates } from "./hz-settled-report-bounds";
import {
  checkHzTransferFence,
  withActiveHzTransfer,
} from "./hz-attempt-transfer-fence";
import { pathToFileURL } from "node:url";
import { sql } from "drizzle-orm";
import type { DB } from "@aerodb/db/client";
import { HistoryOperationError } from "@aerodb/core/point-history-protocol";
import { getAttemptEvidenceArchive } from "@aerodb/db/attempt-evidence-catalog";
import { attemptRpc, exactId, packedBytes } from "./hz-attempt-wire";
import type { ConfirmTrace } from "./hz-attempt-confirmation";
export { attemptRpc } from "./hz-attempt-wire";

export async function attemptWorkerOperation(db: DB, r: Record<string, any>, trace?: ConfirmTrace) {
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver")
    throw Error("Unexpected worker role");
  // Load the scientific consumers only on the worker. Each request receives
  // its own database client, including reads on a reused SSH process.
  const {
    attemptPage,
    workerAttemptLimiter,
    commitHzAttempt,
    confirmHzAttempt,
    verifyHzOutboxReplay,
    hzScience,
    prepareHzEnvelope,
    restoreHzAttempt,
    stageHzEnvelope,
    settledOwnerRetry,
  } = await import("./hz-attempt-custody");
  const owner = r.owner && {
    instance: exactId(r.owner.instance),
    solver: exactId(r.owner.solver),
  };
  if (
    r.requireTransfers === true &&
    ["pending", "prepare", "page", "stage", "canonical-candidates", "canonical-bind", "registered-state"].includes(r.operation)
  )
    await checkHzTransferFence(db, owner);
  switch (r.operation) {
    case "bound": {
      const [row] =
        await db.execute(sql`SELECT s.instance_id::text AS instance,s.remote_solver_registered_id::text AS solver,1 AS transfer_fence_protocol,
    to_regprocedure('attempt_evidence_hz_retained_limiter(uuid,uuid)') IS NOT NULL AS retained_contract,
    1 AS pending_cursor_protocol, 1 AS registered_roster_protocol,
    EXISTS(SELECT FROM pg_attribute WHERE attrelid=to_regclass('attempt_evidence_storage_policy') AND attname='canonical_history_subtrees_enabled' AND NOT attisdropped)
      AS canonical_subtrees,
    to_regprocedure('attempt_evidence_hz_settled_limiter(uuid,uuid)') IS NOT NULL AS settled_receipt_contract,
    (SELECT a.id::text FROM result_attempts a ORDER BY a.id DESC LIMIT 1) AS high FROM sync_api_settings s
    WHERE s.id=1 AND s.remote_solver_registered_id IS NOT NULL AND s.upstream_base_url IS NOT NULL AND to_regprocedure('attempt_evidence_hz_limiter(uuid,uuid)') IS NOT NULL`);
      if (!row) throw Error("Worker contract unavailable");
      return row;
    }
    case "registered-state": {
      if (!owner || !r.requireTransfers || !r.settled) throw new HistoryOperationError("registered_scope","denied");
      const { registeredAttemptStates } = await import("./hz-attempt-registered-roster");
      return registeredAttemptStates(db, r.pins, owner.instance);
    }
    case "one": {
      const [row] = await db.execute(
        sql`SELECT a.id,${workerAttemptLimiter(sql`a.id`, r.retained === true, r.settled === true)} AS limiter,a.evidence_archive_id AS archive,pg_column_size(a.evidence_payload) AS stored,octet_length(a.evidence_payload::text)-octet_length(attempt_evidence_compact(a.evidence_payload)::text) AS logical FROM result_attempts a WHERE a.id=${exactId(r.attemptId)}::uuid`,
      );
      if (!row) throw Error("Missing attempt");
      return r.settled === true
        ? (await limitSettledReportCandidates(db, [row]))[0]
        : row;
    }
    case "page": {
      let canonical = false;
      if (r.settled === true && r.canonicalFields === true) {
        const [p]=await db.execute(sql`SELECT canonical_history_subtrees_enabled AS enabled FROM attempt_evidence_storage_policy WHERE id=1`);
        canonical=p?.enabled===true || await (await import("@aerodb/db/result-history-subtrees")).pendingCanonicalSubtrees(db);
      }
      return attemptPage(db,r.after,r.high,r.limit,r.retained === true,r.settled === true,canonical);
    }
    case "canonical-candidates": {
      const {canonicalSubtreeCandidates} = await import("@aerodb/db/result-history-subtrees");
      return canonicalSubtreeCandidates(db,exactId(r.attemptId));
    }
    case "canonical-bind": {
      const {bindWorkerCanonicalField} = await import("./canonical-result-history");
      const {originalPacked} = await import("./hz-attempt-originals");
      return bindWorkerCanonicalField(db,r.candidate,{...r.identity,verifiedAt:new Date(r.identity.verifiedAt)},originalPacked(r.packed),owner);
    }
    case "canonical-confirm": {
      const {confirmCanonicalSubtree} = await import("@aerodb/db/result-history-subtrees");
      return {confirmed:await withActiveHzTransfer(db,owner,tx=>confirmCanonicalSubtree(tx,r.proof))};
    }
    case "canonical-restore": {
      const {restoreCanonicalSubtree} = await import("@aerodb/db/result-history-subtrees");
      return {restored:await restoreCanonicalSubtree(db,r.proof)};
    }
    case "status": {
      const [row] =
        await db.execute(sql`SELECT count(*)::int AS archived,count(*) FILTER(WHERE e.app_readback_at IS NULL)::int AS pending,
        count(*) FILTER(WHERE e.app_readback_at IS NOT NULL)::int AS confirmed,coalesce(sum(e.source_stored_bytes-e.result_stored_bytes),0)::text AS "payloadBytesReclaimed",
        coalesce(sum(e.net_value_bytes_saved),0)::text AS "netValueBytesReclaimed",coalesce(sum((p.projection->>'removedLogicalBytes')::bigint),0)::text AS "removedLogicalBytes"
        FROM result_attempts a JOIN attempt_evidence_storage_events e ON e.id=a.evidence_storage_event_id AND e.archive_id=a.evidence_archive_id AND e.result_attempt_id=a.id
        JOIN attempt_evidence_history_projections p ON p.result_attempt_id=a.id AND p.archive_id=e.archive_id
        WHERE e.action='shorten' AND e.completed AND e.verification#>>'{dependencies,verifier}' IN ('server-consumers/hz-worker-steady-rans-v1','server-consumers/hz-retained-original-v2','server-consumers/hz-settled-receipt-v3','server-consumers/hz-closed-undelivered-v1')`);
      return row;
    }
    case "pending": {
      const after = r.afterEvent === undefined ? null : exactId(r.afterEvent);
      return db.execute(sql`SELECT a.id::text AS id,e.id::text AS event FROM attempt_evidence_storage_events e JOIN result_attempts a
        ON a.evidence_storage_event_id=e.id AND a.evidence_archive_id=e.archive_id AND a.id=e.result_attempt_id
  WHERE e.action='shorten' AND e.completed AND e.app_readback_at IS NULL AND e.verification#>>'{dependencies,verifier}' IN ('server-consumers/hz-worker-steady-rans-v1','server-consumers/hz-retained-original-v2','server-consumers/hz-settled-receipt-v3','server-consumers/hz-closed-undelivered-v1')
  ${r.attemptId === undefined ? sql`` : sql`AND a.id=${exactId(r.attemptId)}::uuid`}
  ${after === null ? sql`ORDER BY e.created_at,e.id LIMIT 8` : sql`AND e.id>${after}::uuid ORDER BY e.id LIMIT 1`}`);
    }
    case "prepare": {
      const id = exactId(r.attemptId);
      if (r.retryOwnerProof) {
        if (r.ownerRetryProtocol !== 1) throw new HistoryOperationError("attempt_owner_retry_protocol", "input");
        const retryOwner = await settledOwnerRetry(db, id, exactId(r.retryOwnerProof.direct?.archiveId), r.retryOwnerProof, false);
        if (retryOwner) return { retryOwner };
      }
      return prepareHzEnvelope(db, id, r.retained === true, r.settled === true);
    }
    case "stage": {
      const ar = await stageHzEnvelope(
        db,
        { ...r.identity, verifiedAt: new Date(r.identity.verifiedAt) },
        packedBytes(r.packed),
        owner,
        r.enable === true ? { retained: r.retained === true, settled: r.settled === true } : undefined,
      );
      return { id: ar.id, attemptId: ar.attemptId };
    }
    case "replay":
      return verifyHzOutboxReplay(db, exactId(r.attemptId));
    case "science":
      return hzScience(db, exactId(r.attemptId), exactId(r.archiveId));
    case "commit":
      try {
        return await withActiveHzTransfer(db, owner, (tx) =>
          commitHzAttempt(
            tx,
            exactId(r.attemptId),
            exactId(r.archiveId),
            r.proof,
          ),
        );
      } catch (e) {
        const outer = e as { code?: string; message?: string; cause?: { code?: string; message?: string } };
        const pg = outer?.cause?.code ? outer.cause : outer;
        // withActiveHzTransfer and the native shortening transaction have both
        // rolled back. A size-limit message alone is never a retry witness.
        if (r.ownerRetryProtocol === 1 && pg?.code === "P0001" && pg.message === "Attempt shortening limited: worker-shortening-source-byte-limit") {
          const retryOwner = await settledOwnerRetry(db, exactId(r.attemptId), exactId(r.archiveId), r.proof).catch(() => null);
          if (retryOwner) return { retryOwner };
        }
        if (
          (e as { code?: string }).code === "P0002" ||
          (e as { cause?: { code?: string } }).cause?.code === "P0002"
        )
          return { limited: "insufficient-net-savings" };
        throw e;
      }
    case "confirm":
      if (exactId(r.archiveId) !== r.app?.archiveId) throw Error("Confirmation archive differs");
      await confirmHzAttempt(
        db,
        exactId(r.attemptId),
        exactId(r.eventId),
        r.app,
        owner,
        trace,
        r.confirmOwnerProtocol === 1 && r.requireTransfers === true && !!owner,
      );
      return { confirmed: true };
    case "restore":
      return restoreHzAttempt(
        db,
        exactId(r.attemptId),
        exactId(r.archiveId),
        exactId(r.eventId),
        { ...r.identity, verifiedAt: new Date(r.identity.verifiedAt) },
        packedBytes(r.packed),
        r.pending === true ? "automatic" :
          r.pending === false && r.manualRestore === 1 ? "manual" : "legacy",
      );
    case "catalog":
      return getAttemptEvidenceArchive(db, exactId(r.archiveId));
    default:
      throw Error("Unknown worker operation");
  }
}
export async function attemptHubOperation(r: Record<string, any>) {
  if (
    (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE ?? "hub") !== "hub" ||
    !r.bucket ||
    r.bucket !== process.env.AIRFOILFOAM_EVIDENCE_BUCKET
  )
    throw Error("Unexpected hub role or bucket");
  const { HzAttemptHubStore } = await import("./hz-attempt-hub");
  const canonicalRead = r.operation === "read-canonical-source";
  const store = new HzAttemptHubStore(r.bucket, r.account,fetch,canonicalRead);
  if (r.operation === "put" || canonicalRead || r.attemptReadSession === "hub") {
    const instance = exactId(r.instance),
      solver = exactId(r.solver);
    const { createClient } = await import("@aerodb/db/client");
    const c = createClient({
      max: 1,
      connection: {
        default_transaction_read_only: "on",
        statement_timeout: "5s",
      },
    });
    try {
      const [registration] = await c.db.execute(
        sql`SELECT id FROM registered_remote_solvers WHERE id=${solver}::uuid AND instance_id=${instance} AND revoked_at IS NULL`,
      );
      if (!registration)
        throw new HistoryOperationError("hub_registration", "denied");
    } finally {
      await c.sql.end({ timeout: 1 });
    }
    if (r.operation === "put") return store.put(instance, r.proof, packedBytes(r.packed));
    if (r.identity?.sourceInstance!==instance) throw new HistoryOperationError("canonical_original_owner","denied");
  }
  if (r.operation === "read" || canonicalRead)
    return store.read({
      ...r.identity,
      verifiedAt: new Date(r.identity.verifiedAt),
    });
  throw Error("Unknown hub operation");
}
if (
  process.argv[1] &&
  import.meta.url === pathToFileURL(process.argv[1]).href
) {
  await attemptRpc(async (r, trace) => {
    if (["put", "read","read-canonical-source"].includes(r.operation)) return attemptHubOperation(r);
    const write = ["stage", "commit", "confirm", "restore", "replay","canonical-bind","canonical-confirm","canonical-restore"].includes(
      r.operation,
    );
    const { createClient } = await import("@aerodb/db/client");
    const client = createClient({
      max: 1,
      connection: {
        default_transaction_read_only: write ? "off" : "on",
        statement_timeout: "20s",
        lock_timeout: "1s",
        idle_in_transaction_session_timeout: "5s",
      },
    });
    try {
      if (["prepare","science","replay","confirm"].includes(r.operation)) {
        const { installProgressiveReportArchiveReader } =
          await import("@aerodb/db/progressive-report-reader");
        const { readStoredWorkerArchiveText } =
          await import("./report-archive-broker-client");
        installProgressiveReportArchiveReader({
          read: (identity, connection) =>
            readStoredWorkerArchiveText(connection, identity),
        });
      }
      return await attemptWorkerOperation(client.db, r, trace);
    } finally {
      await client.sql.end({ timeout: 1 });
    }
  }, process.env.AIRFOILFOAM_DEPLOYMENT_ROLE === "remote-solver" ? "worker" : "hub");
}
