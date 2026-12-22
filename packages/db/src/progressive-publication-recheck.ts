import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { SOURCE_GEOMETRY_POLICY_VERSION } from "./progressive-evidence-geometry";

export const PUBLICATION_RECHECK_CHANNEL = "progressive_publication_changed";
const MAX_MEMBERS = 512;

/** Reprove only durable revoked selections. This never changes a fit pointer,
 * fit allowance, immutable model or scientific result. Empty work stays on the
 * due index; held and obsolete selections leave the queue permanently. */
export async function recheckProgressivePublications(
  db: DB,
  options: { limit?: number; modelIds?: readonly string[] } = {},
) {
  const limit = options.limit ?? 16;
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > 16 ||
      (options.modelIds && (!options.modelIds.length || options.modelIds.length > 16 ||
        options.modelIds.some(id => !/^[0-9a-f]{64}$/.test(id)))))
    throw new Error("Publication recheck requires 1–16 exact models");
  const scope = options.modelIds
    ? sql`AND model_id=ANY(${sql.param([...options.modelIds])}::text[])` : sql``;
  const candidates = await db.execute<{ model_id: string }>(sql`
    SELECT model_id FROM progressive_publication_rechecks
    WHERE not_before IS NOT NULL AND not_before<=statement_timestamp() ${scope}
    ORDER BY not_before,model_id LIMIT ${limit}`);
  const report = { checked: 0, allowed: 0, held: 0, deferred: 0, discarded: 0, members: 0 };
  let contended = false;
  for (const candidate of candidates) {
    const outcome = await db.transaction(async connection => {
      const tx = connection as unknown as DB;
      if (!("rollback" in db)) {
        await tx.execute(sql`SET LOCAL statement_timeout='5s'`);
        await tx.execute(sql`SET LOCAL lock_timeout='100ms'`);
      }
      const [queued] = await tx.execute<{
        model_id: string; prediction_id: string; epoch_id: string; source_version: number; failures: number;
      }>(sql`SELECT model_id,prediction_id,epoch_id,source_version,failures
        FROM progressive_publication_rechecks WHERE model_id=${candidate.model_id}
          AND not_before<=statement_timestamp() FOR UPDATE SKIP LOCKED`);
      if (!queued) return { kind: "skipped" as const, members: 0 };
      const selection = sql`
        FROM progressive_polar_fit_work f
        JOIN neuralfoil_predictions p ON p.id=f.prediction_id
        JOIN calculation_epochs e ON e.id=p.epoch_id AND e.current
        JOIN progressive_polar_models m ON m.id=f.model_id AND m.prediction_id=p.id
        JOIN progressive_polar_geometry_verifications g ON g.model_id=m.id
          AND g.policy_version=${SOURCE_GEOMETRY_POLICY_VERSION} AND g.source_geometry_compatible
        WHERE f.prediction_id=${queued.prediction_id} AND p.epoch_id=${queued.epoch_id}::uuid
          AND f.source_version=${queued.source_version} AND f.state='ready' AND f.model_id=${queued.model_id}
          AND f.lease_owner IS NULL AND f.lease_token IS NULL AND f.lease_until IS NULL
          AND NOT EXISTS (SELECT FROM sync_api_settings WHERE remote_solver_enabled)
          AND p.id=(SELECT l.id FROM neuralfoil_predictions l
            WHERE l.target_id=p.target_id AND l.epoch_id=p.epoch_id ORDER BY l.created_at DESC,l.id LIMIT 1)`;
      const [selected] = await tx.execute<{ members: number }>(sql`
        SELECT (SELECT count(*)::int FROM (SELECT FROM progressive_polar_model_evidence
          WHERE model_id=m.id LIMIT 257) bounded) AS members ${selection}
        FOR SHARE OF f,e SKIP LOCKED`);
      const discard = async () => {
        await tx.execute(sql`DELETE FROM progressive_publication_rechecks WHERE model_id=${queued.model_id}`);
        return { kind: "discarded" as const, members: 0 };
      };
      const defer = async (members = 0) => {
        // Sleep persistently between nonblocking attempts. Only contention
        // retries, at 2/4/8/16/32/60 seconds, with a bounded counter. A long
        // source transaction must not permanently exhaust the repair.
        await tx.execute(sql`UPDATE progressive_publication_rechecks SET failures=least(6,failures+1),
          not_before=clock_timestamp()+least(60,power(2,failures+1)) * interval '1 second'
          WHERE model_id=${queued.model_id}`);
        return { kind: "deferred" as const, members };
      };
      if (!selected) {
        const current = await tx.execute(sql`SELECT 1 ${selection}`);
        return current.length ? defer() : discard();
      }
      if (selected.members > 256) return discard();
      if (report.members + selected.members > MAX_MEMBERS)
        return { kind: "budget" as const, members: 0 };
      const [certificate] = await tx.execute(sql`
        SELECT model_id FROM progressive_model_publications WHERE model_id=${queued.model_id}`);
      if (certificate) return discard();
      // 0282/0284 alone derive the verdict, complete membership, policy hash
      // and fresh dependency fences. A busy proof inserts nothing.
      const [proof] = await tx.execute<{ allowed: boolean }>(sql`
        INSERT INTO progressive_model_publications(model_id) VALUES(${queued.model_id})
        ON CONFLICT DO NOTHING RETURNING allowed`);
      if (!proof) return defer(selected.members);
      return { kind: proof.allowed ? "allowed" as const : "held" as const, members: selected.members };
    });
    if (outcome.kind === "budget") break;
    if (outcome.kind === "skipped") contended = true;
    switch (outcome.kind) {
      case "allowed": case "held": report.checked++; report[outcome.kind]++; break;
      case "deferred": case "discarded": report[outcome.kind]++; break;
    }
    report.members += outcome.members;
  }
  const [next] = await db.execute<{ not_before: string }>(sql`
    SELECT not_before FROM progressive_publication_rechecks WHERE not_before IS NOT NULL ${scope}
    ORDER BY not_before,model_id LIMIT 1`);
  // Another reviewer can hold the due row. Do not repeatedly peek the same
  // locked prefix while its timestamp remains in the past.
  const deadline = next ? new Date(next.not_before) : null;
  const nextAt = deadline && contended && deadline.getTime() <= Date.now()
    ? new Date(Date.now() + 2_000) : deadline;
  return { ...report, nextAt };
}
