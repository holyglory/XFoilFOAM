import { type DB, lockPrecalcCells } from "@aerodb/db";
import { sql } from "drizzle-orm";
import {
  progressiveRetryClaimSql,
  type ProgressiveResultClaimUnit,
} from "./progressive-result-claim";

/** Drizzle transaction clients expose the same insert builder but deliberately
 * omit `transaction` itself. Claiming needs execute; the top-level client is
 * wrapped so the advisory lock and ownership recheck cover the mutation.
 * top-level client and an already-open transaction without lying about nested
 * transaction support. */
type ClaimClient = Pick<DB, "execute"> & Partial<Pick<DB, "transaction">>;

async function claimAoasInTransaction(
  tx: Pick<DB, "execute">,
  airfoilId: string,
  bcId: string,
  presetRevisionId: string,
  aoas: number[],
  simJobId: string,
  progressiveUnits?: ProgressiveResultClaimUnit[],
): Promise<number[]> {
  // Keep the first occurrence and caller order, as the sequential claim did.
  // A bulk ON CONFLICT cannot update the same natural point twice.
  const angles = [...new Set(aoas)];
  if (!angles.length) return [];
  const units = new Map<number, ProgressiveResultClaimUnit>();
  for (const unit of progressiveUnits ?? [])
    if (!units.has(unit.alpha)) units.set(unit.alpha, unit);
  await lockPrecalcCells(
    tx,
    angles.map((aoaDeg) => ({
      airfoilId,
      revisionId: presetRevisionId,
      aoaDeg,
    })),
  );
  const progressiveRetry = units.size
    ? sql`EXISTS (
        SELECT 1 FROM requested retry_unit
        WHERE retry_unit.aoa_deg = results.aoa_deg
          AND ${progressiveRetryClaimSql(
            {
              id: sql`retry_unit.unit_id`,
              alpha: sql`retry_unit.aoa_deg`,
              token: sql`retry_unit.token`,
            },
            simJobId,
          )}
      )`
    : sql`false`;
  // Keep the advisory-lock statement separate: after a wait, this write must
  // take a fresh snapshot of committed promises and PRECALC ownership. Batch
  // only the writes so a busy JS event loop cannot pause between every AoA
  // while the caller still owns the campaign row.
  const rows = (await tx.execute(sql`
      WITH requested(aoa_deg, unit_id, token) AS MATERIALIZED (
        VALUES ${sql.join(
          angles.map((aoa) => {
            const unit = units.get(aoa);
            return sql`(${aoa}::double precision, ${unit?.id ?? null}::uuid, ${unit?.token ?? null}::uuid)`;
          }),
          sql`, `,
        )}
      )
      INSERT INTO results (
        airfoil_id, bc_id, simulation_preset_revision_id, aoa_deg,
        status, source, sim_job_id
      )
      SELECT ${airfoilId}::uuid, ${bcId}::uuid, ${presetRevisionId}::uuid,
             requested.aoa_deg, 'queued', 'queued', ${simJobId}::uuid
      FROM requested
      WHERE NOT EXISTS (
        SELECT 1 FROM sim_precalc_obligations obligation
        WHERE obligation.airfoil_id = ${airfoilId}
          AND obligation.revision_id = ${presetRevisionId}
          AND obligation.aoa_deg = requested.aoa_deg
      )
        AND NOT EXISTS (
          SELECT 1
          FROM sync_sweep_promise_points promised_point
          JOIN sync_sweep_promises promise
            ON promise.id = promised_point.promise_id
          WHERE promised_point.airfoil_id = ${airfoilId}::uuid
            AND promised_point.simulation_preset_revision_id =
              ${presetRevisionId}::uuid
            AND promised_point.aoa_deg = requested.aoa_deg
            AND promised_point.status = 'active'
            AND promise.status = 'active'
            AND promise."expiresAt" > now()
            AND promised_point.promise_id::text IS DISTINCT FROM (
              SELECT job.request_payload ->> 'syncPromiseId'
              FROM sim_jobs job
              WHERE job.id = ${simJobId}::uuid
            )
        )
      ORDER BY requested.aoa_deg
      ON CONFLICT (airfoil_id, simulation_preset_revision_id, aoa_deg)
      DO UPDATE SET
        status = 'queued', source = 'queued', sim_job_id = ${simJobId}::uuid,
        error = NULL, "updatedAt" = now()
      WHERE ((results.status IN ('pending', 'stale')
        AND results.regime IS DISTINCT FROM 'urans'
        AND COALESCE(results.fidelity::text, '') NOT LIKE 'urans%') OR ${progressiveRetry})
        AND NOT EXISTS (
          SELECT 1 FROM sim_precalc_obligations obligation
          WHERE obligation.airfoil_id = results.airfoil_id
            AND obligation.revision_id = results.simulation_preset_revision_id
            AND obligation.aoa_deg = results.aoa_deg
        )
        AND NOT EXISTS (
          SELECT 1
          FROM sync_sweep_promise_points promised_point
          JOIN sync_sweep_promises promise
            ON promise.id = promised_point.promise_id
          WHERE promised_point.airfoil_id = results.airfoil_id
            AND promised_point.simulation_preset_revision_id =
              results.simulation_preset_revision_id
            AND promised_point.aoa_deg = results.aoa_deg
            AND promised_point.status = 'active'
            AND promise.status = 'active'
            AND promise."expiresAt" > now()
            AND promised_point.promise_id::text IS DISTINCT FROM (
              SELECT job.request_payload ->> 'syncPromiseId'
              FROM sim_jobs job
              WHERE job.id = ${simJobId}::uuid
            )
        )
        AND NOT EXISTS (
          SELECT 1 FROM sim_result_submit_retries submit_retry
          WHERE submit_retry.result_id = results.id
            AND submit_retry.state = 'retry_wait'
            AND submit_retry.next_attempt_at > now()
        )
      RETURNING aoa_deg
    `)) as unknown as Array<{ aoa_deg: number }>;
  const claimed = new Set(rows.map((row) => row.aoa_deg));
  return angles.filter((aoa) => claimed.has(aoa));
}

/**
 * Claim AoA points for a job before submitting. A fresh insert always claims;
 * an existing row is claimed only if pending/stale (the ON CONFLICT WHERE
 * guard) — rows already queued/running/done/failed are left in place until an
 * admin explicitly requeues failed evidence back to pending.
 * Returns the AoAs actually claimed.
 */
export async function claimAoas(
  db: ClaimClient,
  airfoilId: string,
  bcId: string,
  presetRevisionId: string,
  aoas: number[],
  simJobId: string,
  progressiveUnits?: ProgressiveResultClaimUnit[],
): Promise<number[]> {
  if (typeof db.transaction === "function") {
    return db.transaction((tx) =>
      claimAoasInTransaction(
        tx,
        airfoilId,
        bcId,
        presetRevisionId,
        aoas,
        simJobId,
        progressiveUnits,
      ),
    );
  }
  return claimAoasInTransaction(
    db,
    airfoilId,
    bcId,
    presetRevisionId,
    aoas,
    simJobId,
    progressiveUnits,
  );
}
