import { sql } from "drizzle-orm";
import { FAST_FINITE_D_RECIPE, FAST_GAS_SELECTOR_RECIPE, FAST_GAS_SELECTOR_RECIPE_V2,
  FAST_RHO_TAIL_RECIPE, FAST_RHO_TAIL_RECIPE_V2 } from "../../engine-client/src/fast-rho-tail";
import type { DB } from "./client";
import { parseProgressiveRemoteCapabilities } from "./progressive-remote-capabilities";

/** Ask only this authenticated registration to sample its serving pool. This
 * hint is not a claim, an operator grant, or an execution authorization. */
export async function wantsFastWakeProbe(db: DB, solverId: string, advertised: unknown) {
  if (parseProgressiveRemoteCapabilities(advertised)?.fastWakeGatewayVersion !== 1)
    return false;
  return await wantsPilotProbe(db, solverId, "progressive_fast_wake") ||
    wantsPilotProbe(db, solverId, "progressive_first_wake");
}

export async function wantsFastRhoTailProbe(db: DB, solverId: string, advertised: unknown) {
  return (await requestedRhoTailProbeVersion(db,solverId,advertised)) === 1;
}

// Before opening a window, ask for a fresh observation only for the reviewed
// recipe. Keep the existing single cohort lookup per authenticated heartbeat.
export async function requestedRhoTailProbeVersion(db: DB, solverId: string, advertised: unknown): Promise<1 | 2 | "finite_d" | null> {
  const capabilities = parseProgressiveRemoteCapabilities(advertised);
  if (capabilities?.fastRhoTailGatewayVersion !== 1 && capabilities?.fastFiniteDGatewayVersion!==1) return null;
  if (capabilities.fastRhoTailGatewayVersion===1 && await wantsPilotProbe(db, solverId, "progressive_fast_rho_tail")) return 1;
  const [schema] = await db.execute(sql`SELECT to_regclass('progressive_fast_rho_cohorts') IS NOT NULL AS installed,
    to_regclass('progressive_fast_rho_rollouts') IS NOT NULL AS rollout`);
  if (!schema?.installed) return null;
  const demand = await db.execute(sql`
    WITH pilot_demand AS (
    SELECT DISTINCT c.header->>'recipe' AS recipe FROM progressive_fast_rho_cohorts c WHERE c.solver_id=${solverId}::uuid
      AND c.expires_at>statement_timestamp()
      AND NOT EXISTS (SELECT FROM progressive_fast_rho_cohort_disables d WHERE d.review_sha256=c.review_sha256)
      AND EXISTS (SELECT FROM progressive_fast_rho_cohort_members m WHERE m.review_sha256=c.review_sha256
        AND m.attempt_token IS NULL))
    SELECT recipe FROM pilot_demand
    ${schema.rollout && capabilities.fastRhoRolloutVersion===1 ? sql`
      UNION ALL SELECT DISTINCT r.header->>'recipe' AS recipe FROM progressive_fast_rho_rollouts r
      WHERE r.solver_id=${solverId}::uuid AND r.expires_at>statement_timestamp()
        AND NOT EXISTS (SELECT FROM pilot_demand)
        AND r.header->>'engineBuild'=${capabilities.fastRhoRolloutEngineBuild}
        AND NOT EXISTS (SELECT FROM progressive_fast_rho_rollout_disables d WHERE d.review_sha256=r.review_sha256)
        AND EXISTS (
          SELECT FROM progressive_fast_rho_rollout_members m JOIN progressive_cfd_attempts a ON a.token=m.attempt_token
          LEFT JOIN sim_jobs j ON j.id=a.sim_job_id
          WHERE m.review_sha256=r.review_sha256
          HAVING count(*)<least((r.header->>'maxAttempts')::int,(r.header->>'maxSuccesses')::int)
            OR bool_or(a.outcome='running' AND (a.sim_job_id IS NULL OR (j.status='pending' AND j.engine_job_id IS NULL)))
        )` : sql``}
    LIMIT 2`);
  if (demand.length!==1) return null;
  if (demand[0].recipe===FAST_FINITE_D_RECIPE && capabilities.fastFiniteDGatewayVersion===1) return "finite_d";
  if (capabilities.fastRhoTailGatewayVersion!==1) return null;
  if (demand[0].recipe===FAST_RHO_TAIL_RECIPE) return 1;
  return demand[0].recipe===FAST_RHO_TAIL_RECIPE_V2 && capabilities.fastRhoTailV2GatewayVersion===2 ? 2 : null;
}

export async function wantsFastGasSelectorProbe(db: DB, solverId: string, advertised: unknown) {
  if (parseProgressiveRemoteCapabilities(advertised)?.fastGasSelectorGatewayVersion !== 1)
    return false;
  return wantsPilotProbe(db, solverId, "progressive_fast_gas_selector", FAST_GAS_SELECTOR_RECIPE);
}

export async function wantsFastGasSelectorV2Probe(db: DB, solverId: string, advertised: unknown) {
  if (parseProgressiveRemoteCapabilities(advertised)?.fastGasSelectorV2GatewayVersion !== 2)
    return false;
  return wantsPilotProbe(db, solverId, "progressive_fast_gas_selector", FAST_GAS_SELECTOR_RECIPE_V2);
}

async function wantsPilotProbe(db: DB, solverId: string, prefix: "progressive_first_wake" | "progressive_fast_wake" | "progressive_fast_rho_tail" | "progressive_fast_gas_selector", recipe?: string) {
  // The controller can roll out before the separate pilot migration. A hub
  // without the policy tables must continue serving ordinary heartbeats.
  const [schema] = await db.execute(sql`
    SELECT to_regclass(${prefix + '_policies'}) IS NOT NULL AS installed
  `);
  if (!schema?.installed) return false;
  const [demand] = await db.execute(sql`
    SELECT EXISTS (
      SELECT FROM ${sql.identifier(prefix + "_policies")} policy
      JOIN ${sql.identifier(prefix + "_grants")} permit USING (review_sha256)
      LEFT JOIN ${sql.identifier(prefix + "_claims")} spent USING (unit_id)
      WHERE policy.solver_id = ${solverId}::uuid
        ${recipe ? sql`AND policy.review->>'recipe'=${recipe}` : sql``}
        AND (
        (spent.unit_id IS NULL AND policy.expires_at > clock_timestamp() AND NOT EXISTS (
          SELECT FROM ${sql.identifier(prefix + "_disables")} closed WHERE closed.review_sha256 = policy.review_sha256
        ))
        OR EXISTS (
          -- Disable/expiry closes unused offers. An already issued assignment
          -- still needs fresh readiness until its own first start.
          SELECT FROM progressive_cfd_attempts attempt
          JOIN sim_jobs job ON job.id = attempt.sim_job_id
          JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id = job.id
          WHERE attempt.token = spent.attempt_token AND attempt.unit_id = spent.unit_id
            AND dispatch.solver_id = policy.solver_id AND attempt.outcome = 'running'
            AND attempt.finished_at IS NULL AND job.status = 'pending' AND job.engine_job_id IS NULL
        )
      )
    ) AS requested
  `);
  return demand?.requested === true;
}
