import { sql } from "drizzle-orm";
import { analysisContentHash } from "./analysis-target";
import type { DB } from "./client";
import { tryProgressiveAdmissionLock } from "./progressive-admission-lock";
import {
  advanceProgressiveGenerationCohorts,
  effectiveProgressiveStageSql,
  initializeProgressiveGenerationCohorts,
  progressiveTargetMachSql,
  SUBSONIC_THROUGH_PRECISE_POLICY,
} from "./progressive-execution-policy";

export const FAST_PASS_POLICY = "steady-fast-passes-v1";
export type FastPassPolicyScope = {
  campaignId: string;
  epochId: string;
  planRevisionId: string;
};

const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;

/** Bind the approval to sealed membership, not moving execution counters.
 * Replaying the same approval cannot reopen work a second time. */
async function fastPassPolicy(db: DB, scope: FastPassPolicyScope, approval?: string) {
  const { campaignId, epochId, planRevisionId } = scope;
  if (Object.keys(scope).sort().join() !== "campaignId,epochId,planRevisionId" ||
      ![campaignId, epochId, planRevisionId].every(v => typeof v === "string" && uuid.test(v)))
    throw Error("Exact current FAST campaign, plan and epoch required");
  return db.transaction(async raw => {
    const tx = raw as unknown as DB;
    await tx.execute(sql`SET LOCAL lock_timeout='3s'`);
    await tx.execute(sql`SET LOCAL statement_timeout='30s'`);
    if (!await tryProgressiveAdmissionLock(tx)) throw Error("Progressive admission busy");
    const [epoch] = await tx.execute(sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`);
    if (epoch?.id !== epochId) throw Error("FAST activation epoch is no longer current");
    const [campaign] = await tx.execute(sql`
      SELECT id,status FROM sim_campaigns WHERE id=${campaignId}::uuid
        AND current_plan_revision_id=${planRevisionId}::uuid AND status IN ('active','attention','paused','completed')
      FOR UPDATE`);
    if (!campaign) throw Error("No matching current campaign plan");
    const [request] = await tx.execute(sql`SELECT requested_version,processed_version,error FROM progressive_scope_requests
      WHERE campaign_id=${campaignId}::uuid FOR UPDATE NOWAIT`);
    if (request && (request.requested_version !== request.processed_version || request.error !== null))
      throw Error("Resolve outstanding campaign scope before FAST activation");
    const generations = await tx.execute(sql`SELECT id,scope_signature,benchmark_only,retained_benchmark_campaign_id
      FROM progressive_generations WHERE campaign_id=${campaignId}::uuid AND epoch_id=${epochId}::uuid
        AND plan_revision_id=${planRevisionId}::uuid AND status<>'cancelled' ORDER BY id FOR UPDATE`);
    if (!generations.length || generations.some(g => g.benchmark_only !== false || g.retained_benchmark_campaign_id !== null))
      throw Error("FAST activation requires an ordinary current generation set");

    const mach = progressiveTargetMachSql(sql`target.physical`);
    const members = sql`SELECT g.id AS generation_id,t.target_id,w.id AS work_id,cardinality(t.angles) AS required,
        ${mach} AS mach, t.angles, w.state, w.lease_token, w.lease_owner, w.lease_until
      FROM progressive_generations g JOIN progressive_generation_targets t ON t.generation_id=g.id
      JOIN polar_analysis_targets target ON target.id=t.target_id
      LEFT JOIN progressive_work w ON w.generation_id=g.id AND w.target_id=t.target_id AND w.stage=2
      WHERE g.campaign_id=${campaignId}::uuid AND g.epoch_id=${epochId}::uuid AND g.plan_revision_id=${planRevisionId}::uuid
        AND g.status<>'cancelled' AND NOT g.benchmark_only AND g.retained_benchmark_campaign_id IS NULL`;
    const [inventory] = await tx.execute(sql`WITH members AS (${members})
      SELECT count(*)::int AS targets,count(DISTINCT generation_id)::int AS generations,
        sum(required)::text AS angles, count(*) FILTER (WHERE mach>=1)::int AS high,
        bool_and(work_id IS NOT NULL AND required>0 AND mach IS NOT NULL AND mach>=0
          AND mach<'Infinity'::double precision AND (state='leased' OR
            (lease_token IS NULL AND lease_owner IS NULL AND lease_until IS NULL))) AS valid,
        encode(sha256(convert_to(string_agg(
          encode(sha256(convert_to(jsonb_build_array(generation_id,target_id,work_id,mach,angles)::text,'UTF8')),'hex'),
          chr(10) ORDER BY generation_id,target_id COLLATE "C"),'UTF8')),'hex') AS signature
      FROM members`);
    if (inventory?.valid !== true || inventory.generations !== generations.length)
      throw Error("Missing FAST work or incomplete sealed grid");
    const review = {
      policy: FAST_PASS_POLICY, cohortPolicy: SUBSONIC_THROUGH_PRECISE_POLICY,
      campaignId, epochId, planRevisionId,
      generations: generations.map(g => ({ id: String(g.id), signature: String(g.scope_signature) })),
      targetSha256: String(inventory.signature), targets: Number(inventory.targets),
      highTargets: Number(inventory.high), angles: Number(inventory.angles),
    };
    const reviewSha256 = analysisContentHash(review);
    const [existing] = await tx.execute(sql`SELECT policy FROM campaign_fast_pass_policies
      WHERE campaign_id=${campaignId}::uuid FOR UPDATE`);
    const [cohort] = await tx.execute(sql`SELECT policy FROM campaign_progressive_execution_policies
      WHERE campaign_id=${campaignId}::uuid FOR UPDATE`);
    if ((existing && (existing.policy !== FAST_PASS_POLICY || !cohort)) ||
        (cohort && cohort.policy !== SUBSONIC_THROUGH_PRECISE_POLICY))
      throw Error("Missing or unknown existing FAST cohort policy");
    if (approval === undefined) return { review, reviewSha256, active: !!existing, activated: false };
    if (approval !== reviewSha256) throw Error("Reviewed FAST campaign scope changed");
    if (existing) return { review, reviewSha256, active: true, activated: false };

    if (!cohort) await tx.execute(sql`INSERT INTO campaign_progressive_execution_policies(campaign_id,policy)
      VALUES (${campaignId}::uuid,${SUBSONIC_THROUGH_PRECISE_POLICY})`);
    await tx.execute(sql`INSERT INTO campaign_fast_pass_policies(campaign_id,policy,activated_at)
      VALUES (${campaignId}::uuid,${FAST_PASS_POLICY},clock_timestamp())`);
    const [seed] = await tx.execute(sql`WITH members AS (${members}), seeded AS (
      INSERT INTO progressive_fast_pass_targets AS page(work_id,campaign_id,generation_id,target_id,high,required)
      SELECT work_id,${campaignId}::uuid,generation_id,target_id,mach>=1,required FROM members
      ON CONFLICT(work_id) DO UPDATE SET dirty=true,ready_ids='{}'::uuid[],checked_at=NULL
        WHERE (page.campaign_id,page.generation_id,page.target_id,page.high,page.required)
          =(excluded.campaign_id,excluded.generation_id,excluded.target_id,excluded.high,excluded.required)
      RETURNING work_id
    ) SELECT count(*)::int AS seeded FROM seeded`);
    if (seed?.seeded !== review.targets) throw Error("FAST target ownership differs from the sealed plan");

    // Legacy completion/gaps can describe just two anchors or adaptive deferral.
    // Reopen scheduling metadata only. Prior decisions, issued leases, all units
    // and their execution/evidence identities remain exactly where they were.
    await tx.execute(sql`UPDATE progressive_work w SET state='pending',completed_at=NULL,error=NULL
      FROM progressive_fast_pass_targets p JOIN progressive_generations g ON g.id=p.generation_id
      WHERE p.work_id=w.id AND w.generation_id=g.id AND w.target_id=p.target_id AND w.stage=2
        AND g.campaign_id=${campaignId}::uuid AND g.epoch_id=${epochId}::uuid
        AND g.plan_revision_id=${planRevisionId}::uuid AND g.status<>'cancelled'
        AND w.state IN ('complete','gap') AND w.lease_token IS NULL AND w.lease_owner IS NULL AND w.lease_until IS NULL`);
    await tx.execute(sql`UPDATE progressive_generations SET status='active',completed_at=NULL
      WHERE campaign_id=${campaignId}::uuid AND epoch_id=${epochId}::uuid AND plan_revision_id=${planRevisionId}::uuid
        AND status IN ('attention','complete')`);
    for (const generation of generations) {
      await initializeProgressiveGenerationCohorts(tx, String(generation.id));
      if (!await advanceProgressiveGenerationCohorts(tx, String(generation.id)))
        throw Error("FAST activation requires speed cohorts");
    }
    // Recounting may put a formerly precise cohort back into FAST. The
    // effective stage used by progress/ingestion must still accept issued work.
    const [lost] = await tx.execute(sql`SELECT 1 FROM progressive_generations generation
      JOIN progressive_work work ON work.generation_id=generation.id
      WHERE generation.campaign_id=${campaignId}::uuid AND generation.epoch_id=${epochId}::uuid
        AND generation.plan_revision_id=${planRevisionId}::uuid AND generation.status<>'cancelled'
        AND (work.state='leased' OR EXISTS (SELECT FROM progressive_cfd_units unit
          WHERE unit.work_id=work.id AND unit.state='leased'))
        AND (generation.status<>'active' OR work.stage IS DISTINCT FROM ${effectiveProgressiveStageSql()})
      LIMIT 1`);
    if (lost) throw Error("FAST activation would invalidate issued work");
    await tx.execute(sql`UPDATE sim_campaigns SET status='active',"completedAt"=NULL,"updatedAt"=clock_timestamp()
      WHERE id=${campaignId}::uuid AND status='completed'`);
    await tx.execute(sql`SELECT pg_notify('progressive_work_changed','')`);
    return { review, reviewSha256, active: true, activated: true };
  });
}

export function previewFastPassPolicy(db: DB, scope: FastPassPolicyScope) {
  return fastPassPolicy(db, scope);
}

export async function activateFastPassPolicy(db: DB, scope: FastPassPolicyScope, reviewSha256: string) {
  if (typeof reviewSha256 !== "string" || !/^[0-9a-f]{64}$/.test(reviewSha256))
    throw Error("FAST activation requires the reviewed scope digest");
  return fastPassPolicy(db, scope, reviewSha256);
}
