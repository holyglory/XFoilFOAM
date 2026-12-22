import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { CROSSED_WALL_REASON as REASON, POLAR_CLASSIFIER_VERSION } from "@aerodb/core/polar-fit";
import { sql } from "drizzle-orm";
import { analysisContentHash } from "./analysis-target";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "./attempt-evidence-digest";
import { createClient, type DB } from "./client";
import { bindWallArchives, readWallAudit, requireWall, WallRefused, type WallAudit } from "./crossed-wall-proof";
import type { WallInputs } from "./wall-audit-seals";
import { POLAR_COMPATIBILITY_VERSION, resolveRevisionMethodCompatibilityHash } from "./polar-compatibility-cache";
import { acquireProgressiveAdmissionLock } from "./progressive-admission-lock";
import { parseReportJson } from "./progressive-report-archive";
import { reviewedHubProducer } from "./recover-ambiguous-rans-force-generations";

const KIND = "withdraw-verified-crossed-walls-v1";
type Row = Record<string, any>;
type Archive = Awaited<ReturnType<typeof bindWallArchives>>[number];
const hash = (value: unknown) => analysisContentHash(JSON.parse(JSON.stringify(value)));
const unique = (values: string[]) => [...new Set(values)].sort();

// Chunk only the large original evidence payloads. Do not retain flight logs
// or histories in the reviewed plan. All chunks share one database snapshot.
async function owners(db: DB, archives: Archive[], lock: boolean) {
  const sources = new Map<string, Row>();
  // The producer checks these five fields plus the job-level fence. Each
  // token and unit still has to match its own immutable execution below.
  const jobs = new Map<string, Awaited<ReturnType<typeof reviewedHubProducer>>>();
  for (let offset = 0; offset < archives.length; offset += 12) {
    const batch = archives.slice(offset, offset+12);
    const rows = await db.execute<Row>(sql`SELECT raw.id,raw.sim_job_id,raw.engine_job_id,raw.bc_id,raw.regime,
        raw.airfoil_id,raw.simulation_preset_revision_id,raw.status,raw.source,raw.aoa_deg,raw.result_id,
        raw.valid_for_polar,raw.converged,raw.stalled,raw.unsteady,${attemptDigestColumns(sql`raw`)},
        raw.evidence_storage_event_id, ev.evidence_signature,ev.solver_active_seconds,
        a.token,a.outcome,a.finished_at,a.execution_recipe_id,a.active_seconds AS measured,
        u.id AS unit_id,u.purpose,u.state AS unit_state,u.attempts,u.active_seconds,
        u.lease_token,u.lease_owner,u.lease_until,w.id AS work_id,w.stage,w.target_id,w.state AS work_state,
        w.lease_token AS work_token,w.lease_owner AS work_owner,w.lease_until AS work_until,
        g.id AS generation_id,g.epoch_id,g.campaign_id,g.plan_revision_id,g.status AS generation_status,
        c.status AS campaign_status,c.current_plan_revision_id,
        cell.current_result_attempt_id,cell.current_result_interpretation_id,cell.current_canonical_selection_id,
        cell.sim_job_id AS cell_job,cell.status AS cell_status,cell."updatedAt"::text AS cell_version,
        NOT EXISTS (SELECT FROM progressive_cfd_attempts newer WHERE newer.unit_id=u.id
          AND (newer.started_at,newer.token)>(a.started_at,a.token)) AS latest,
        NOT EXISTS (SELECT FROM progressive_cfd_evidence sibling JOIN result_classifications accepted
          ON accepted.result_attempt_id=sibling.result_attempt_id AND accepted.state='accepted'
          WHERE sibling.attempt_token=a.token AND sibling.result_attempt_id<>raw.id) AS only_accepted,
        (raw.evidence_archive_id IS NULL OR EXISTS (SELECT FROM attempt_evidence_history_projections pr
          WHERE pr.result_attempt_id=raw.id AND pr.archive_id=raw.evidence_archive_id AND
            pr.projection->>'compactSha256'=encode(sha256(convert_to(raw.evidence_payload::text,'UTF8')),'hex'))) AS compact_verified
      FROM result_attempts raw JOIN results cell ON cell.id=raw.result_id AND cell.airfoil_id=raw.airfoil_id
        AND cell.simulation_preset_revision_id=raw.simulation_preset_revision_id AND cell.aoa_deg=raw.aoa_deg
      JOIN progressive_cfd_evidence ev ON ev.result_attempt_id=raw.id
      JOIN progressive_cfd_attempts a ON a.token=ev.attempt_token AND a.sim_job_id=raw.sim_job_id
      JOIN progressive_cfd_units u ON u.id=a.unit_id AND u.aoa_deg=raw.aoa_deg
      JOIN progressive_work w ON w.id=u.work_id
      JOIN progressive_generations g ON g.id=w.generation_id AND NOT g.benchmark_only
        AND g.retained_benchmark_campaign_id IS NULL
      JOIN calculation_epochs epoch ON epoch.id=g.epoch_id AND epoch.current
      JOIN sim_campaigns c ON c.id=g.campaign_id
      JOIN progressive_generation_targets scope ON scope.generation_id=g.id AND scope.target_id=w.target_id
        AND raw.aoa_deg=ANY(scope.angles)
      JOIN polar_analysis_targets target ON target.id=w.target_id AND target.airfoil_id=raw.airfoil_id
      WHERE raw.id=ANY(${sql.param(batch.map(p => p.resultAttemptId))}::uuid[])
        AND a.finished_at IS NOT NULL AND a.outcome<>'running' AND octet_length(raw.evidence_payload::text)<=2097152
      ORDER BY raw.id ${lock ? sql`FOR UPDATE OF cell,u,w,g,c FOR SHARE OF raw,ev,a,epoch,scope,target` : sql``}`);
    const byId = new Map(rows.map(r => [r.id, r]));
    requireWall(rows.length === byId.size, "Conflicting receipt owners");
    for (const pin of batch) {
      const row = byId.get(pin.resultAttemptId);
      requireWall(row && row.sim_job_id === pin.simJobId && row.result_id === pin.resultId &&
        row.unit_id === pin.unitId && row.target_id === pin.target && row.stage === pin.stage &&
        row.aoa_deg === pin.alpha && (!pin.order || row.evidence_signature === pin.order.evidenceSignature) &&
        row.compact_verified && matchesOriginalAttemptDigest(row, row.evidence_signature),
      `${pin.study} line ${pin.line}: original evidence or unit ownership changed`);
      const key = hash([row.sim_job_id,row.engine_job_id,row.airfoil_id,row.simulation_preset_revision_id,row.bc_id]);
      const origin = jobs.get(key) ?? await reviewedHubProducer(db, row, lock).catch(() => {
        throw new WallRefused(`${pin.study} line ${pin.line}: could not authenticate stopped producer`);
      });
      jobs.set(key, origin);
      const { repairSafe, ...owner } = origin;
      const { scope } = owner;
      requireWall(scope.generationId === row.generation_id && scope.epochId === row.epoch_id &&
        scope.stage === pin.stage && scope.targetId === pin.target && scope.recipeId === row.execution_recipe_id &&
        scope.units.some(u => u.unitId === row.unit_id && u.token === row.token && u.alpha === pin.alpha) &&
        owner.job.campaign_id === row.campaign_id, `${pin.study} line ${pin.line}: different signed execution`);
      const { evidence_payload, ...compact } = row;
      sources.set(row.id, { ...compact, repairSafe, sourceSignature: hash({ owner, pin, token: row.token,
        execution: row.execution_recipe_id, original: row.evidence_signature, archive: row.evidence_archive_id,
        storage: row.evidence_storage_event_id, generation: row.generation_id, epoch: row.epoch_id,
        campaign: row.campaign_id, plan: row.plan_revision_id, finished: row.finished_at, outcome: row.outcome }) });
    }
  }
  return sources;
}

// A cache refresh may have computed its result before this transaction.
// Follow the refresh lock order (aggregate, revision, result). Fail fast
// instead of waiting for another refresh behind the admission fence.
async function fenceCaches(db: DB, results: string[]) {
  const keys: string[] = [];
  const revisions = await db.execute<{ airfoil: string; revision: string }>(sql`SELECT DISTINCT
      airfoil_id AS airfoil,simulation_preset_revision_id AS revision FROM results
    WHERE id=ANY(${sql.param(results)}::uuid[])`);
  for (const { airfoil, revision } of revisions) {
    const method = await resolveRevisionMethodCompatibilityHash(db, revision);
    if (method) keys.push(`polar-compatibility:${POLAR_COMPATIBILITY_VERSION}:${airfoil}:${method}`);
    keys.push(`polar-revision:${airfoil}:${revision}`);
  }
  const [held] = await db.execute(sql`SELECT bool_and(pg_try_advisory_xact_lock(hashtextextended(key,0))) AS ok
    FROM unnest(${sql.param(unique(keys))}::text[]) AS key`);
  requireWall(held?.ok, "Polar refresh in progress");
}

// An older failed contribution can share a unit and a result with an
// independently accepted later generation. Decide at attempt granularity.
async function inspect(db: DB, audit: WallAudit, lock: boolean) {
  const archives = await bindWallArchives(db, audit.pins, lock);
  const ids = archives.map(a => a.resultAttemptId);
  const results = unique(archives.map(a => a.resultId));
  if (lock) await fenceCaches(db, results);
  const sources = await owners(db, archives, lock);
  const classifications = await db.execute<Row>(sql`SELECT * FROM result_classifications
    WHERE result_attempt_id=ANY(${sql.param(ids)}::uuid[]) OR result_id=ANY(${sql.param(results)}::uuid[])
    ORDER BY id ${lock ? sql`FOR UPDATE` : sql``}`);
  const prior = await db.execute<Row>(sql`SELECT * FROM result_wall_withdrawals
    WHERE result_attempt_id=ANY(${sql.param(ids)}::uuid[]) ORDER BY result_attempt_id
    ${lock ? sql`FOR SHARE` : sql``}`);
  requireWall(!prior.length || prior.length === ids.length, "Partial prior operation or overlapping reviews");
  const proofs = archives.map(pin => {
    const r = sources.get(pin.resultAttemptId)!;
    return { ...pin, attemptToken: String(r.token), evidenceSignature: String(r.evidence_signature),
      generationId: String(r.generation_id), campaignId: String(r.campaign_id), epochId: String(r.epoch_id),
      planRevisionId: String(r.plan_revision_id), sourceSignature: String(r.sourceSignature) };
  });
  const plan = [];
  for (const proof of proofs) {
    const id = proof.resultAttemptId;
    const r = sources.get(id)!;
    const quality = classifications.find(q => q.result_attempt_id === id);
    const projection = classifications.find(q => q.result_id === proof.resultId);
    const selected = r.current_result_attempt_id === id;
    const pair = r.current_result_interpretation_id !== null || r.current_canonical_selection_id !== null;
    const before = prior.find(p => p.result_attempt_id === id);
    if (before) {
      requireWall(before.audit_sha256 === proof.auditSha256 && hash(before.proof) === hash(proof) &&
        !selected && quality?.state === "rejected" && (quality.reasons.includes(REASON) ||
          proof.order && quality.reasons.includes(proof.order.reason)),
      `${proof.study} line ${proof.line}: prior withdrawal no longer matches`);
      continue;
    }
    const fail = `${proof.study} line ${proof.line}: conflicting selected result, classification or active ownership`;
    const aligned = (q: Row) => q.airfoil_id === r.airfoil_id &&
      q.simulation_preset_revision_id === r.simulation_preset_revision_id && q.aoa_deg === r.aoa_deg;
    requireWall((!quality || aligned(quality) && (!quality.result_id || quality.result_id === proof.resultId && selected)) &&
      (!selected || !projection || aligned(projection) && (!projection.result_attempt_id || projection.result_attempt_id === id)), fail);
    if (selected) requireWall(r.cell_job === proof.simJobId && r.cell_status === "done" && r.repairSafe, fail);
    if (pair) {
      const [owner] = await db.execute(sql`SELECT i.id FROM result_interpretations i JOIN result_canonical_selections s
        ON s.result_interpretation_id=i.id AND s.result_attempt_id=i.result_attempt_id AND s.result_id=i.result_id
        WHERE i.id=${r.current_result_interpretation_id}::uuid AND s.id=${r.current_canonical_selection_id}::uuid
          AND i.result_id=${proof.resultId}::uuid AND i.result_attempt_id=${r.current_result_attempt_id}::uuid
        ${lock ? sql`FOR SHARE OF i,s` : sql``}`);
      requireWall(owner, fail);
    }
    const priorOrderHold = !!proof.order && quality?.state === "rejected" &&
      quality.reasons.includes(proof.order.reason) && r.current_result_attempt_id === null && !pair &&
      r.unit_state === "gap" && (!projection || projection.state === "rejected");
    const completed = proof.credited && !priorOrderHold;
    if (proof.credited) {
      requireWall((priorOrderHold || selected && quality?.state === "accepted" && r.unit_state === "complete") &&
        r.cell_job === proof.simJobId && r.repairSafe && r.status === "done" && r.source === "solved" &&
        r.regime === "rans" && r.valid_for_polar && r.converged && !r.stalled && !r.unsteady &&
        r.latest && r.only_accepted && r.outcome === "complete" &&
        r.solver_active_seconds === r.measured && r.active_seconds >= r.measured &&
        !r.lease_token && !r.lease_owner && !r.lease_until && !r.work_token && !r.work_owner && !r.work_until &&
        r.plan_revision_id === r.current_plan_revision_id && ["active","attention","complete"].includes(r.generation_status) &&
        ["active","paused","attention","completed"].includes(r.campaign_status) &&
        (proof.stage === 3 ? r.purpose === "precise" : ["initial","adaptive"].includes(r.purpose)), fail);
    } else {
      requireWall(!(r.unit_state === "complete" && r.latest && r.outcome === "complete" &&
        quality?.state === "accepted" && (selected || proof.stage === 2)), fail);
    }
    plan.push({ ...proof, priorOrderHold, classification: quality?.state ?? null,
      priorReasons: (quality?.reasons ?? []) as string[], priorSelection: r.current_result_attempt_id as string | null,
      clearSelection: selected, gapUnit: completed, workId: String(r.work_id),
      gapWork: completed && r.work_state === "complete", workState: String(r.work_state),
      interpretationId: r.current_result_interpretation_id as string | null,
      selectionId: r.current_canonical_selection_id as string | null });
  }
  const impact = await affectedFits(db, plan.filter(p => !p.priorOrderHold), plan.filter(p => p.clearSelection).map(p => p.resultId), lock);
  const signature = hash({ sources: [...sources.values()], classifications, impact, prior });
  return { prior, proofs, plan, impact, signature };
}

async function affectedFits(db: DB, proofs: { resultAttemptId: string; target: string; epochId: string }[],
  cleared: string[], lock: boolean) {
  const targets = unique(proofs.map(p => p.target));
  requireWall(unique(proofs.map(p => p.epochId)).length <= 1, "Multiple epochs");
  // Include prior-only predictions, absent queue rows, policy-refresh
  // fallbacks and any linked model serving another prediction.
  const predictions = await db.execute<Row>(sql`SELECT p.id,p.target_id FROM neuralfoil_predictions p
    WHERE p.target_id=ANY(${sql.param(targets)}::text[]) AND p.epoch_id=${proofs[0]?.epochId ?? null}::uuid
    ORDER BY p.id LIMIT 2049 ${lock ? sql`FOR SHARE OF p` : sql``}`);
  const direct = predictions.map(v => String(v.id));
  const fits = await db.execute<Row>(sql`WITH affected AS MATERIALIZED (
      SELECT DISTINCT model_id FROM progressive_polar_model_evidence
      WHERE result_attempt_id=ANY(${sql.param(proofs.map(p => p.resultAttemptId))}::uuid[]))
    SELECT f.* FROM progressive_polar_fit_work f
    WHERE f.prediction_id=ANY(${sql.param(direct)}::text[]) OR f.model_id IN (SELECT model_id FROM affected)
       OR f.policy_refresh_model_id IN (SELECT model_id FROM affected)
    ORDER BY f.prediction_id LIMIT 2049 ${lock ? sql`FOR UPDATE OF f` : sql``}`);
  requireWall(fits.length <= 2048 && predictions.length <= 2048, "Unexpected refit fanout");
  const revision = await db.execute<Row>(sql`SELECT f.id FROM polar_fit_sets f
    WHERE f.is_current AND EXISTS (SELECT FROM results r WHERE r.id=ANY(${sql.param(cleared)}::uuid[])
      AND r.simulation_preset_revision_id=f.simulation_preset_revision_id AND r.airfoil_id=f.airfoil_id)
    ORDER BY f.id ${lock ? sql`FOR UPDATE OF f` : sql``}`);
  const compatible = await db.execute<Row>(sql`SELECT f.id FROM polar_compatibility_fit_sets f
    WHERE f.is_current AND EXISTS (SELECT FROM polar_compatibility_fit_members m
      WHERE m.fit_set_id=f.id AND m.result_id=ANY(${sql.param(cleared)}::uuid[]))
    ORDER BY f.id ${lock ? sql`FOR UPDATE OF f` : sql``}`);
  const present = new Set(fits.map(r => r.prediction_id));
  return { targets, missing: direct.filter(id => !present.has(id)),
    refits: fits.map(f => ({ predictionId: String(f.prediction_id), modelId: f.model_id as string | null,
      fallback: f.policy_refresh_model_id as string | null, version: Number(f.source_version), state: String(f.state),
      pin: hash(f) })), revision: revision.map(v => String(v.id)), compatible: compatible.map(v => String(v.id)) };
}
type Inspection = Awaited<ReturnType<typeof inspect>>;
type Manifest = {
  kind: typeof KIND; selection: WallAudit["seal"]; plan: Inspection["plan"];
  fits: Inspection["impact"]; stateSignature: string; signature: string;
};

async function applyReviewed(tx: DB, inspected: Inspection, manifest: Manifest) {
  const { plan, proofs, impact } = inspected;
  const update = plan.filter(p => !p.priorOrderHold);
  const reasons = update.map(p => ({ id: p.resultAttemptId, result: p.clearSelection ? p.resultId : null,
    reasons: p.order ? [REASON,p.order.reason] : [REASON] }));
  const cleared = plan.filter(p => p.clearSelection).map(p => p.resultId);
  const gaps = unique(plan.filter(p => p.gapUnit).map(p => p.unitId));
  const work = unique(plan.filter(p => p.gapWork).map(p => p.workId));
  const recorded = await tx.execute(sql`INSERT INTO result_wall_withdrawals
      (result_attempt_id,result_id,review_signature,audit_sha256,proof)
    SELECT (p->>'resultAttemptId')::uuid,(p->>'resultId')::uuid,${manifest.signature},p->>'auditSha256',p
    FROM jsonb_array_elements(${JSON.stringify(proofs)}::jsonb) p RETURNING result_attempt_id`);
  requireWall(recorded.length === plan.length, "Withdrawal receipt mismatch");
  if (!update.length) return;
  const changes = sql`jsonb_to_recordset(${JSON.stringify(reasons)}::jsonb) AS damage(id uuid,result uuid,reasons text[])`;
  const rejected = await tx.execute(sql`INSERT INTO result_classifications
      (result_attempt_id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,classifier_version,state,reasons)
    SELECT a.id,a.airfoil_id,a.simulation_preset_revision_id,a.aoa_deg,a.regime,${POLAR_CLASSIFIER_VERSION},
      'rejected',damage.reasons FROM result_attempts a JOIN ${changes} ON damage.id=a.id
    ON CONFLICT (result_attempt_id) DO UPDATE SET state='rejected',classifier_version=excluded.classifier_version,
      reasons=result_classifications.reasons || ARRAY(SELECT reason FROM unnest(excluded.reasons) reason
        WHERE NOT reason=ANY(result_classifications.reasons)),"updatedAt"=clock_timestamp()
    RETURNING result_attempt_id`);
  requireWall(rejected.length === update.length, "Missing attempt classification");
  // Only a cell whose current pointer is ours can lose its result-level
  // classification. Never adopt or clear a sibling's projection.
  if (cleared.length) {
    await tx.execute(sql`UPDATE result_classifications q SET state='rejected',classifier_version=${POLAR_CLASSIFIER_VERSION},
        reasons=q.reasons || ARRAY(SELECT reason FROM unnest(damage.reasons) reason WHERE NOT reason=ANY(q.reasons)),
        "updatedAt"=clock_timestamp()
      FROM ${changes} WHERE q.result_id=damage.result AND q.result_attempt_id IS NULL`);
    const removed = await tx.execute(sql`UPDATE results r SET current_result_attempt_id=NULL,
        current_result_interpretation_id=NULL,current_canonical_selection_id=NULL,"updatedAt"=clock_timestamp()
      FROM jsonb_to_recordset(${JSON.stringify(plan.filter(p => p.clearSelection).map(p => ({
        id: p.resultId, attempt: p.resultAttemptId, interpretation: p.interpretationId, selection: p.selectionId,
      })))}::jsonb) AS reviewed(id uuid,attempt uuid,interpretation uuid,selection uuid)
      WHERE r.id=reviewed.id AND r.current_result_attempt_id=reviewed.attempt
        AND r.current_result_interpretation_id IS NOT DISTINCT FROM reviewed.interpretation
        AND r.current_canonical_selection_id IS NOT DISTINCT FROM reviewed.selection RETURNING r.id`);
    requireWall(removed.length === cleared.length, "Result selection CAS failed");
  }
  if (gaps.length) {
    const changed = await tx.execute(sql`UPDATE progressive_cfd_units SET state='gap',
        error=concat_ws(E'\n',nullif(error,''),${REASON}::text)
      WHERE id=ANY(${sql.param(gaps)}::uuid[]) AND state='complete'
        AND lease_owner IS NULL AND lease_token IS NULL AND lease_until IS NULL RETURNING id`);
    requireWall(changed.length === gaps.length, "Unit completion CAS failed");
    if (work.length) {
      const updated = await tx.execute(sql`UPDATE progressive_work SET state='gap',completed_at=NULL,
          error=concat_ws(E'\n',nullif(error,''),${REASON}::text)
        WHERE id=ANY(${sql.param(work)}::uuid[]) AND state='complete'
          AND lease_owner IS NULL AND lease_token IS NULL AND lease_until IS NULL RETURNING id`);
      requireWall(updated.length === work.length, "Work completion CAS failed");
    }
    const affected = plan.filter(p => p.gapUnit);
    await tx.execute(sql`UPDATE progressive_generation_cohorts c SET status='attention',updated_at=clock_timestamp()
      WHERE status='complete' AND EXISTS (SELECT FROM progressive_generation_cohort_targets t
        JOIN progressive_work w ON w.generation_id=t.generation_id AND w.target_id=t.target_id
        WHERE w.id=ANY(${sql.param(unique(affected.map(p => p.workId)))}::uuid[])
          AND c.generation_id=t.generation_id AND c.cohort=t.cohort)`);
    await tx.execute(sql`UPDATE progressive_generations SET status='attention',completed_at=NULL
      WHERE status='complete' AND id=ANY(${sql.param(unique(affected.map(p => p.generationId)))}::uuid[])`);
    await tx.execute(sql`UPDATE sim_campaigns SET status='attention',"completedAt"=NULL,"updatedAt"=clock_timestamp()
      WHERE status='completed' AND id=ANY(${sql.param(unique(affected.map(p => p.campaignId)))}::uuid[])`);
  }
  if (impact.revision.length) await tx.execute(sql`UPDATE polar_fit_sets SET is_current=false
    WHERE id=ANY(${sql.param(impact.revision)}::uuid[]) AND is_current`);
  if (impact.compatible.length) await tx.execute(sql`UPDATE polar_compatibility_fit_sets SET is_current=false
    WHERE id=ANY(${sql.param(impact.compatible)}::uuid[]) AND is_current`);
  // 0113 and 0157 already invalidate direct targets on classification
  // changes. Cover reused inputs, unchanged rejections and absent work too.
  if (impact.missing.length) await tx.execute(sql`INSERT INTO progressive_polar_fit_work(prediction_id)
    SELECT unnest(${sql.param(impact.missing)}::text[])`);
  const refits = impact.refits.map(f => f.predictionId);
  if (refits.length) await tx.execute(sql`UPDATE progressive_polar_fit_work
    SET state='pending',source_version=source_version+1,model_id=NULL,policy_refresh_model_id=NULL,
      policy_refresh_policy_id=NULL,lease_owner=NULL,lease_token=NULL,lease_until=NULL,
      attempts=0,error=NULL,updated_at=clock_timestamp()
    WHERE prediction_id=ANY(${sql.param(refits)}::text[]) AND (state<>'pending' OR model_id IS NOT NULL
      OR policy_refresh_model_id IS NOT NULL OR error IS NOT NULL OR attempts<>0)`);
}

/** One reviewed inventory per transaction, regardless of the number of units. */
export async function withdrawCrossedWalls(db: DB, inputs: WallInputs,
  apply?: { manifest: Manifest; signature: string }) {
  const audit = readWallAudit(inputs);
  const reviewed = apply && structuredClone(apply.manifest);
  if (apply) {
    requireWall(reviewed?.kind === KIND && reviewed.signature === apply.signature &&
      hash(reviewed.selection) === hash(audit.seal), "Review does not authorize this inventory");
    const { signature, ...unsigned } = reviewed;
    requireWall(hash(unsigned) === signature, "Reviewed manifest changed");
  }
  return db.transaction(async connection => {
    const tx = connection as unknown as DB;
    await tx.execute(reviewed ? sql`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`
      : sql`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY`);
    await tx.execute(sql`SET LOCAL statement_timeout='30s'`);
    await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
    if (reviewed) await acquireProgressiveAdmissionLock(tx);
    const checked = await inspect(tx, audit, Boolean(reviewed));
    if (checked.prior.length) {
      const signature = String(checked.prior[0].review_signature);
      requireWall(checked.prior.every(r => r.review_signature === signature) &&
        (!reviewed || reviewed.signature === signature), "Different prior wall review");
      return { applied: Boolean(reviewed), unchanged: true, signature, manifest: null };
    }
    const unsigned = { kind: KIND, selection: audit.seal, plan: checked.plan, fits: checked.impact,
      stateSignature: checked.signature } as const;
    const manifest: Manifest = { ...unsigned, signature: hash(unsigned) };
    if (!reviewed) return { applied: false, unchanged: false, signature: manifest.signature, manifest };
    requireWall(manifest.signature === reviewed.signature, "Ownership, selection or fit changed since preview");
    await applyReviewed(tx, checked, manifest);
    return { applied: true, unchanged: false, signature: manifest.signature, manifest };
  });
}

async function bounded(path: string) {
  const file = await open(path, constants.O_RDONLY | constants.O_NONBLOCK | constants.O_NOFOLLOW);
  try {
    const stat = await file.stat();
    requireWall(stat.isFile() && stat.size > 0 && stat.size <= 8_388_608, "Expected bounded local input");
    const data = Buffer.alloc(stat.size+1);
    let offset = 0;
    while (offset < data.length) {
      const { bytesRead } = await file.read(data, offset, data.length-offset, offset);
      if (!bytesRead) break;
      offset += bytesRead;
    }
    requireWall(offset === stat.size, "Input changed");
    return data.subarray(0, offset);
  } finally { await file.close(); }
}

async function main() {
  const [mode, auditFile, rosterFile, extraAudit, extraRoster, orderFile, reviewFile, signature, ...extra] = process.argv.slice(2);
  const apply = mode === "--apply";
  requireWall(auditFile && rosterFile && extraAudit && extraRoster && orderFile && !extra.length && (apply
    ? reviewFile && /^[a-f0-9]{64}$/.test(signature) : mode === "--preview" && reviewFile === undefined),
  "Use --preview or --apply followed by AUDIT114 ROSTER114 AUDIT115 ROSTER115 ORDER115 and, for apply, REVIEWED_JSON SIGNATURE");
  const inputs = { audits: [
    { audit: await bounded(auditFile), roster: await bounded(rosterFile) },
    { audit: await bounded(extraAudit), roster: await bounded(extraRoster) },
  ], order: await bounded(orderFile) };
  let review;
  if (apply) {
    const body = (await bounded(reviewFile)).toString("utf8");
    parseReportJson(body);
    review = { manifest: JSON.parse(body), signature };
  }
  const { db, sql: connection } = createClient({ max: 1,
    ...(!apply ? { connection: { default_transaction_read_only: "on" } } : {}) });
  try {
    const result = await withdrawCrossedWalls(db, inputs, review);
    console.log(JSON.stringify(apply ? { applied: result.applied, unchanged: result.unchanged,
      signature: result.signature } : result.manifest ?? result));
  } finally { await connection.end(); }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => {
    console.error(error instanceof WallRefused ? error.message : "Wall withdrawal failed. Review owner and archive pins.");
    process.exitCode = 1;
  });
}
