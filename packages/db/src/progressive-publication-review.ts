import { sql } from "drizzle-orm";
import { analysisContentHash } from "./analysis-target";
import type { DB } from "./client";
import { SOURCE_GEOMETRY_POLICY_VERSION } from "./progressive-evidence-geometry";
import { MODEL_PUBLICATION_POLICY, publicationPolicySql, publishedModelSql } from "./progressive-model-policy";
import { requestedOrderModelSql, steadySchemeStatusSql } from "./steady-scheme";

export type PublicationPage = {
  epoch: string;
  limit: number;
  after?: string;
  /** Single exact prediction for a reviewed, immediate crossed-wall refit. */
  wallPrediction?: string;
  action: "warm" | "refresh" | "preview" | "requeue";
  reviewed?: string;
};

const hash = /^[a-f0-9]{64}$/;
const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const maxInputs = 512;

type Selection = {
  prediction: string;
  target: string;
  model: string;
  source: string;
  version: number;
  members: number;
  state: string;
  attempts: number;
  reviewed_at: string | null;
  allowed: boolean | null;
};

function validate(page: PublicationPage) {
  if (
    !uuid.test(page.epoch) ||
    !Number.isInteger(page.limit) ||
    page.limit < 1 ||
    page.limit > 64 ||
    (page.after !== undefined && !hash.test(page.after)) ||
    (page.wallPrediction !== undefined && (!hash.test(page.wallPrediction) ||
      page.limit !== 1 || page.after !== undefined)) ||
    !["warm", "refresh", "preview", "requeue"].includes(page.action) ||
    (page.action === "requeue"
      ? !hash.test(page.reviewed ?? "")
      : page.reviewed !== undefined)
  )
    throw new Error(
      "Expected an exact epoch, 1–64 models, optional cursor and reviewed requeue hash only",
    );
}

// Include a still-displayed policy-refresh pointer in a warm pass, but
// never reset an in-progress, exhausted or already-pending fit. The keyset
// is the immutable prediction, not a row number in a shrinking work set.
async function selectPage(db: DB, page: PublicationPage) {
  const refit = page.action === "preview" || page.action === "requeue";
  const rows = await db.execute<Selection>(sql`
    WITH candidates AS MATERIALIZED (
    SELECT p.id AS prediction,p.target_id AS target,m.id AS model,m.source_signature AS source,
      f.source_version AS version,f.state,f.attempts,c.allowed,
      extract(epoch FROM c.checked_at)::text AS reviewed_at
    FROM neuralfoil_predictions p
    JOIN progressive_polar_fit_work f ON f.prediction_id=p.id
    JOIN progressive_polar_models m ON m.prediction_id=p.id
      AND m.id=CASE WHEN f.state='ready' THEN f.model_id ELSE f.policy_refresh_model_id END
    JOIN progressive_polar_geometry_verifications g ON g.model_id=m.id
      AND g.policy_version=${SOURCE_GEOMETRY_POLICY_VERSION} AND g.source_geometry_compatible
    LEFT JOIN progressive_model_publications c ON c.model_id=m.id AND ${publicationPolicySql(sql`c.policy_sha256`)}
    WHERE p.epoch_id=${page.epoch}::uuid AND p.id>${page.after ?? ""}
      ${page.wallPrediction ? sql`AND p.id=${page.wallPrediction}` : sql``}
      AND p.id=(SELECT l.id FROM neuralfoil_predictions l
        WHERE l.target_id=p.target_id AND l.epoch_id=p.epoch_id ORDER BY l.created_at DESC,l.id LIMIT 1)
      ${
        refit
          ? sql`AND c.allowed IS FALSE AND f.state='ready' AND f.model_id=m.id
        AND f.lease_owner IS NULL AND f.lease_until IS NULL AND f.lease_token IS NULL
        AND EXISTS (SELECT FROM progressive_generation_targets t
          JOIN progressive_generations gen ON gen.id=t.generation_id
          WHERE t.target_id=p.target_id AND gen.epoch_id=p.epoch_id AND NOT gen.benchmark_only)`
          : sql``
      }
    ORDER BY p.id LIMIT ${page.limit + 1})
    SELECT c.*, (SELECT count(*)::int FROM (SELECT FROM progressive_polar_model_evidence e
        WHERE e.model_id=c.model LIMIT 257) bounded) AS members
    FROM candidates c ORDER BY c.prediction`);
  const selected: Selection[] = [];
  let members = 0;
  for (const row of rows) {
    if (selected.length >= page.limit || members + row.members > maxInputs)
      break;
    if (row.members > 256) throw new Error("Oversized model evidence set");
    members += row.members;
    selected.push(row);
  }
  return { selected, members, more: selected.length < rows.length };
}

async function warm(db: DB, rows: Selection[], refresh: boolean) {
  const models = rows
    .filter((r) => refresh || r.allowed === null)
    .map((r) => r.model);
  if (refresh && models.length)
    await db.execute(sql`DELETE FROM progressive_model_publications
      WHERE model_id=ANY(${sql.param(models)}::text[])`);
  if (models.length)
    await db.execute(sql`INSERT INTO progressive_model_publications(model_id)
      SELECT unnest(${sql.param(models)}::text[]) ON CONFLICT DO NOTHING`);
  const current = await db.execute<{ model_id: string; allowed: boolean }>(sql`
    SELECT model_id,allowed FROM progressive_model_publications
    WHERE ${publicationPolicySql(sql`policy_sha256`)}
      AND model_id=ANY(${sql.param(rows.map((r) => r.model))}::text[])`);
  if (current.length !== rows.length)
    throw new Error("Busy or incompatible publication proof. Page rolled back");
  return {
    checked: models.length,
    allowed: current.filter((r) => r.allowed).length,
    held: current
      .filter((r) => !r.allowed)
      .map((r) => r.model_id)
      .sort(),
    requeued: 0,
  };
}

async function refits(db: DB, page: PublicationPage, selected: Selection[]) {
  const apply = page.action === "requeue";
  const ids = sql`${sql.param(selected.map((r) => r.prediction))}::text[]`;
  const models = sql`${sql.param(selected.map((r) => r.model))}::text[]`;
  if (apply) {
    if (!selected.length) throw new Error("No held fit in reviewed page");
    // Prevent new predictions for these targets and any pointer, proof
    // or geometry change during the recheck. Never wait out a fit lease.
    await db.execute(sql`SELECT id FROM polar_analysis_targets
      WHERE id=ANY(${sql.param(selected.map((r) => r.target))}::text[]) ORDER BY id FOR UPDATE NOWAIT`);
    const locked =
      await db.execute(sql`SELECT f.prediction_id FROM progressive_polar_fit_work f
      JOIN progressive_model_publications c ON c.model_id=f.model_id
      JOIN progressive_polar_geometry_verifications g ON g.model_id=f.model_id
        AND g.policy_version=${SOURCE_GEOMETRY_POLICY_VERSION}
      WHERE f.prediction_id=ANY(${ids}) ORDER BY f.prediction_id FOR UPDATE OF f,c,g NOWAIT`);
    if (
      locked.length !== selected.length ||
      analysisContentHash((await selectPage(db, page)).selected) !==
        analysisContentHash(selected)
    )
      throw new Error("Held fit selection changed");
  }
  // An absent certificate is never a reason to reset work. Re-read the
  // authoritative live predicate before even proposing a requeue.
  const checks =
    await db.execute(sql`SELECT model.id,${requestedOrderModelSql()} AS allowed
    FROM progressive_polar_models model WHERE model.id=ANY(${models}) ORDER BY model.id`);
  if (
    checks.length !== selected.length ||
    checks.some((r) => r.allowed !== false)
  )
    throw new Error("Held model requires separate membership or policy review");
  const inputs = await db.execute<{
    model: string;
    attempt: string;
    token: string;
    status: string;
    contributor: boolean;
  }>(sql`
    SELECT m.id AS model,e.result_attempt_id AS attempt,e.attempt_token AS token,
      ${steadySchemeStatusSql(sql`e.result_attempt_id`)} AS status,
      EXISTS(SELECT FROM jsonb_array_elements(m.response#>'{estimate,contributors}') c
        WHERE c->>'attempt_id'=e.result_attempt_id::text) AS contributor
    FROM progressive_polar_models m JOIN progressive_polar_model_evidence e ON e.model_id=m.id
    WHERE m.id=ANY(${models}) ORDER BY m.id,e.result_attempt_id`);
  const review = analysisContentHash({
    kind: "progressive-publication-refit-v1",
    ...(page.wallPrediction ? { wallPrediction: page.wallPrediction } : {}),
    policy: MODEL_PUBLICATION_POLICY,
    epoch: page.epoch,
    after: page.after ?? null,
    limit: page.limit,
    selected,
    inputs,
  });
  const reasons: Record<string, { members: number; contributors: number }> = {};
  for (const r of inputs) {
    const counts = (reasons[r.status] ??= { members: 0, contributors: 0 });
    counts.members++;
    if (r.contributor) counts.contributors++;
  }
  if (page.wallPrediction && selected.length && !reasons.crossed_wall)
    throw new Error("Held fit does not contain a crossed wall");
  if (apply) {
    if (page.wallPrediction && !(await db.execute(
      sql`SELECT id FROM sweeper_state WHERE id=1 AND enabled FOR SHARE NOWAIT`,
    )).length) throw new Error("Requires enabled hub fitting");
    if (review !== page.reviewed)
      throw new Error("Reviewed publication page changed");
    const updated = await db.execute(sql`UPDATE progressive_polar_fit_work f
      SET state='pending',source_version=source_version+1,model_id=NULL,
        policy_refresh_model_id=NULL,policy_refresh_policy_id=NULL,attempts=0,error=NULL,
        updated_at=clock_timestamp()
      FROM jsonb_to_recordset(${JSON.stringify(selected)}::jsonb) AS r(prediction text,model text,version integer)
      WHERE f.prediction_id=r.prediction AND f.model_id=r.model AND f.source_version=r.version
        AND f.state='ready' AND f.lease_owner IS NULL AND f.lease_until IS NULL AND f.lease_token IS NULL
      RETURNING f.prediction_id`);
    if (updated.length !== selected.length)
      throw new Error("Incomplete publication refit page");
  }
  return { review, selected, reasons, requeued: apply ? selected.length : 0 };
}

export async function reviewPublicationPage(db: DB, page: PublicationPage) {
  validate(page);
  const started = Date.now();
  return db.transaction(async (connection) => {
    const tx = connection as unknown as DB;
    // SET LOCAL only for a standalone operator. A caller-owned transaction
    // already controls time limits and isolation.
    if (!("rollback" in db)) {
      if (page.action === "preview")
        await tx.execute(
          sql`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY`,
        );
      await tx.execute(sql`SET LOCAL statement_timeout='8s'`);
      await tx.execute(sql`SET LOCAL lock_timeout='500ms'`);
    }
    const epoch =
      await tx.execute(sql`SELECT id FROM calculation_epochs WHERE current AND id=${page.epoch}::uuid
      AND NOT EXISTS (SELECT FROM sync_api_settings WHERE remote_solver_enabled)
      ${page.action === "preview" ? sql`` : sql`FOR SHARE`}`);
    if (epoch.length !== 1) throw new Error("Requires current hub epoch");
    const { selected, members, more } = await selectPage(tx, page);
    const report =
      page.action === "preview" || page.action === "requeue"
        ? await refits(tx, page, selected)
        : await warm(tx, selected, page.action === "refresh");
    return {
      ...report,
      epoch: page.epoch,
      policy: MODEL_PUBLICATION_POLICY,
      action: page.action,
      count: selected.length,
      members,
      next: more ? selected.at(-1)!.prediction : null,
      elapsedMs: Date.now() - started,
    };
  });
}

/** Storage or a new selection alone is not a successful repair. Require the
 * same latest prediction, real reproof and all prior wall exclusions. */
export async function verifyWallRefit(db: DB, scope: {
  epoch: string; prediction: string; oldModel: string; version: number;
}) {
  const [verified] = await db.execute<{ id: string }>(sql`
    SELECT model.id FROM progressive_polar_fit_work f
    JOIN neuralfoil_predictions p ON p.id=f.prediction_id
    JOIN calculation_epochs e ON e.id=p.epoch_id AND e.current
    JOIN progressive_polar_models model ON model.id=f.model_id AND model.prediction_id=p.id
    JOIN progressive_polar_geometry_verifications g ON g.model_id=model.id
      AND g.policy_version=${SOURCE_GEOMETRY_POLICY_VERSION} AND g.source_geometry_compatible
    WHERE f.prediction_id=${scope.prediction} AND p.epoch_id=${scope.epoch}::uuid
      AND f.source_version=${scope.version} AND f.state='ready' AND model.id<>${scope.oldModel}
      AND p.id=(SELECT l.id FROM neuralfoil_predictions l
        WHERE l.target_id=p.target_id AND l.epoch_id=p.epoch_id ORDER BY l.created_at DESC,l.id LIMIT 1)
      AND ${publishedModelSql()} AND ${requestedOrderModelSql()}
      AND (SELECT bool_and(revised.result_attempt_id IS NOT NULL)
        FROM progressive_polar_model_evidence old
        JOIN result_wall_holds h ON h.id=old.result_attempt_id
        LEFT JOIN progressive_polar_model_evidence revised
          ON revised.model_id=model.id AND revised.result_attempt_id=old.result_attempt_id
          AND revised.attempt_token=old.attempt_token
        WHERE old.model_id=${scope.oldModel}) IS TRUE`);
  return verified?.id ?? null;
}
