import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { expect } from "vitest";
import type { DB } from "../src/client";
import { requestedOrderModelSql } from "../src/steady-scheme";
import {
  MODEL_PUBLICATION_POLICY,
  publishedModelSql,
} from "../src/progressive-model-policy";
import { reviewPublicationPage } from "../src/progressive-publication-review";
import { publicProgressivePolars } from "../src/progressive-public";

// Preserve the original assertion or database error if a rollback-only
// scenario fails midway through its checks.
async function rolledBack(db: DB, run: (tx: DB) => Promise<void>) {
  const end = new Error("end isolated publication case");
  try {
    await db.transaction(async (connection) => {
      await run(connection as unknown as DB);
      throw end;
    });
  } catch (error) {
    if (error === end) return;
    throw error;
  }
  throw new Error("publication fixture failed to roll back");
}

export async function assertPublicationReview(
  db: DB,
  id: string,
  attempt: string,
  job: string,
  prediction: string,
  epoch: string,
  profile: string,
  revision: string,
) {
  const page = {
    epoch,
    limit: 1,
    after: (BigInt("0x" + prediction) - 1n).toString(16).padStart(64, "0"),
  };
  const warm = (tx: DB) =>
    reviewPublicationPage(tx, { ...page, action: "warm" });
  const visibility = (tx: DB) =>
    tx.execute(sql`
    SELECT ${requestedOrderModelSql()} AS authoritative, ${publishedModelSql()} AS visible
    FROM progressive_polar_models model WHERE model.id=${id}`);
  const query = new PgDialect().sqlToQuery(
    requestedOrderModelSql().inlineParams(),
  );
  const [policy] = await db.execute(
    sql`SELECT prosrc FROM pg_proc WHERE oid='public.progressive_publication_check(text)'::regprocedure`,
  );
  expect(policy.prosrc).toBe(
    "\nBEGIN\nRETURN (\nSELECT\n" +
      query.sql +
      "\nFROM progressive_polar_models model WHERE model.id=wanted\n);\nEND\n",
  );
  expect(await visibility(db)).toEqual([
    { authoritative: true, visible: true },
  ]);
  await expect(
    db.execute(
      sql`UPDATE progressive_model_publications SET allowed=false WHERE model_id=${id}`,
    ),
  ).rejects.toThrow("immutable");
  await expect(
    reviewPublicationPage(db, { ...page, epoch: randomUUID(), action: "warm" }),
  ).rejects.toThrow("epoch");
  await expect(
    reviewPublicationPage(db, { ...page, limit: 65, action: "preview" }),
  ).rejects.toThrow("1–64");

  // Prove both sides of the absent-certificate race with two real sessions.
  await db.execute(
    sql`DELETE FROM progressive_model_publications WHERE model_id=${id}`,
  );
  const touch = sql`UPDATE sim_jobs SET request_payload=request_payload WHERE id=${job}::uuid`;
  await db.transaction(async (writer) => {
    await writer.execute(touch);
    await expect(warm(db)).rejects.toThrow("Busy");
  });
  expect(await visibility(db)).toEqual([
    { authoritative: true, visible: false },
  ]);
  await db.transaction(async (publisher) => {
    expect(await warm(publisher as unknown as DB)).toMatchObject({
      checked: 1,
      allowed: 1,
    });
    await expect(
      db.transaction(async (writer) => {
        await writer.execute(sql`SET LOCAL lock_timeout='200ms'`);
        await writer.execute(touch);
      }),
    ).rejects.toThrow("lock timeout");
  });
  expect(await visibility(db)).toEqual([
    { authoritative: true, visible: true },
  ]);
  await db.execute(touch);
  expect(await visibility(db)).toEqual([
    { authoritative: true, visible: false },
  ]);
  expect(await warm(db)).toMatchObject({ checked: 1, allowed: 1 });

  for (const change of [
    sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,
      '{engineRequest,solver,momentum_scheme}','"unrecognized"') WHERE id=${job}::uuid`,
    sql`UPDATE result_attempts SET first_order_fallback=true WHERE id=${attempt}::uuid`,
    sql`INSERT INTO result_classifications(result_attempt_id,airfoil_id,simulation_preset_revision_id,
        aoa_deg,classifier_version,state,reasons)
        SELECT id,airfoil_id,simulation_preset_revision_id,aoa_deg,'test-review','rejected',
          ARRAY['rans-stale-terminal-fields'] FROM result_attempts WHERE id=${attempt}::uuid`,
    sql`INSERT INTO result_wall_withdrawals(result_attempt_id,result_id,review_signature,audit_sha256,proof)
      SELECT id,result_id,repeat('7',64),repeat('8',64),jsonb_build_object('resultAttemptId',id,
        'resultId',result_id,'auditSha256',repeat('8',64),'wallSha256',repeat('9',64),
        'evidenceSignature',repeat('a',64),'sourceSignature',repeat('b',64),'crossedFaces',jsonb_build_array(1))
      FROM result_attempts WHERE id=${attempt}::uuid`,
  ]) {
    await rolledBack(db, async (tx) => {
      expect(await tx.execute(sql`${change} RETURNING 1`)).toHaveLength(1);
      expect(await visibility(tx)).toEqual([
        { authoritative: false, visible: false },
      ]);
      // Supplying a forged positive flag and empty dependencies must be useless.
      expect(
        await tx.execute(sql`INSERT INTO progressive_model_publications(model_id,allowed,policy_sha256,dependencies)
        VALUES(${id},true,${MODEL_PUBLICATION_POLICY},'{}') RETURNING allowed`),
      ).toEqual([{ allowed: false }]);
    });
    expect(await visibility(db)).toEqual([
      { authoritative: true, visible: true },
    ]);
  }
  await rolledBack(db, async (tx) => {
    const current = async () =>
      (await publicProgressivePolars(tx, profile, revision)).find(
        (row) => row.modelId === id || row.modelId === prediction,
      )?.kind;
    expect(
      await tx.execute(sql`DELETE FROM solver_evidence_artifact_members d USING solver_evidence_archives a
      WHERE d.archive_id=a.id AND a.result_attempt_id=${attempt}::uuid AND a.state='current'
        AND d.member_path='openfoam/system/fvSchemes' RETURNING 1`),
    ).toHaveLength(1);
    expect(await visibility(tx)).toEqual([
      { authoritative: false, visible: false },
    ]);
    expect(await current()).toBe("prediction");
    expect(await warm(tx)).toMatchObject({
      checked: 1,
      held: [id],
      requeued: 0,
    });
    const preview = await reviewPublicationPage(tx, {
      ...page,
      action: "preview",
    });
    expect(preview).toMatchObject({
      count: 1,
      members: 1,
      requeued: 0,
      reasons: { unverified: { members: 1, contributors: 1 } },
    });
    if (!("review" in preview)) throw new Error("missing review");
    const apply = () =>
      reviewPublicationPage(tx, {
        ...page,
        action: "requeue",
        reviewed: preview.review,
      });
    await expect(
      reviewPublicationPage(tx, {
        ...page,
        action: "requeue",
        reviewed: "0".repeat(64),
      }),
    ).rejects.toThrow("changed");
    await rolledBack(tx, async (child) => {
      await child.execute(sql`UPDATE progressive_polar_fit_work SET source_version=source_version+1
        WHERE prediction_id=${prediction}`);
      await expect(
        reviewPublicationPage(child, {
          ...page,
          action: "requeue",
          reviewed: preview.review,
        }),
      ).rejects.toThrow("changed");
    });
    expect(await apply()).toMatchObject({
      requeued: 1,
      review: preview.review,
    });
    await expect(apply()).rejects.toThrow();
    expect(await current()).toBe("prediction");
    expect(
      await tx.execute(sql`SELECT state, model_id,
      EXISTS(SELECT FROM progressive_polar_models WHERE id=${id}) AS original
      FROM progressive_polar_fit_work WHERE prediction_id=${prediction}`),
    ).toEqual([{ state: "pending", model_id: null, original: true }]);
  });
  expect(await visibility(db)).toEqual([
    { authoritative: true, visible: true },
  ]);
}

// Isolate the policy cost. Reuse the same five real fixture receipts across
// 892 different model IDs (a warm lower bound, not a production forecast).
// No estimate is installed or published. The entire load rolls back.
export async function measurePublication(
  db: DB,
  prediction: string,
  ids: string[],
) {
  await rolledBack(db, async (tx) => {
    await tx.execute(sql`CREATE TEMP TABLE measurement_ids ON COMMIT DROP AS
      SELECT encode(sha256(convert_to(${prediction}::text || i::text,'UTF8')),'hex') AS id
      FROM generate_series(1,892) i`);
    await tx.execute(sql`INSERT INTO progressive_polar_models(id,prediction_id,source_signature,request,response)
      SELECT id,${prediction},id,'{}','{}' FROM measurement_ids`);
    await tx.execute(sql`INSERT INTO progressive_polar_model_evidence(model_id,attempt_token,result_attempt_id)
      SELECT x.id,e.attempt_token,e.result_attempt_id FROM measurement_ids x
      CROSS JOIN progressive_cfd_evidence e WHERE e.result_attempt_id=ANY(${sql.param(ids)}::uuid[])`);
    const started = performance.now();
    const proven =
      await tx.execute(sql`INSERT INTO progressive_model_publications(model_id)
      SELECT id FROM measurement_ids RETURNING allowed`);
    expect(proven).toHaveLength(892);
    expect(proven.every((r) => r.allowed)).toBe(true);
    const proofMs = performance.now() - started;
    await tx.execute(
      sql`ANALYZE progressive_model_publications,progressive_polar_model_evidence,progressive_polar_models,measurement_ids`,
    );
    const measure = async (cached: boolean) => {
      const query = sql`SELECT count(*)::int AS n FROM measurement_ids x
        JOIN progressive_polar_models model ON model.id=x.id
        WHERE ${cached ? publishedModelSql() : requestedOrderModelSql()}`;
      const [row] = await tx.execute(
        sql`EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) ${query}`,
      );
      const [plan] = row["QUERY PLAN"] as Record<string, any>[];
      if (cached) expect(JSON.stringify(plan)).not.toContain("solver_evidence");
      expect(await tx.execute(query)).toEqual([{ n: 892 }]);
      return {
        planningMs: plan["Planning Time"],
        executionMs: plan["Execution Time"],
        hits: plan.Plan["Shared Hit Blocks"],
        reads: plan.Plan["Shared Read Blocks"],
      };
    };
    console.info(
      JSON.stringify({
        publicationProof: {
          models: 892,
          members: 4460,
          proofMs,
          live: await measure(false),
          cached: await measure(true),
        },
      }),
    );
    expect(
      await tx.execute(sql`DELETE FROM progressive_polar_model_evidence
      WHERE model_id=(SELECT min(id) FROM measurement_ids) AND result_attempt_id=${ids[0]}::uuid
      RETURNING 1`),
    ).toHaveLength(1);
    expect(
      await tx.execute(sql`SELECT count(*)::int AS remaining FROM progressive_model_publications c
      JOIN measurement_ids x ON x.id=c.model_id`),
    ).toEqual([{ remaining: 891 }]);
  });
}
