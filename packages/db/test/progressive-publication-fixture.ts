import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { expect } from "vitest";
import type { DB, Sql } from "../src/client";
import { runProgressivePublicationRecheckService } from "../../../apps/sweeper/src/progressive-publication-recheck";
import { requestedOrderModelSql } from "../src/steady-scheme";
import {
  MODEL_PUBLICATION_POLICY,
  publishedModelSql,
} from "../src/progressive-model-policy";
import { reviewPublicationPage } from "../src/progressive-publication-review";
import { publicProgressivePolars } from "../src/progressive-public";
import { recheckProgressivePublications } from "../src/progressive-publication-recheck";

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
  notifications: Pick<Sql, "listen">,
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
  const repair = (tx: DB = db) => recheckProgressivePublications(tx, { modelIds: [id], limit: 1 });
  const due = () => db.execute(sql`UPDATE progressive_publication_rechecks
    SET not_before=clock_timestamp() WHERE model_id=${id}`);
  const immutable = await db.execute(sql`SELECT request,response,source_signature
    FROM progressive_polar_models WHERE id=${id}`);
  const fitBefore = await db.execute(sql`SELECT state,model_id,source_version,attempts,lease_token
    FROM progressive_polar_fit_work WHERE prediction_id=${prediction}`);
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
  // An old writer's first selected proof can be busy before a certificate
  // ever exists. The selection trigger must still create durable exact work.
  await db.transaction(async holder => {
    await holder.execute(sql`SELECT slot FROM progressive_publication_fences
      WHERE slot=ANY(progressive_publication_slots(progressive_publication_keys(${id})))
      ORDER BY slot FOR SHARE`);
    await rolledBack(db, async tx => {
      await tx.execute(sql`DELETE FROM progressive_model_publications WHERE model_id=${id}`);
      await tx.execute(sql`DELETE FROM progressive_publication_rechecks WHERE model_id=${id}`);
      await tx.execute(sql`UPDATE progressive_polar_fit_work SET model_id=model_id WHERE prediction_id=${prediction}`);
      expect(await tx.execute(sql`SELECT FROM progressive_model_publications WHERE model_id=${id}`)).toEqual([]);
      expect(await tx.execute(sql`SELECT model_id FROM progressive_publication_rechecks
        WHERE model_id=${id}`)).toEqual([{ model_id: id }]);
    });
  });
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
    // Both publisher directions use the real 0282 fence. Contention remains
    // bounded even beyond six attempts, without giving up on a valid model.
    for (let retry = 0; retry < 7; retry++) {
      await due();
      const sleeping = await repair();
      expect(sleeping).toMatchObject({ checked: 0, deferred: 1 });
      expect(sleeping.nextAt).toBeInstanceOf(Date);
      expect(await repair()).toMatchObject({ checked: 0, deferred: 0 });
    }
    expect(await db.execute(sql`SELECT failures,not_before>clock_timestamp() AS sleeping
      FROM progressive_publication_rechecks WHERE model_id=${id}`)).toEqual([{ failures: 6, sleeping: true }]);
  });
  expect(await visibility(db)).toEqual([
    { authoritative: true, visible: false },
  ]);
  // Advance the persisted retry deadline as a timer would. There is no new
  // source event, new fit, or manual publication warm after the writer exits.
  await due();
  await db.transaction(async (publisher) => {
    expect(await repair(publisher as unknown as DB)).toMatchObject({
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
  // A FAST result's terminal timestamp can land after its scientific input
  // was fitted. Use the actual attempt dependency, without changing its
  // coefficients, classification or archived original evidence.
  await db.execute(sql`UPDATE result_attempts SET "solvedAt"=clock_timestamp()
    WHERE id=${attempt}::uuid`);
  expect(await visibility(db)).toEqual([
    { authoritative: true, visible: false },
  ]);
  // A late unchanged execution write can revoke a fit selected earlier.
  // Its exact model must survive as durable recheck work without a refit.
  expect(await db.execute(sql`SELECT model_id FROM progressive_publication_rechecks
    WHERE model_id=${id}`)).toEqual([{ model_id: id }]);
  await db.transaction(async holder => {
    await holder.execute(sql`SELECT model_id FROM progressive_publication_rechecks
      WHERE model_id=${id} FOR UPDATE`);
    const blocked = await repair();
    expect(blocked).toMatchObject({ checked: 0, deferred: 0 });
    expect(blocked.nextAt!.getTime()).toBeGreaterThan(Date.now());
  });
  expect(await repair()).toMatchObject({ checked: 1, allowed: 1, held: 0 });
  expect(await repair()).toMatchObject({ checked: 0, deferred: 0 });
  expect(await visibility(db)).toEqual([{ authoritative: true, visible: true }]);
  expect((await publicProgressivePolars(db, profile, revision))
    .find(row => row.modelId === id)?.curves.map(row => row.method)).toContain("composite");

  for (const change of [
    sql`UPDATE progressive_polar_fit_work SET source_version=source_version+1 WHERE prediction_id=${prediction}`,
    sql`UPDATE progressive_polar_fit_work SET state='pending',model_id=NULL WHERE prediction_id=${prediction}`,
    sql`UPDATE calculation_epochs SET current=false WHERE id=${epoch}::uuid`,
    sql`DELETE FROM progressive_polar_geometry_verifications WHERE model_id=${id}`,
    sql`INSERT INTO neuralfoil_predictions(id,epoch_id,target_id,payload,created_at)
      SELECT encode(sha256(convert_to(p.id||':publication-recheck-successor','UTF8')),'hex'),
        p.epoch_id,p.target_id,p.payload,clock_timestamp()+interval '1 second'
      FROM neuralfoil_predictions p WHERE p.id=${prediction}`,
  ]) await rolledBack(db, async tx => {
    await tx.execute(touch);
    await tx.execute(change);
    expect(await repair(tx)).toMatchObject({ checked: 0, discarded: 1 });
    expect(await repair(tx)).toMatchObject({ checked: 0, discarded: 0 });
    expect(await tx.execute(sql`SELECT FROM progressive_model_publications WHERE model_id=${id}`)).toEqual([]);
  });
  await rolledBack(db, async tx => {
    await tx.execute(touch);
    await tx.execute(sql`DELETE FROM progressive_polar_geometry_verifications WHERE model_id=${id}`);
    await tx.execute(sql`INSERT INTO progressive_polar_geometry_verifications
      (model_id,policy_version,source_geometry_compatible) VALUES(${id},1,false)`);
    expect(await repair(tx)).toMatchObject({ checked: 0, discarded: 1 });
    expect(await tx.execute(sql`SELECT FROM progressive_model_publications WHERE model_id=${id}`)).toEqual([]);
  });

  for (const change of [
    sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,
      '{engineRequest,solver,momentum_scheme}','"unrecognized"') WHERE id=${job}::uuid`,
    sql`UPDATE result_attempts SET first_order_fallback=true WHERE id=${attempt}::uuid`,
    sql`UPDATE result_classifications SET state='rejected',reasons=ARRAY['rans-stale-terminal-fields']
      WHERE result_attempt_id=${attempt}::uuid`,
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
      const before = await tx.execute(sql`SELECT state,model_id,source_version,attempts,lease_token
        FROM progressive_polar_fit_work WHERE prediction_id=${prediction}`);
      const [queued] = await tx.execute(sql`SELECT 1 FROM progressive_publication_rechecks WHERE model_id=${id}`);
      const selected = before[0].state === "ready" && before[0].model_id === id;
      expect(await repair(tx)).toMatchObject({ checked: queued && selected ? 1 : 0,
        allowed: 0, held: queued && selected ? 1 : 0 });
      expect(await repair(tx)).toMatchObject({ checked: 0, held: 0 });
      expect(await tx.execute(sql`SELECT state,model_id,source_version,attempts,lease_token
        FROM progressive_polar_fit_work WHERE prediction_id=${prediction}`)).toEqual(before);
      expect((await publicProgressivePolars(tx, profile, revision))
        .find(row => row.modelId === id)).toBeUndefined();
      await tx.execute(sql`DELETE FROM progressive_model_publications WHERE model_id=${id}`);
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
  expect(await db.execute(sql`SELECT request,response,source_signature
    FROM progressive_polar_models WHERE id=${id}`)).toEqual(immutable);
  expect(await db.execute(sql`SELECT state,model_id,source_version,attempts,lease_token
    FROM progressive_polar_fit_work WHERE prediction_id=${prediction}`)).toEqual(fitBefore);
  expect(await repair()).toMatchObject({ checked: 0, deferred: 0, discarded: 0 });
  // Two real service lifecycles, with a source event committed while no
  // listener exists. Startup must discover the durable work without a hint.
  for (let restart = 0; restart < 2; restart++) {
    await db.execute(touch);
    expect(await visibility(db)).toEqual([{ authoritative: true, visible: false }]);
    const owner = new AbortController();
    let restored!: () => void;
    let failed!: (error: Error) => void;
    let deadline!: ReturnType<typeof setTimeout>;
    const observed = new Promise<void>((resolve, reject) => {
      restored = resolve;
      failed = reject;
      deadline = setTimeout(() => reject(new Error("Publication startup did not restore its queued model")), 10_000);
    });
    const running = runProgressivePublicationRecheckService(db, notifications, owner.signal, receipt => {
      if (receipt.allowed === 1) restored();
      if (receipt.reason) failed(new Error("Publication service rejected its queued check"));
    });
    try {
      await Promise.race([observed, running.then(() => {
        throw new Error("Publication service stopped before restoring its model");
      })]);
    } finally {
      clearTimeout(deadline);
      owner.abort();
      await running;
    }
    expect(await visibility(db)).toEqual([{ authoritative: true, visible: true }]);
    expect((await publicProgressivePolars(db, profile, revision))
      .find(row => row.modelId === id)?.curves.map(row => row.method)).toContain("composite");
  }
  expect(await db.execute(sql`SELECT request,response,source_signature
    FROM progressive_polar_models WHERE id=${id}`)).toEqual(immutable);
  expect(await db.execute(sql`SELECT state,model_id,source_version,attempts,lease_token
    FROM progressive_polar_fit_work WHERE prediction_id=${prediction}`)).toEqual(fitBefore);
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
    // A restart drains only the due queue, even with many obsolete models.
    // Preserve all immutable fits and their remaining certificates.
    await tx.execute(sql`INSERT INTO progressive_publication_rechecks(model_id,prediction_id,epoch_id,source_version)
      SELECT x.id,p.id,p.epoch_id,f.source_version FROM measurement_ids x
      JOIN neuralfoil_predictions p ON p.id=${prediction}
      JOIN progressive_polar_fit_work f ON f.prediction_id=p.id`);
    await tx.execute(sql`ANALYZE progressive_publication_rechecks`);
    const [queuedPlan] = await tx.execute(sql`EXPLAIN (FORMAT JSON)
      SELECT model_id FROM progressive_publication_rechecks WHERE not_before<=statement_timestamp()
      ORDER BY not_before,model_id LIMIT 16`);
    expect(JSON.stringify(queuedPlan)).toContain("progressive_publication_rechecks_due");
    expect(await recheckProgressivePublications(tx)).toMatchObject({ checked: 0, discarded: 16 });
    expect(await tx.execute(sql`SELECT count(*)::int AS n FROM progressive_publication_rechecks q
      JOIN measurement_ids x ON x.id=q.model_id`)).toEqual([{ n: 876 }]);
    expect(await tx.execute(sql`SELECT count(*)::int AS n FROM progressive_polar_models m
      JOIN measurement_ids x ON x.id=m.id`)).toEqual([{ n: 892 }]);
  });
}
