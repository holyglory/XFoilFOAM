import { createHash, randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import Fastify from "fastify";
import { afterAll, expect, it, vi } from "vitest";
import { eq, sql, type SQL } from "drizzle-orm";
import { progressiveCurveMetrics } from "@aerodb/core";
import { createClient, type DB } from "@aerodb/db/client";
import {
  publicProgressiveCatalog,
  publicProgressiveConditions,
} from "@aerodb/db/progressive-catalog";
import { publicProgressivePolars } from "@aerodb/db/progressive-public";
import { MODEL_PUBLICATION_POLICY } from "@aerodb/db/progressive-model-policy";
import { reviewPublicationPage } from "@aerodb/db/progressive-publication-review";
import {
  claimProgressivePolarFit,
  failProgressivePolarFit,
  invalidateProgressiveFitPolicy,
} from "@aerodb/db/progressive-polar-cache";
import { createMinimalSolverFixture } from "../../../packages/db/test/solver-fixture";
import {
  airfoils,
  geometryRequiresPreservation,
  progressiveEvidencePreservesGeometry,
  resultAttempts,
  results,
  simJobs,
  solverEvidenceArtifacts,
  solverGeometryCompatibility,
} from "@aerodb/db";
import {
  refreshPolarCacheForRevision,
  refreshPolarClassificationsForJob,
  refreshPolarCompatibilityCache,
} from "@aerodb/db/polar-cache";
import { resolveRevisionMethodCompatibilityHash } from "@aerodb/db/polar-compatibility-cache";
import { ensureSimulationPresetRevision } from "@aerodb/db/simulation-setup";
import { promoteRetainedProgressiveAttempts } from "../../sweeper/src/progressive-remote-settlement";

const isolated = vi.hoisted(() => ({
  connection: null as DB | null,
  selectedTables: [] as unknown[],
}));
vi.mock("../src/db", () => ({
  db: new Proxy(
    {},
    {
      get(_target, key) {
        if (!isolated.connection)
          throw new Error("Missing isolated catalog connection");
        const value = Reflect.get(isolated.connection, key);
        if (key === "select") {
          return (...args: unknown[]) =>
            new Proxy(value.apply(isolated.connection, args), {
              get(builder, property) {
                if (property === "from") {
                  return (table: unknown) => {
                    isolated.selectedTables.push(table);
                    return builder.from(table);
                  };
                }
                return Reflect.get(builder, property);
              },
            });
        }
        return typeof value === "function"
          ? value.bind(isolated.connection)
          : value;
      },
    },
  ),
}));
import { listAirfoilPage, listAirfoils } from "../src/services/catalog";
import { assembleDetail } from "../src/services/detail";
import { registerRoutes } from "../src/routes";

const { db, sql: client } = createClient({ max: 1 });
afterAll(() => client.end({ timeout: 5 }));
const signature = () => createHash("sha256").update(randomUUID()).digest("hex");

it("excludes selected benchmark attempts from public CFD points and cached fits without changing evidence", async () => {
  const rollback = new Error("Restore isolated public benchmark containment");
  try {
    const restored = await db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        isolated.connection = connection;
        const prefix = `benchmark-public-${randomUUID()}`;
        const fixture = await createMinimalSolverFixture(connection, prefix, "air");
        const [sourceRevision] = await connection.execute(sql`SELECT preset_id FROM simulation_preset_revisions WHERE id=${fixture.revisionId}::uuid`);
        const resolved = await ensureSimulationPresetRevision(connection,String(sourceRevision.preset_id));
        expect(resolved).not.toBeNull();
        fixture.revisionId = resolved!.revision.id;
        expect(resolved!.revision.methodCompatibilityHash).toMatch(/^[a-f0-9]{64}$/);
        const [category] = await connection.execute(sql`SELECT id FROM categories LIMIT 1`);
        const [airfoil] = await connection.insert(airfoils).values({
          slug: prefix, name: prefix, categoryId: String(category.id),
          points: [{ x: 1, y: 0 }, { x: 0.5, y: 0.06 }, { x: 0, y: 0 }, { x: 0.5, y: -0.04 }, { x: 1, y: 0 }],
        }).returning();
        const [job] = await connection.insert(simJobs).values({
          airfoilId: airfoil.id, bcIds: [fixture.bcId],
          simulationPresetRevisionId: fixture.revisionId,
          referenceChordM: 0.987654, status: "done",
        }).returning();
        for (const table of ["progressive_generations", "progressive_generation_targets",
          "progressive_work", "progressive_cfd_units", "progressive_cfd_attempts"])
          await connection.execute(sql.raw(`CREATE TEMP TABLE ${table} ON COMMIT DROP AS SELECT * FROM public.${table} WITH NO DATA`));
        const generationId = randomUUID();
        const workId = randomUUID();
        const targetId = signature();
        await connection.execute(sql`INSERT INTO progressive_generations(id,benchmark_only) VALUES(${generationId}::uuid,false)`);
        await connection.execute(sql`INSERT INTO progressive_generation_targets(generation_id,target_id,recipes)
          VALUES(${generationId}::uuid,${targetId},'{"fast":{}}')`);
        await connection.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage)
          VALUES(${workId}::uuid,${generationId}::uuid,${targetId},2)`);
        for (const alpha of [-4, -2, 0, 2, 4]) {
          const values = {
            airfoilId: airfoil.id, bcId: fixture.bcId,
            simulationPresetRevisionId: fixture.revisionId, aoaDeg: alpha,
            status: "done" as const, source: "solved" as const, regime: "rans" as const,
            cl: alpha * 0.1, cd: 0.012 + Math.abs(alpha) * 0.001,
            clCd: alpha * 0.1 / (0.012 + Math.abs(alpha) * 0.001),
            cm: -0.01, converged: true, simJobId: job.id, solvedAt: new Date(),
          };
          const [result] = await connection.insert(results).values(values).returning();
          const [attempt] = await connection.insert(resultAttempts).values({
            ...values, resultId: result.id, validForPolar: true,
            evidencePayload: { fidelity: "rans", mesh_recovery_version: 3 },
          }).returning();
          await connection.insert(solverEvidenceArtifacts).values({
            resultId: result.id, resultAttemptId: attempt.id, airfoilId: airfoil.id,
            simJobId: job.id,
            aoaDeg: alpha, kind: "manifest", storageKey: `${prefix}/${alpha}/manifest.json`,
            mimeType: "application/json", sha256: signature(), byteSize: 128,
          });
          await connection.execute(sql`UPDATE results SET current_result_attempt_id=${attempt.id}::uuid WHERE id=${result.id}::uuid`);
          const unitId = randomUUID();
          await connection.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg)
            VALUES(${unitId}::uuid,${workId}::uuid,${alpha})`);
          await connection.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,sim_job_id)
            VALUES(${randomUUID()}::uuid,${unitId}::uuid,${job.id}::uuid)`);
        }
        await refreshPolarCacheForRevision(connection, airfoil.id, fixture.revisionId);
        const hash = (await resolveRevisionMethodCompatibilityHash(connection, fixture.revisionId))!;
        const before = await connection.execute(sql`SELECT raw.*,classification.state AS classification_state,
          result.current_result_attempt_id FROM result_attempts raw
          JOIN results result ON result.id=raw.result_id
          JOIN result_classifications classification ON classification.result_attempt_id=raw.id
          WHERE raw.sim_job_id=${job.id}::uuid ORDER BY raw.id`);
        expect(before).toHaveLength(5);
        expect(before.every(row => row.classification_state === "accepted")).toBe(true);
        const publicDetail = await assembleDetail(prefix);
        const pinnedControl = await assembleDetail(prefix, { revisionId: fixture.revisionId });
        const geometry = await solverGeometryCompatibility(connection,airfoil.id,airfoil.points,
          before.map(row => ({ attemptId: String(row.id), source: String(row.source),
            meshRecoveryVersion: (row.evidence_payload as Record<string,unknown>).mesh_recovery_version })));
        const [eligibility] = await connection.execute(sql`SELECT medium.slug AS medium,preset.enabled,
          revision.method_compatibility_hash,revision.method_compatibility_hash_version,
          revision.snapshot->'flowState'->>'mediumSlug' AS snapshot_medium,
          (SELECT jsonb_agg(jsonb_build_object('hash',fit.compatibility_hash,'accepted',fit.accepted_point_count,
            'members',(SELECT count(*) FROM polar_compatibility_fit_members member WHERE member.fit_set_id=fit.id)))
            FROM polar_compatibility_fit_sets fit WHERE fit.airfoil_id=${airfoil.id}::uuid AND fit.is_current) AS caches
          FROM simulation_preset_revisions revision JOIN simulation_presets preset ON preset.id=revision.preset_id
          JOIN flow_conditions flow ON flow.id=preset.flow_condition_id JOIN mediums medium ON medium.id=flow.medium_id
          WHERE revision.id=${fixture.revisionId}::uuid`);
        expect(publicDetail!.polars.flatMap(polar => polar.points), JSON.stringify({
          control: "ordinary CFD before benchmark exclusion", pinnedPoints: pinnedControl?.polars[0]?.points.length ?? null,
          geometry: Object.fromEntries(geometry), eligibility: eligibility ?? null,
        })).toHaveLength(5);
        expect(pinnedControl!.polars[0].fit?.points.length).toBeGreaterThan(0);
        expect((await listAirfoils({ q: prefix }))[0].ldmax).not.toBeNull();
        for (const mode of ["generation", "recipe", "precise"] as const) {
          await connection.execute(sql`UPDATE progressive_generations SET benchmark_only=${mode === "generation"}`);
          await connection.execute(sql`UPDATE progressive_generation_targets
            SET recipes=${JSON.stringify({ fast: mode === "generation" ? {} : { publication: "benchmark_only" } })}::jsonb`);
          await connection.execute(sql`UPDATE progressive_work SET stage=${mode === "precise" ? 3 : 2}`);
          const expectedCount = mode === "precise" ? 5 : 0;
          if (mode === "precise")
            await refreshPolarCompatibilityCache(connection, airfoil.id, hash);
          expect((await assembleDetail(prefix))!.polars.flatMap(polar => polar.points), `${mode} public CFD points`).toHaveLength(expectedCount);
          const pinned = (await assembleDetail(prefix, { revisionId: fixture.revisionId }))!.polars[0];
          expect(pinned.points).toHaveLength(expectedCount);
          expect(Boolean(pinned.fit?.points.length)).toBe(mode === "precise");
          expect((await listAirfoils({ q: prefix }))[0].ldmax == null).toBe(mode !== "precise");
          const compatibility = await refreshPolarCompatibilityCache(connection, airfoil.id, hash);
          expect(compatibility.selectedResultIds).toHaveLength(expectedCount);
          expect(await connection.execute(sql`SELECT raw.*,classification.state AS classification_state,
            result.current_result_attempt_id FROM result_attempts raw
            JOIN results result ON result.id=raw.result_id
            JOIN result_classifications classification ON classification.result_attempt_id=raw.id
            WHERE raw.sim_job_id=${job.id}::uuid ORDER BY raw.id`)).toEqual(before);
        }
        await connection.execute(sql`UPDATE progressive_generations SET benchmark_only=true`);
        await connection.execute(sql`UPDATE progressive_work SET stage=2`);
        const retained = await connection.select().from(resultAttempts).where(eq(resultAttempts.simJobId,job.id));
        const [replacementJob] = await connection.insert(simJobs).values({
          airfoilId: airfoil.id, bcIds: [fixture.bcId],
          simulationPresetRevisionId: fixture.revisionId,
          referenceChordM: 0.987654, status: "done",
        }).returning();
        const replacements = await connection.insert(resultAttempts).values(retained.map(attempt => ({
          ...attempt, id: randomUUID(), simJobId: replacementJob.id,
        }))).returning();
        await connection.insert(solverEvidenceArtifacts).values(replacements.map(attempt => ({
          resultId: attempt.resultId, resultAttemptId: attempt.id, airfoilId: airfoil.id,
          simJobId: replacementJob.id,
          aoaDeg: attempt.aoaDeg, kind: "manifest" as const, storageKey: `${prefix}/replacement/${attempt.aoaDeg}/manifest.json`,
          mimeType: "application/json", sha256: signature(), byteSize: 128,
        })));
        await refreshPolarClassificationsForJob(connection,airfoil.id,fixture.revisionId,replacementJob.id);
        const [priorFit] = await connection.execute(sql`SELECT id FROM polar_fit_sets
          WHERE airfoil_id=${airfoil.id}::uuid AND simulation_preset_revision_id=${fixture.revisionId}::uuid AND is_current`);
        expect(await promoteRetainedProgressiveAttempts(connection, {
          executionId: replacementJob.id, airfoilId: airfoil.id,
          simulationPresetRevisionId: fixture.revisionId, attemptIds: replacements.map(attempt => attempt.id),
        })).toBe(true);
        const [newFit] = await connection.execute(sql`SELECT id FROM polar_fit_sets
          WHERE airfoil_id=${airfoil.id}::uuid AND simulation_preset_revision_id=${fixture.revisionId}::uuid AND is_current`);
        expect(newFit.id).not.toBe(priorFit.id);
        expect((await assembleDetail(prefix))!.polars.flatMap(polar => polar.points).map(point => point.resultId).sort())
          .toEqual(replacements.map(attempt => attempt.resultId).sort());
        expect((await connection.execute(sql`SELECT current_result_attempt_id FROM results
          WHERE airfoil_id=${airfoil.id}::uuid AND simulation_preset_revision_id=${fixture.revisionId}::uuid`))
          .map(row => String(row.current_result_attempt_id)).sort()).toEqual(replacements.map(attempt => attempt.id).sort());
        expect((await assembleDetail(prefix, { revisionId: fixture.revisionId }))!.polars[0].fit?.points.length).toBeGreaterThan(0);
        expect((await listAirfoils({ q: prefix }))[0].ldmax).not.toBeNull();
        expect(await connection.select().from(resultAttempts).where(eq(resultAttempts.simJobId,job.id))).toEqual(retained);
        throw rollback;
      }).catch(error => {
        if (error !== rollback) throw error;
        return rollback;
      });
    expect(restored).toBe(rollback);
  } finally {
    isolated.connection = null;
  }
});

it("backfills the source geometry publication guard without trusting old writers or excluded evidence", async () => {
  const rollback = new Error("isolated source geometry migration proof");
  const sharp = [
    [1, 0],
    [0.5, 0.1],
    [0, 0],
    [0.5, -0.1],
    [1, 0],
  ];
  const blunt = [
    [1, 0.005],
    [0.5, 0.1],
    [0, 0],
    [0.5, -0.1],
    [1, -0.005],
  ];
  await expect(
    db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      for (const geometry of [
        sharp,
        blunt,
        blunt.map(([horizontal, vertical]) => [
          horizontal * 1000 + 5,
          vertical * 1000 - 10,
        ]),
        [
          [1, 1e-12],
          [0, 0],
          [1, -1e-12],
        ],
      ]) {
        const [result] = await connection.execute(
          sql`SELECT polar_geometry_requires_preservation(${JSON.stringify(geometry)}::jsonb) AS required`,
        );
        expect
          .soft(result.required)
          .toBe(geometryRequiresPreservation(geometry));
        for (const version of [
          undefined,
          null,
          "3",
          0,
          2,
          3,
          4,
          3.5,
          2147483648,
        ]) {
          const payload = { mesh_recovery_version: version };
          const [compatible] =
            await connection.execute(sql`SELECT NOT polar_geometry_requires_preservation(${JSON.stringify(geometry)}::jsonb)
          OR progressive_preserves_source_geometry(${JSON.stringify(payload)}::jsonb) AS accepted`);
          expect
            .soft(compatible.accepted)
            .toBe(progressiveEvidencePreservesGeometry({ geometry }, payload));
        }
      }
      for (const geometry of [null, {}, [null, null, null], [[1], [0], [1]]]) {
        const [result] = await connection.execute(
          sql`SELECT polar_geometry_requires_preservation(${JSON.stringify(geometry)}::jsonb) AS required`,
        );
        expect.soft(result.required).toBeNull();
      }
      await connection.execute(
        sql.raw(`
      CREATE TEMP TABLE progressive_polar_models(id text PRIMARY KEY, prediction_id text, response jsonb) ON COMMIT DROP;
      CREATE TEMP TABLE progressive_polar_geometry_verifications(model_id text,policy_version integer,source_geometry_compatible boolean NOT NULL,PRIMARY KEY(model_id,policy_version)) ON COMMIT DROP;
      CREATE TEMP TABLE progressive_polar_fit_work(model_id text, policy_refresh_model_id text) ON COMMIT DROP;
      CREATE TEMP TABLE neuralfoil_predictions(id text PRIMARY KEY, target_id text) ON COMMIT DROP;
      CREATE TEMP TABLE polar_analysis_targets(id text PRIMARY KEY, physical jsonb) ON COMMIT DROP;
      CREATE TEMP TABLE result_attempts(id uuid PRIMARY KEY, evidence_payload jsonb) ON COMMIT DROP;
    `),
      );
      const cases = [
        {
          name: "sharp-old",
          geometry: sharp,
          version: 2,
          used: true,
          compatible: true,
        },
        {
          name: "blunt-old",
          geometry: blunt,
          version: 2,
          used: true,
          compatible: false,
        },
        {
          name: "blunt-current",
          geometry: blunt,
          version: 3,
          used: true,
          compatible: true,
        },
        {
          name: "blunt-unknown",
          geometry: blunt,
          version: null,
          used: true,
          compatible: false,
        },
        {
          name: "blunt-missing",
          geometry: blunt,
          version: 3,
          used: true,
          compatible: false,
          missing: true,
        },
        {
          name: "blunt-excluded",
          geometry: blunt,
          version: 2,
          used: false,
          compatible: true,
        },
      ];
      for (const item of cases) {
        const attemptId = randomUUID();
        const response = {
          estimate: {
            contributors: item.used ? [{ attempt_id: attemptId }] : [],
            excluded: item.used
              ? []
              : [{ observation_id: attemptId, reason: "excluded" }],
          },
        };
        await connection.execute(
          sql`INSERT INTO polar_analysis_targets VALUES(${item.name},${JSON.stringify({ geometry: item.geometry })}::jsonb)`,
        );
        await connection.execute(
          sql`INSERT INTO neuralfoil_predictions VALUES(${item.name},${item.name})`,
        );
        await connection.execute(
          sql`INSERT INTO progressive_polar_models(id,prediction_id,response) VALUES(${item.name},${item.name},${JSON.stringify(response)}::jsonb)`,
        );
        await connection.execute(
          sql`INSERT INTO progressive_polar_fit_work VALUES(${item.name === "blunt-old" ? null : item.name},${item.name === "blunt-old" ? item.name : null})`,
        );
        if (!item.missing)
          await connection.execute(
            sql`INSERT INTO result_attempts VALUES(${attemptId}::uuid,${JSON.stringify({ mesh_recovery_version: item.version })}::jsonb)`,
          );
      }
      const migration = readFileSync(
        new URL(
          "../../../packages/db/migrations/0163_progressive_source_geometry.sql",
          import.meta.url,
        ),
        "utf8",
      );
      await connection.execute(
        sql.raw(migration.split("--> statement-breakpoint").at(-1)!),
      );
      const rows = await connection.execute(
        sql`SELECT model_id AS id,source_geometry_compatible FROM progressive_polar_geometry_verifications ORDER BY model_id`,
      );
      for (const item of cases)
        expect
          .soft(
            rows.find((row) => row.id === item.name)
              ?.source_geometry_compatible,
          )
          .toBe(item.compatible);
      await connection.execute(
        sql`INSERT INTO progressive_polar_models(id,prediction_id,response) VALUES('old-writer-after-migration','blunt-old','{}')`,
      );
      const [oldWriter] = await connection.execute(
        sql`SELECT EXISTS(SELECT 1 FROM progressive_polar_geometry_verifications WHERE model_id='old-writer-after-migration' AND source_geometry_compatible) AS published`,
      );
      expect.soft(oldWriter.published).toBe(false);
      throw rollback;
    }),
  ).rejects.toBe(rollback);
});

it("keeps stored catalog summaries equivalent to curve metrics and rejects malformed caches", async () => {
  const cases = [
    {
      alpha: [-2, 0, 2],
      coefficients: [
        [-0.2, 0.02, 0],
        [0, 0.01, -0.01],
        [1, 0.02, -0.03],
      ],
    },
    {
      alpha: [0, 1],
      coefficients: [
        [-1, 0.02, 0],
        [-0.5, 0.01, 0],
      ],
    },
    {
      alpha: [0, 1],
      coefficients: [
        [1e308, 1e-308, 0],
        [1, 0.02, 0],
      ],
    },
    {
      alpha: [0, 0],
      coefficients: [
        [0, 0.01, 0],
        [1, 0.02, 0],
      ],
    },
    {
      alpha: [1, 0],
      coefficients: [
        [0, 0.01, 0],
        [1, 0.02, 0],
      ],
    },
    {
      alpha: [0, 1],
      coefficients: [
        [0, 0, 0],
        [1, 0.02, 0],
      ],
    },
    {
      alpha: [0, 1],
      coefficients: [
        [0, -0.01, 0],
        [1, 0.02, 0],
      ],
    },
    {
      alpha: [0, 1],
      coefficients: [
        [0, 0.01, NaN],
        [1, 0.02, 0],
      ],
    },
  ];
  for (const fixture of cases) {
    const expected = progressiveCurveMetrics(
      fixture.alpha.map((alpha, index) => ({
        alpha,
        cl: fixture.coefficients[index][0],
        cd: fixture.coefficients[index][1],
        cm: fixture.coefficients[index][2],
      })),
    );
    const [row] = await db.execute(
      sql`SELECT public_curve_metrics_v1(${JSON.stringify(fixture.alpha)}::jsonb, ${JSON.stringify(fixture.coefficients)}::jsonb) AS metrics`,
    );
    expect(row.metrics).toEqual(
      expected
        ? {
            ldmax: expected.liftToDragMaximum,
            clmax: expected.liftMaximum,
            cdmin: expected.dragMinimum,
          }
        : null,
    );
  }
  for (const fixture of [
    { alpha: [], coefficients: [] },
    { alpha: [0], coefficients: [[0, 0.01, 0]] },
    { alpha: [0, 1], coefficients: [[0, 0.01, 0]] },
    {
      alpha: [0, 1],
      coefficients: [
        [0, 0.01],
        [1, 0.02, 0],
      ],
    },
    { alpha: [0, 1], coefficients: [null, [1, 0.02, 0]] },
    {
      alpha: [0, 1],
      coefficients: [
        [0, "0.01", 0],
        [1, 0.02, 0],
      ],
    },
    {
      alpha: [0, "1"],
      coefficients: [
        [0, 0.01, 0],
        [1, 0.02, 0],
      ],
    },
    { alpha: {}, coefficients: [] },
    { alpha: null, coefficients: null },
  ]) {
    const [row] = await db.execute(
      sql`SELECT public_curve_metrics_v1(${JSON.stringify(fixture.alpha)}::jsonb, ${JSON.stringify(fixture.coefficients)}::jsonb) AS metrics`,
    );
    expect(row.metrics).toBeNull();
  }
});

it("backfills immutable catalog publication metadata without changing model responses", async () => {
  const rollback = new Error("catalog metadata migration fixture");
  try {
    await db.transaction(async (transaction) => {
      await transaction.execute(sql`CREATE TEMP TABLE progressive_polar_models(id text PRIMARY KEY,response jsonb) ON COMMIT DROP`);
      const cases = [
        { id: "missing", response: {}, expected: "composite" },
        ...[null, "neuralfoil", "composite", ""].map((method, index) => ({
          id: String(index), response: { estimate: { publication: { primary_method: method } } }, expected: method ?? "composite",
        })),
      ];
      for (const item of cases) await transaction.execute(sql`INSERT INTO progressive_polar_models VALUES(${item.id},${JSON.stringify(item.response)}::jsonb)`);
      await transaction.execute(sql.raw(readFileSync(new URL("../../../packages/db/migrations/0199_progressive_catalog_primary_method.sql", import.meta.url), "utf8")));
      const rows = await transaction.execute(sql`SELECT id,response,catalog_primary_method FROM progressive_polar_models`);
      for (const item of cases) expect(rows.find((row) => row.id === item.id)).toEqual({ id: item.id, response: item.response, catalog_primary_method: item.expected });
      const [column] = await transaction.execute(sql`SELECT attgenerated FROM pg_attribute WHERE attrelid='pg_temp.progressive_polar_models'::regclass AND attname='catalog_primary_method'`);
      expect(column.attgenerated).toBe("s");
      throw rollback;
    });
  } catch (error) { if (error !== rollback) throw error; }
});

// GH 44078458610 reached the model INSERT at 34.735s and was still constructing
// it at the old 120s deadline. Fixture construction gets its own bounded
// allowance; measured reads retain their 3s assertions plus SQL/HTTP hang caps.
const CATALOG_SCALE_SETUP_MS = 600_000;

async function verifyPublicCatalog(fullScale: boolean) {
  const journeyStarted = performance.now();
  let previousPhase = journeyStarted;
  const phase = (name: string, values: Record<string, unknown> = {}) => {
    if (!fullScale) return;
    const now = performance.now();
    console.info(JSON.stringify({ catalogPhase: { name, elapsedMs: now - journeyStarted,
      sincePreviousMs: now - previousPhase, ...values } }));
    previousPhase = now;
  };
  phase("fixture:start");
  const rollback = new Error("isolated public catalog proof");
  try {
    await db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        isolated.connection = connection;
        if (fullScale) await connection.execute(sql`SET LOCAL statement_timeout='600s'`);
        const prefix = `public-metrics-${randomUUID()}`;
        const fixture = await createMinimalSolverFixture(
          connection,
          prefix,
          "air",
        );
        await connection.execute(
          sql`UPDATE simulation_preset_revisions SET snapshot=jsonb_set(snapshot,'{flowState,mediumSlug}','"air"') WHERE id=${fixture.revisionId}`,
        );
        const [category] = await connection.execute(
          sql`SELECT id FROM categories LIMIT 1`,
        );
        const profiles = [];
        for (const suffix of ["A", "Z", "Missing"]) {
          const [profile] = await connection.execute(sql`
          INSERT INTO airfoils(slug,name,category_id,points)
          VALUES(${prefix + suffix},${prefix + suffix},${category.id},'[{"x":1,"y":0},{"x":0,"y":0.1},{"x":1,"y":0}]') RETURNING id
        `);
          profiles.push(String(profile.id));
        }
        const campaignId = randomUUID();
        const revisionId = randomUUID();
        await connection.execute(
          sql`INSERT INTO sim_campaigns(id,slug,name,idempotency_key) VALUES(${campaignId},${prefix},${prefix},${prefix})`,
        );
        await connection.execute(
          sql`INSERT INTO sim_campaign_plan_revisions(id,campaign_id,revision_number,kind,plan,summary) VALUES(${revisionId},${campaignId},1,'launch','{}','{}')`,
        );
        await connection.execute(
          sql`UPDATE sim_campaigns SET current_plan_revision_id=${revisionId} WHERE id=${campaignId}`,
        );
        const [epoch] = await connection.execute(
          sql`SELECT id FROM calculation_epochs WHERE current`,
        );
        const generationId = randomUUID();
        await connection.execute(
          sql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature) VALUES(${generationId},${epoch.id},${campaignId},${revisionId},${prefix},${signature()})`,
        );
        const makePrediction = async (
          airfoilId: string,
          speed: number,
          lift: number,
          epochId = String(epoch.id),
        ) => {
          const targetId = signature();
          const predictionId = signature();
          const physical = {
            version: "physical-analysis-target-v1",
            airfoilId,
            geometry: [
              [1, 0],
              [0, 0.1],
              [1, 0],
            ],
            material: { phase: "gas" },
            flow: { speedMps: speed, temperatureK: 288.15, pressurePa: 101325 },
            reference: { referenceLengthM: 1 },
            boundary: { turbulenceIntensity: 0.001 },
            transition: { model: "fully_turbulent" },
            branch: "increasing",
            derived: { reynolds: speed * 10000, mach: speed / 340 },
          };
          const payload = {
            kind: "prediction",
            method: "neuralfoil",
            cfd_evidence: false,
            alpha: [0, 2],
            coefficients: [
              [0, 0.01, 0],
              [lift, 0.01, -0.02],
            ],
            model: { neuralfoil: "isolated-test" },
            geometry_fit: { rms_chord: 0, maximum_chord: 0 },
          };
          await connection.execute(
            sql`INSERT INTO polar_analysis_targets(id,airfoil_id,physical) VALUES(${targetId},${airfoilId},${JSON.stringify(physical)}::jsonb)`,
          );
          await connection.execute(
            sql`INSERT INTO progressive_generation_targets(generation_id,target_id,revision_id,angles,recipes) VALUES(${generationId},${targetId},${fixture.revisionId},ARRAY[0,2]::float8[],'{}')`,
          );
          await connection.execute(
            sql`INSERT INTO neuralfoil_predictions(id,epoch_id,target_id,payload) VALUES(${predictionId},${epochId},${targetId},${JSON.stringify(payload)}::jsonb)`,
          );
          return { targetId, predictionId };
        };
        const first = await makePrediction(profiles[0], 30, 1);
        await makePrediction(profiles[0], 90, 0.5);
        const second = await makePrediction(profiles[1], 30, 2);
        const obsoleteEpoch = randomUUID();
        await connection.execute(
          sql`INSERT INTO calculation_epochs(id,current,reason) VALUES(${obsoleteEpoch},false,'isolated obsolete prediction')`,
        );
        await makePrediction(profiles[0], 166, 9, obsoleteEpoch);
        const catalog = await publicProgressiveCatalog(connection, profiles);
        expect(catalog.conditions).toHaveLength(2);
        expect(catalog.metrics.get(profiles[0])).toMatchObject({
          ldmax: 100,
          clmax: 1,
          cdmin: 0.01,
          source: "prediction",
          polarCount: 2,
        });
        expect(catalog.metrics.has(profiles[2])).toBe(false);
        const detail = await publicProgressivePolars(connection, profiles[0]);
        isolated.selectedTables = [];
        const curveDetail = await assembleDetail(prefix + "A", {
          view: "curves",
        });
        expect(curveDetail).toMatchObject({
          id: profiles[0],
          cfdPointsDeferred: true,
          simulationWorksDeferred: true,
          simulationWorks: [],
          progressivePolars: detail,
        });
        expect(isolated.selectedTables).not.toContain(simJobs);
        for (const options of [
          {},
          { view: "curves" as const, revisionId: fixture.revisionId },
        ]) {
          isolated.selectedTables = [];
          const fullDetail = await assembleDetail(prefix + "A", options);
          expect(fullDetail?.simulationWorksDeferred).toBeUndefined();
          expect(fullDetail?.cfdPointsDeferred).toBeUndefined();
          expect(isolated.selectedTables).toContain(simJobs);
        }
        isolated.selectedTables = [];
        const missingCurves = await assembleDetail(prefix + "Missing", {
          view: "curves",
        });
        expect(missingCurves?.progressivePolars).toEqual([]);
        expect(missingCurves?.simulationWorksDeferred).toBeUndefined();
        expect(isolated.selectedTables).toContain(simJobs);
        expect(
          detail.every(
            (series) => series.condition?.key === series.conditionKey,
          ),
        ).toBe(true);
        expect(
          Math.max(
            ...detail.map(
              (series) => series.curves[0].metrics!.liftToDragMaximum!,
            ),
          ),
        ).toBe(100);
        const selected = catalog.conditions.find(
          (condition) => condition.speedMps === 90,
        )!;
        const narrowed = await publicProgressiveCatalog(
          connection,
          profiles,
          selected.key,
        );
        expect(narrowed.metrics.get(profiles[0])?.ldmax).toBe(50);
        expect(narrowed.metrics.has(profiles[1])).toBe(false);
        expect(
          (await publicProgressiveConditions(connection)).some(
            (condition) => condition.key === selected.key,
          ),
        ).toBe(true);
        if (!fullScale) {
          const app = Fastify();
          try {
            await registerRoutes(app);
            const call = async (query: string) => {
              const response = await app.inject({
                url: `/api/airfoils?q=${prefix}&${query}`,
              });
              expect(response.statusCode).toBe(200);
              return response.json();
            };
            const order = "sort=ldmax&dir=desc";
            const original = await call(order);
            expect(Object.keys(original)).toEqual(["items"]);
            expect(
              original.items.map((item: { id: string }) => item.id),
            ).toEqual([profiles[1], profiles[0], profiles[2]]);
            const page = await call(
              `${order}&limit=1&includeTotal=true&retainSlug=${prefix}A`,
            );
            expect(page).toMatchObject({
              total: 3,
              items: [original.items[0]],
              retained: original.items[1],
            });
            expect(page.rankingId).toMatch(/^[a-f0-9]{64}$/);
            const secondPage = await call(
              `${order}&limit=1&offset=1&includeTotal=true&retainSlug=${prefix}A`,
            );
            expect(secondPage).toEqual({
              items: [original.items[1]],
              total: 3,
              rankingId: page.rankingId,
              retained: null,
            });
            const selectedOrder = `${order}&metricConditionKey=${selected.key}&includePoints=false`;
            const selectedAll = await call(selectedOrder);
            const retained = await call(
              `${selectedOrder}&limit=1&offset=20&includeTotal=true&retainSlug=${prefix}A`,
            );
            expect(retained).toMatchObject({
              total: 3,
              items: [],
              retained: selectedAll.items[0],
            });
            expect(retained.retained).toMatchObject({
              id: profiles[0],
              ldmax: 50,
              points: [],
              metricCondition: { key: selected.key },
            });
            const keys = await call(`${order}&keysOnly=true`);
            expect(keys).toEqual({
              total: 3,
              items: original.items.map(
                ({ id, slug }: { id: string; slug: string }) => ({ id, slug }),
              ),
            });
            expect(
              await call(`${order}&keysOnly=true&limit=1&offset=2`),
            ).toEqual({ total: 3, items: [keys.items[2]] });
            const tag = randomUUID();
            await connection.execute(
              sql`INSERT INTO hashtags(id,slug,name) VALUES(${tag},${prefix},${prefix})`,
            );
            await connection.execute(
              sql`INSERT INTO airfoil_hashtags(airfoil_id,hashtag_id) VALUES(${profiles[2]},${tag})`,
            );
            const tagged = await call(
              `sort=name&limit=1&hashtags=${prefix},${prefix}&includeTotal=true&retainSlug=${prefix}Z`,
            );
            expect(tagged).toMatchObject({
              total: 1,
              retained: null,
              items: [
                { id: profiles[2], ldmax: null, hashtags: [{ id: tag }] },
              ],
            });
            expect(tagged.rankingId).not.toBe(page.rankingId);
            expect(
              await call(`sort=name&keysOnly=true&hashtags=${prefix}`),
            ).toEqual({ total: 1, items: [keys.items[2]] });
            const none = await call(
              "includeTotal=true&retainSlug=missing&hashtags=absent-" + prefix,
            );
            expect(none).toMatchObject({ items: [], total: 0, retained: null });
          } finally {
            await app.close();
          }
        }
        const ranked = await listAirfoils({
          q: prefix,
          sort: "ldmax",
          dir: "desc",
          limit: 1,
          includePoints: false,
        });
        expect(ranked[0]).toMatchObject({
          id: profiles[1],
          ldmax: 200,
          metricsSource: "prediction",
          points: [],
        });
        const missing = await listAirfoils({
          q: prefix + "Z",
          metricConditionKey: selected.key,
        });
        expect(missing[0].ldmax).toBeNull();
        const modelId = signature();
        const response = {
          estimate: {
            alpha: [0, 2],
            curves: {
              composite: {
                coefficients: [
                  [0, 0.02, 0],
                  [0.4, 0.02, -0.01],
                ],
                lower: [
                  [0, 0.01, 0],
                  [0.3, 0.01, -0.02],
                ],
                upper: [
                  [0.1, 0.03, 0],
                  [0.5, 0.03, 0],
                ],
              },
            },
            calibration_status: "unvalidated",
            version: "isolated-test",
            signature: modelId,
            contributors: [],
            excluded: [],
          },
        };
        await connection.execute(
          sql`INSERT INTO progressive_polar_models(id,prediction_id,source_signature,request,response) VALUES(${modelId},${first.predictionId},${modelId},'{}',${JSON.stringify(response)}::jsonb)`,
        );
        await connection.execute(
          sql`INSERT INTO progressive_polar_geometry_verifications(model_id,source_geometry_compatible) VALUES(${modelId},true)`,
        );
        await connection.execute(
          sql`INSERT INTO progressive_polar_fit_work(prediction_id,state,model_id) VALUES(${first.predictionId},'ready',${modelId}) ON CONFLICT(prediction_id) DO UPDATE SET state='ready',model_id=EXCLUDED.model_id`,
        );
        const firstCondition = catalog.conditions.find(
          (condition) => condition.speedMps === 30,
        )!;
        // A newly migrated or invalidated fit cannot populate a public
        // ranking until its independent policy proof exists. Both reads
        // must agree and neither is allowed to issue a proof on demand.
        if (!fullScale) {
          const route = Fastify();
          await registerRoutes(route);
          const winner = async () => {
            const result = await route.inject({
              url: `/api/airfoils?q=${prefix}A&sort=ldmax&metricConditionKey=${firstCondition.key}&limit=1`,
            });
            expect(result.statusCode).toBe(200);
            return result.json().items[0];
          };
          try {
            const [proof] = await connection.execute(sql`
              SELECT allowed,policy_sha256 FROM progressive_model_publications WHERE model_id=${modelId}`);
            expect(proof).toEqual({ allowed:true, policy_sha256:MODEL_PUBLICATION_POLICY });
            expect(await winner()).toMatchObject({ldmax:20, metricsSource:"estimate", metricModelId:modelId});
            await connection.execute(sql`DELETE FROM progressive_model_publications WHERE model_id=${modelId}`);
            expect(await winner()).toMatchObject({ldmax:100, metricsSource:"prediction", metricModelId:first.predictionId});
            expect((await publicProgressivePolars(connection, profiles[0])).find(p => p.targetId === first.targetId))
              .toMatchObject({kind:"prediction", modelId:first.predictionId, primaryMethod:"neuralfoil"});
            expect(await connection.execute(sql`SELECT 1 FROM progressive_model_publications WHERE model_id=${modelId}`)).toEqual([]);
            const page = {epoch:String(epoch.id), limit:1, action:"warm" as const};
            expect(await reviewPublicationPage(connection,page)).toMatchObject({count:1,checked:1,allowed:1,requeued:0});
            expect(await reviewPublicationPage(connection,page)).toMatchObject({checked:0});
            expect(await winner()).toMatchObject({ldmax:20, metricsSource:"estimate", metricModelId:modelId});
          } finally {
            await route.close();
          }
        }
        expect(
          (
            await publicProgressiveCatalog(
              connection,
              profiles,
              firstCondition.key,
            )
          ).metrics.get(profiles[0]),
        ).toMatchObject({
          ldmax: 20,
          source: "estimate",
          modelId,
          targetId: first.targetId,
        });
        const fallbackModelId = signature();
        const fallbackResponse = {
          ...response,
          estimate: {
            ...response.estimate,
            signature: fallbackModelId,
            publication: {
              primary_method: "neuralfoil",
              status: "preliminary",
              reason: "conflicting_sparse_fast_cfd_trend",
              matched_full_polar_reference: false,
            },
          },
        };
        await connection.execute(
          sql`INSERT INTO progressive_polar_models(id,prediction_id,source_signature,request,response) VALUES(${fallbackModelId},${second.predictionId},${fallbackModelId},'{}',${JSON.stringify(fallbackResponse)}::jsonb)`,
        );
        await connection.execute(
          sql`INSERT INTO progressive_polar_geometry_verifications(model_id,source_geometry_compatible) VALUES(${fallbackModelId},true)`,
        );
        await connection.execute(
          sql`INSERT INTO progressive_polar_fit_work(prediction_id,state,model_id) VALUES(${second.predictionId},'ready',${fallbackModelId})
            ON CONFLICT(prediction_id) DO UPDATE SET state='ready',model_id=EXCLUDED.model_id`,
        );
        const fallbackPublished = (
          await publicProgressivePolars(connection, profiles[1])
        ).find((polar) => polar.targetId === second.targetId)!;
        expect(fallbackPublished.primaryMethod).toBe("neuralfoil");
        expect(
          (
            await publicProgressiveCatalog(
              connection,
              profiles,
              firstCondition.key,
            )
          ).metrics.get(profiles[1]),
        ).toMatchObject({
          ldmax: 200,
          source: "prediction",
          modelId: second.predictionId,
          targetId: second.targetId,
        });
        const published = (
          await publicProgressivePolars(connection, profiles[0])
        ).find((polar) => polar.targetId === first.targetId)!;
        const unsafeModelId = signature();
        await connection.execute(sql`INSERT INTO progressive_polar_models(id,prediction_id,source_signature,request,response)
          VALUES(${unsafeModelId},${first.predictionId},${unsafeModelId},'{}',${JSON.stringify({ ...response, estimate: { ...response.estimate, signature: unsafeModelId } })}::jsonb)`);
        await connection.execute(
          sql`INSERT INTO progressive_polar_geometry_verifications(model_id,source_geometry_compatible) VALUES(${unsafeModelId},false)`,
        );
        await expect(
          connection.transaction(async (savepoint) => {
            await savepoint.execute(
              sql`UPDATE progressive_polar_models SET response=response WHERE id=${unsafeModelId}`,
            );
          }),
        ).rejects.toThrow("immutable");
        await expect(
          connection.transaction(async (savepoint) => {
            await savepoint.execute(
              sql`UPDATE progressive_polar_geometry_verifications SET source_geometry_compatible=true WHERE model_id=${unsafeModelId}`,
            );
          }),
        ).rejects.toThrow("immutable");
        await connection.execute(
          sql`UPDATE progressive_polar_fit_work SET model_id=${unsafeModelId} WHERE prediction_id=${first.predictionId}`,
        );
        const baseline = (
          await publicProgressivePolars(connection, profiles[0])
        ).find((polar) => polar.targetId === first.targetId)!;
        expect(baseline.kind).toBe("prediction");
        expect(baseline.modelId).toBe(first.predictionId);
        const baselineMetrics = (
          await publicProgressiveCatalog(
            connection,
            profiles,
            firstCondition.key,
          )
        ).metrics.get(profiles[0])!;
        expect(baselineMetrics.source).toBe("prediction");
        expect(baseline.curves[0].metrics).not.toBeNull();
        expect(baselineMetrics.ldmax).toBe(
          baseline.curves[0].metrics!.liftToDragMaximum,
        );
        await connection.execute(sql`UPDATE progressive_polar_fit_work
          SET state='pending',model_id=NULL,policy_refresh_model_id=NULL,policy_refresh_policy_id=NULL
          WHERE prediction_id=${second.predictionId}`);
        expect(
          await connection.execute(sql`SELECT prediction_id FROM progressive_polar_fit_work
          WHERE prediction_id IN (${first.predictionId},${second.predictionId})
            AND state='ready' AND model_id IS NOT NULL`),
        ).toEqual([{ prediction_id: first.predictionId }]);
        expect(
          await invalidateProgressiveFitPolicy(
            connection,
            "unsafe-geometry-refresh",
          ),
        ).toBe(1);
        const [hidden] = await connection.execute(
          sql`SELECT model_id,policy_refresh_model_id,policy_refresh_policy_id FROM progressive_polar_fit_work WHERE prediction_id=${first.predictionId}`,
        );
        expect(hidden).toMatchObject({
          model_id: null,
          policy_refresh_model_id: null,
          policy_refresh_policy_id: null,
        });
        expect(
          (await publicProgressivePolars(connection, profiles[0])).find(
            (polar) => polar.targetId === first.targetId,
          ),
        ).toEqual(baseline);
        await connection.execute(
          sql`UPDATE progressive_polar_fit_work SET state='ready',model_id=${modelId} WHERE prediction_id=${first.predictionId}`,
        );
        for (const policyId of [null, "", "  "]) {
          await expect(
            connection.transaction(async (savepoint) => {
              await savepoint.execute(sql`UPDATE progressive_polar_fit_work SET state='pending',
              model_id=NULL, policy_refresh_model_id=${modelId}, policy_refresh_policy_id=${policyId}
              WHERE prediction_id=${first.predictionId}`);
            }),
          ).rejects.toThrow("progressive_fit_policy_refresh_pointer_check");
        }
        expect(
          await invalidateProgressiveFitPolicy(
            connection,
            "test-policy-refresh",
          ),
        ).toBe(1);
        for (let attempt = 0; attempt < 3; attempt += 1) {
          const lease = await claimProgressivePolarFit(connection, {
            predictionId: first.predictionId,
            owner: "isolated-catalog-policy-refresh",
            leaseSeconds: 120,
          });
          expect(lease).not.toBeNull();
          expect(
            (await publicProgressivePolars(connection, profiles[0])).find(
              (polar) => polar.targetId === first.targetId,
            ),
          ).toEqual(published);
          expect(
            (
              await publicProgressiveCatalog(
                connection,
                profiles,
                firstCondition.key,
              )
            ).metrics.get(profiles[0]),
          ).toMatchObject({ ldmax: 20, source: "estimate", modelId });
          expect(
            await failProgressivePolarFit(
              connection,
              lease!,
              "isolated temporary failure",
            ),
          ).toBe(true);
        }
        expect(
          (
            await publicProgressiveCatalog(
              connection,
              profiles,
              firstCondition.key,
            )
          ).metrics.get(profiles[0]),
        ).toMatchObject({ ldmax: 20, source: "estimate", modelId });
        expect(
          await invalidateProgressiveFitPolicy(
            connection,
            "test-policy-refresh",
          ),
        ).toBe(0);
        expect(
          await invalidateProgressiveFitPolicy(
            connection,
            "test-policy-refresh-next",
          ),
        ).toBe(1);
        expect(
          (
            await publicProgressiveCatalog(
              connection,
              profiles,
              firstCondition.key,
            )
          ).metrics.get(profiles[0]),
        ).toMatchObject({ ldmax: 20, source: "estimate", modelId });
        await connection.execute(
          sql`SELECT invalidate_progressive_polar_target(${first.targetId}, ${epoch.id})`,
        );
        expect(
          (await publicProgressivePolars(connection, profiles[0])).find(
            (polar) => polar.targetId === first.targetId,
          )?.kind,
        ).toBe("prediction");
        await connection.execute(
          sql`UPDATE progressive_polar_fit_work SET state='pending', model_id=${modelId} WHERE prediction_id=${first.predictionId}`,
        );
        expect(
          (
            await publicProgressiveCatalog(
              connection,
              profiles,
              firstCondition.key,
            )
          ).metrics.get(profiles[0]),
        ).toMatchObject({
          ldmax: 100,
          source: "prediction",
          modelId: first.predictionId,
        });
        if (!fullScale) {
          const opts = { q: prefix, sort: "ldmax", limit: 1, includePoints: false };
          const previous = await listAirfoilPage(opts);
          // These newly added profiles precede the metric leaders in name order.
          // The response ceiling must never become a pre-ranking candidate ceiling.
          await connection.execute(sql`
            INSERT INTO airfoils(slug,name,category_id,points)
            SELECT ${prefix + "-added-"} || n, ${prefix + "000"} || n, category_id, points
            FROM airfoils CROSS JOIN generate_series(1,5001) n WHERE id=${profiles[0]}::uuid`);
          const expanded = await listAirfoilPage(opts);
          expect(expanded.total).toBe(previous.total + 5001);
          expect(expanded.items).toEqual(previous.items);
          expect(expanded.rankingId).not.toBe(previous.rankingId);
          const keys = await listAirfoilPage({ q: prefix, keysOnly: true });
          expect(keys.items).toHaveLength(expanded.total);
          expect(new Set(keys.items.map((key) => key.id)).size).toBe(expanded.total);
          expect(keys.items).toContainEqual({ id: profiles[2], slug: prefix + "Missing" });
          throw rollback;
        }
        phase("small-correctness:done");
        const scalePrefix = `${prefix}-scale-`;
        phase("profiles:start");
        await connection.execute(sql`
          INSERT INTO airfoils(slug,name,category_id,points)
          SELECT ${scalePrefix} || profile_index, ${scalePrefix} || profile_index, ${category.id},
            '[{"x":1,"y":0},{"x":0,"y":0.1},{"x":1,"y":0}]'::jsonb
          FROM generate_series(1,1600) profile_index
        `);
        phase("profiles:done");
        phase("targets:start");
        await connection.execute(sql`
          INSERT INTO polar_analysis_targets(id,airfoil_id,physical)
          SELECT encode(sha256(jsonb_send(jsonb_build_array(profile.id, condition_index))), 'hex'), profile.id,
            jsonb_set(jsonb_set(jsonb_set(jsonb_set(template.physical,
              '{airfoilId}', to_jsonb(profile.id)), '{flow,speedMps}', to_jsonb(condition_index * 30)),
              '{derived,reynolds}', to_jsonb(condition_index * 300000)), '{derived,mach}', to_jsonb(condition_index * 30.0 / 340))
          FROM airfoils profile CROSS JOIN generate_series(1,20) condition_index
          CROSS JOIN polar_analysis_targets template
          WHERE profile.slug LIKE ${scalePrefix + "%"} AND template.id = ${first.targetId}
        `);
        phase("targets:done");
        phase("scope:start");
        await connection.execute(sql`
          INSERT INTO progressive_generation_targets(generation_id,target_id,revision_id,angles,recipes)
          SELECT ${generationId}, target.id, ${fixture.revisionId}, ARRAY[0,2]::float8[], '{}'
          FROM polar_analysis_targets target JOIN airfoils profile ON profile.id = target.airfoil_id
          WHERE profile.slug LIKE ${scalePrefix + "%"}
        `);
        phase("scope:done");
        phase("predictions:start");
        await connection.execute(sql`
          INSERT INTO neuralfoil_predictions(id,epoch_id,target_id,payload)
          SELECT target.id, ${epoch.id}, target.id, jsonb_build_object(
            'kind','prediction','method','neuralfoil','cfd_evidence',false,
            'alpha', curve.alpha, 'coefficients', curve.coefficients,
            'model',jsonb_build_object('neuralfoil','isolated-scale'),
            'geometry_fit',jsonb_build_object('rms_chord',0,'maximum_chord',0))
          FROM polar_analysis_targets target JOIN airfoils profile ON profile.id = target.airfoil_id
          CROSS JOIN (SELECT jsonb_agg(sample_index * 0.25 ORDER BY sample_index) AS alpha,
            jsonb_agg(jsonb_build_array(0.5 + sample_index * 0.01, 0.01, -0.02) ORDER BY sample_index) AS coefficients
            FROM generate_series(0,120) sample_index) curve
          WHERE profile.slug LIKE ${scalePrefix + "%"}
        `);
        phase("predictions:done");
        const scaleResponse = (diagnostics: SQL) => sql`jsonb_build_object('estimate', jsonb_build_object(
              'alpha', prediction.payload->'alpha',
              'curves', jsonb_build_object('composite', jsonb_build_object(
                'coefficients', curve.coefficients, 'lower', curve.coefficients, 'upper', curve.coefficients)),
              'publication', jsonb_build_object('primary_method',
                CASE WHEN (target.physical#>>'{flow,speedMps}')::integer % 60 = 0 THEN 'neuralfoil' ELSE 'composite' END),
              'calibration_status', 'unvalidated', 'version', 'isolated-test',
              'signature', prediction.id, 'contributors', '[]'::jsonb, 'excluded', '[]'::jsonb),
              'diagnostic_history', ${diagnostics})`;
        phase("compression-probe:start");
        await connection.execute(sql`CREATE TEMP TABLE catalog_payload_probe(period_bytes integer,response jsonb) ON COMMIT DROP`);
        await connection.execute(sql`
          INSERT INTO catalog_payload_probe
          SELECT strategy.hash_count*32, ${scaleResponse(sql`left(repeat(padding.value,strategy.repeats),131072)`)}
          FROM (SELECT prediction.id FROM neuralfoil_predictions prediction
            JOIN polar_analysis_targets target ON target.id=prediction.target_id
            JOIN airfoils profile ON profile.id=target.airfoil_id
            WHERE profile.slug LIKE ${scalePrefix + "%"} ORDER BY prediction.id LIMIT 1) chosen
          JOIN neuralfoil_predictions prediction ON prediction.id=chosen.id
          JOIN polar_analysis_targets target ON target.id=prediction.target_id
          CROSS JOIN (SELECT jsonb_agg(jsonb_build_array(0.25 + sample_index * 0.005, 0.01, -0.02) ORDER BY sample_index) AS coefficients
            FROM generate_series(0,120) sample_index) curve
          CROSS JOIN (VALUES (256,16),(96,43)) strategy(hash_count,repeats)
          CROSS JOIN LATERAL (SELECT string_agg(md5(sample_index::text),'' ORDER BY sample_index) AS value
            FROM generate_series(1,strategy.hash_count) sample_index) padding
        `);
        const compression = await connection.execute(sql`SELECT period_bytes,pg_column_size(response) AS stored_bytes,
          octet_length(response::text) AS logical_bytes,octet_length(response->>'diagnostic_history') AS diagnostic_bytes
          FROM catalog_payload_probe ORDER BY period_bytes`);
        phase("compression-probe:done", { samples: [...compression] });
        expect(compression).toHaveLength(2);
        for (const sample of compression) expect(Number(sample.diagnostic_bytes)).toBe(131072);
        expect(compression[0].logical_bytes).toBe(compression[1].logical_bytes);
        expect(Number(compression[0].stored_bytes)).toBeGreaterThan(2048);
        expect(Number(compression[0].stored_bytes)).toBeLessThan(Number(compression[1].stored_bytes));
        // Keep the 128 KiB logical payload while allowing the repeated period
        // to fit PostgreSQL 16 pglz's 4095-byte window. Both forms are measured
        // above; no row count, curve shape, or read budget is reduced.
        // Production has a fitted response for most targets. Predictions alone
        // never exercise the publication selector or its large toasted payload.
        phase("models:start");
        await connection.execute(sql`
          INSERT INTO progressive_polar_models(id,prediction_id,source_signature,request,response)
          SELECT encode(sha256(convert_to('catalog-scale-model:' || prediction.id,'UTF8')),'hex'),
            prediction.id, prediction.id, '{}',
            ${scaleResponse(sql`left(repeat(padding.value,43),131072)`)}
          FROM neuralfoil_predictions prediction
          JOIN polar_analysis_targets target ON target.id=prediction.target_id
          JOIN airfoils profile ON profile.id=target.airfoil_id
          CROSS JOIN (SELECT jsonb_agg(jsonb_build_array(0.25 + sample_index * 0.005, 0.01, -0.02) ORDER BY sample_index) AS coefficients
            FROM generate_series(0,120) sample_index) curve
          CROSS JOIN (SELECT string_agg(md5(sample_index::text),'' ORDER BY sample_index) AS value FROM generate_series(1,96) sample_index) padding
          WHERE profile.slug LIKE ${scalePrefix + "%"}
        `);
        phase("models:done");
        phase("geometry:start");
        await connection.execute(sql`
          INSERT INTO progressive_polar_geometry_verifications(model_id,source_geometry_compatible)
          SELECT model.id,true FROM progressive_polar_models model
          JOIN neuralfoil_predictions prediction ON prediction.id=model.prediction_id
          JOIN polar_analysis_targets target ON target.id=prediction.target_id
          JOIN airfoils profile ON profile.id=target.airfoil_id
          WHERE profile.slug LIKE ${scalePrefix + "%"}
        `);
        phase("geometry:done");
        phase("fit-work:start");
        await connection.execute(sql`
          INSERT INTO progressive_polar_fit_work(prediction_id,state,model_id)
          SELECT model.prediction_id,'ready',model.id FROM progressive_polar_models model
          JOIN neuralfoil_predictions prediction ON prediction.id=model.prediction_id
          JOIN polar_analysis_targets target ON target.id=prediction.target_id
          JOIN airfoils profile ON profile.id=target.airfoil_id
          WHERE profile.slug LIKE ${scalePrefix + "%"}
          ON CONFLICT (prediction_id) DO UPDATE
          SET state = EXCLUDED.state,
              model_id = EXCLUDED.model_id,
              updated_at = clock_timestamp()
        `);
        phase("fit-work:done");
        phase("storage-sample:start");
        const [modelSize] = await connection.execute(sql`
          SELECT count(*) AS model_count,min(pg_column_size(model.response)) AS stored_bytes
          FROM progressive_polar_models model JOIN neuralfoil_predictions prediction ON prediction.id=model.prediction_id
          JOIN polar_analysis_targets target ON target.id=prediction.target_id
          JOIN airfoils profile ON profile.id=target.airfoil_id WHERE profile.slug LIKE ${scalePrefix + "%"}
        `);
        expect(Number(modelSize.model_count)).toBe(32000);
        expect(Number(modelSize.stored_bytes)).toBeGreaterThan(2048);
        // The large ranking must actually have all its policy proofs. An
        // empty certificate table would only time the prediction fallback.
        const [certificates] = await connection.execute(sql`
          SELECT count(*)::int AS n FROM progressive_model_publications c
          JOIN progressive_polar_models m ON m.id=c.model_id
          JOIN neuralfoil_predictions p ON p.id=m.prediction_id
          JOIN polar_analysis_targets t ON t.id=p.target_id
          JOIN airfoils a ON a.id=t.airfoil_id
          WHERE a.slug LIKE ${scalePrefix + "%"} AND c.allowed AND c.policy_sha256=${MODEL_PUBLICATION_POLICY}
        `);
        expect(certificates.n).toBe(32000);
        const [storageSample] = await connection.execute(sql`
          WITH sample AS MATERIALIZED (
            SELECT model.response FROM progressive_polar_models model
            JOIN neuralfoil_predictions prediction ON prediction.id=model.prediction_id
            JOIN polar_analysis_targets target ON target.id=prediction.target_id
            JOIN airfoils profile ON profile.id=target.airfoil_id
            WHERE profile.slug LIKE ${scalePrefix + "%"} ORDER BY model.id LIMIT 128
          ) SELECT count(*) AS sampled_models, min(pg_column_size(response)) AS stored_min,
            avg(pg_column_size(response)) AS stored_avg,max(pg_column_size(response)) AS stored_max,
            min(octet_length(response::text)) AS logical_min,avg(octet_length(response::text)) AS logical_avg,
            max(octet_length(response::text)) AS logical_max,
            min(octet_length(response->>'diagnostic_history')) AS diagnostics_min,
            max(octet_length(response->>'diagnostic_history')) AS diagnostics_max FROM sample
        `);
        expect(Number(storageSample.sampled_models)).toBe(128);
        expect(Number(storageSample.diagnostics_min)).toBe(131072);
        expect(Number(storageSample.diagnostics_max)).toBe(131072);
        phase("storage-sample:done", { distribution: storageSample });
        const scaleProfiles = (
          await connection.execute(
            sql`SELECT id FROM airfoils WHERE slug LIKE ${scalePrefix + "%"}`,
          )
        ).map((row) => String(row.id));
        phase("analyze:start");
        await connection.execute(
          sql`ANALYZE neuralfoil_predictions, polar_analysis_targets, progressive_generation_targets, simulation_preset_revisions, airfoils, progressive_polar_models, progressive_polar_geometry_verifications, progressive_model_publications, progressive_polar_fit_work`,
        );
        phase("analyze:done");
        const setupElapsed = performance.now() - journeyStarted;
        phase("setup:complete", { setupMs: setupElapsed, budgetMs: CATALOG_SCALE_SETUP_MS });
        expect(setupElapsed).toBeLessThan(CATALOG_SCALE_SETUP_MS);
        await connection.execute(sql`SET LOCAL statement_timeout='3s'`);
        phase("query:start");
        const started = performance.now();
        const scaled = await publicProgressiveCatalog(
          connection,
          scaleProfiles,
        );
        const elapsed = performance.now() - started;
        phase("query:done", { readMs: elapsed });
        expect(scaled.metrics.size).toBe(1600);
        expect(scaled.conditions).toHaveLength(20);
        expect(
          [...scaled.metrics.values()].every(
            (metric) =>
              metric.polarCount === 20 &&
              metric.ldmax === 170 &&
              metric.source === "prediction",
          ),
        ).toBe(true);
        console.info(
          JSON.stringify({
            catalogScale: {
              profiles: 1600,
              curves: 32000,
              samplesPerCurve: 121,
              fittedModels: Number(modelSize.model_count),
              diagnosticBytesPerModel: 131072,
              minimumStoredResponseBytes: Number(modelSize.stored_bytes),
              elapsedMs: elapsed,
            },
          }),
        );
        expect(elapsed).toBeLessThan(3000);
        const app = Fastify({ logger: false });
        await registerRoutes(app);
        try {
          phase("conditions-api:start");
          const conditionsStarted = performance.now();
          const available = await app.inject({
            method: "GET",
            url: "/api/polar-conditions",
            signal: AbortSignal.timeout(3000),
          });
          const conditionsElapsed = performance.now() - conditionsStarted;
          phase("conditions-api:done", { readMs: conditionsElapsed });
          expect(available.statusCode).toBe(200);
          const availableConditions = available.json().items as Array<{ key: string }>;
          const availableKeys = new Set(availableConditions.map((condition) => condition.key));
          expect(availableConditions.length).toBeGreaterThanOrEqual(scaled.conditions.length);
          for (const condition of scaled.conditions)
            expect(availableKeys).toContain(condition.key);
          phase("ranked-api:start");
          const rankedStarted = performance.now();
          const ranked = await app.inject({
            method: "GET",
            url: `/api/airfoils?q=${scalePrefix}&sort=ldmax&dir=desc&includeSubcategories=true&includePoints=false&limit=2`,
            signal: AbortSignal.timeout(3000),
          });
          const rankedElapsed = performance.now() - rankedStarted;
          phase("ranked-api:done", { readMs: rankedElapsed });
          expect(ranked.statusCode).toBe(200);
          expect(ranked.json().items).toHaveLength(2);
          for (const item of ranked.json().items) {
            expect(item).toMatchObject({
              ldmax: 170,
              metricsSource: "prediction",
              polarCount: 20,
              points: [],
            });
          }
          for (const speed of [30, 60]) {
            const condition = scaled.conditions.find(
              (condition) => condition.speedMps === speed,
            )!;
            phase("selected-api:start", { speed });
            const response = await app.inject({
              method: "GET",
              url: `/api/airfoils?q=${scalePrefix}&sort=ldmax&dir=desc&metricConditionKey=${condition.key}&includePoints=false&limit=1`,
              signal: AbortSignal.timeout(3000),
            });
            phase("selected-api:done", { speed });
            expect(response.statusCode).toBe(200);
            const item = response.json().items[0];
            expect(item.metricsSource).toBe(
              speed === 30 ? "estimate" : "prediction",
            );
            expect(item.ldmax).toBeCloseTo(speed === 30 ? 85 : 170, 10);
            phase("detail-api:start", { speed });
            const detail = await app.inject({
              method: "GET",
              url: `/api/airfoils/${item.slug}?view=curves`,
              signal: AbortSignal.timeout(3000),
            });
            phase("detail-api:done", { speed });
            expect(detail.statusCode).toBe(200);
            const polar = detail
              .json()
              .progressivePolars.find(
                (polar: { conditionKey: string }) =>
                  polar.conditionKey === condition.key,
              );
            const curve = polar.curves.find(
              (curve: { method: string }) =>
                curve.method === polar.primaryMethod,
            );
            expect(item).toMatchObject({
              metricTargetId: polar.targetId,
              // Scale predictions use their target ID as the prediction ID.
              metricModelId: polar.primaryMethod === "neuralfoil" ? polar.targetId : polar.modelId,
              ldmax: curve.metrics.liftToDragMaximum,
              clmax: curve.metrics.liftMaximum,
              cdmin: curve.metrics.dragMinimum,
            });
          }
          console.info(
            JSON.stringify({
              catalogEndpoints: {
                conditionsMs: conditionsElapsed,
                rankedMs: rankedElapsed,
              },
            }),
          );
          expect(conditionsElapsed).toBeLessThan(3000);
          expect(rankedElapsed).toBeLessThan(3000);
        } finally {
          await app.close();
        }
        phase("cleanup:start");
        throw rollback;
      });
    throw new Error("Catalog fixture did not roll back");
  } catch (error) {
    if (error !== rollback) throw error;
  } finally {
    isolated.connection = null;
    phase("cleanup:done");
  }
}

it("uses available prediction or composite curves for catalog metrics and exact condition selection", () =>
  verifyPublicCatalog(false));

it.skipIf(process.env.RUN_CATALOG_SCALE !== "1")(
  "keeps full campaign catalog reads within their time budget",
  () => verifyPublicCatalog(true),
  CATALOG_SCALE_SETUP_MS + 120_000,
);
