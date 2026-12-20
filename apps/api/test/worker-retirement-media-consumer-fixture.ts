import type { DB } from "@aerodb/db";
import type { OriginalMediaSource } from "@aerodb/core/original-media-custody";
import { execFileSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { chmod, readFile, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import * as closed from "../../sweeper/src/closed-progressive-retention";
import { RetentionFiles } from "../../sweeper/src/retention-files";
import { retireClosedWorkerJob } from "../../sweeper/src/worker-retirement";

const hash = (value: string) =>
  createHash("sha256").update(value).digest("hex");

/** PostgreSQL autoanalyze takes a SHARE UPDATE EXCLUSIVE relation lock. That
 * lock is incompatible with the worker-retirement SHARE NOWAIT fence, so a
 * large preceding fixture can make a later custody assertion observe an
 * unrelated 55P03. Acquire the compatible SHARE lock in this fixture's outer
 * transaction first. The wait is bounded and retries only when PostgreSQL
 * identifies an autovacuum ANALYZE blocker; production NOWAIT remains in the
 * operation below. Restore the caller's lock_timeout before returning so the
 * fixture does not change later request behavior. */
export async function withResultMediaAnalyzeFence<T>(
  db: DB,
  operation: () => Promise<T>,
): Promise<T> {
  const deadline = Date.now() + 30_000;
  let last: unknown;
  let acquired = false;
  while (Date.now() < deadline) {
    try {
      await db.transaction(async (raw) => {
        const tx = raw as unknown as DB;
        const [previous] = await tx.execute<{ value: string }>(
          sql`SELECT current_setting('lock_timeout') AS value`,
        );
        if (!previous?.value) throw new Error("lock_timeout setting unavailable");
        await tx.execute(sql`SET LOCAL lock_timeout='250ms'`);
        await tx.execute(sql`LOCK TABLE result_media IN SHARE MODE`);
        await tx.execute(
          sql`SELECT set_config('lock_timeout',${previous.value},true)`,
        );
      });
      acquired = true;
      break;
    } catch (error) {
      const code =
        error && typeof error === "object" && "code" in error
          ? (error as { code?: unknown }).code
          : undefined;
      if (code !== "55P03") throw error;
      const blockers = await db.execute<{
        mode: string;
        backend_type: string | null;
        application_name: string | null;
        query: string | null;
      }>(sql`SELECT l.mode,a.backend_type,a.application_name,a.query
        FROM pg_locks l
        JOIN pg_class c ON c.oid=l.relation
        JOIN pg_namespace n ON n.oid=c.relnamespace
        LEFT JOIN pg_stat_activity a ON a.pid=l.pid
        WHERE n.nspname='public' AND c.relname='result_media'
          AND l.granted AND l.pid<>pg_backend_pid()
          AND l.mode IN ('RowExclusiveLock','ShareUpdateExclusiveLock',
            'ShareRowExclusiveLock','ExclusiveLock','AccessExclusiveLock')`);
      const autoanalyze = blockers.length > 0 && blockers.every((blocker) =>
        blocker.mode === "ShareUpdateExclusiveLock" &&
        blocker.backend_type === "autovacuum worker" &&
        /analy[sz]e/i.test(blocker.query ?? ""),
      );
      if (!autoanalyze) {
        const detail = blockers.length
          ? blockers.map((blocker) => `${blocker.mode}/${blocker.backend_type ?? "unknown"}`).join(",")
          : "no identifiable blocker";
        throw new Error(
          `result_media contention was not attributable to autoanalyze (${detail})`,
          { cause: error },
        );
      }
      last = error;
      await delay(100);
    }
  }
  if (!acquired)
    throw new Error(
      "Timed out waiting for PostgreSQL autoanalyze on result_media",
      { cause: last },
    );
  return operation();
}

/** Real PostgreSQL, registered HTTP media reads and the actual retirement stdin
 * consumer and native original-media verifier. The scientific peer is isolated
 * here; full archive/deletion acceptance remains the native and EP suites. */
export async function verifyRetirementMediaConsumer(
  db: DB,
  source: OriginalMediaSource,
  volume: string,
  failOriginalRead: (value: boolean) => void,
  preparation?: {
    sources: OriginalMediaSource[];
    selectedSources?: OriginalMediaSource[];
    extraFiles?: { path: string; sha256: string; byteSize: number }[];
    regime?: "rans" | "urans";
    replayCounter?: { count: number };
    exercise: (
      run: (
        action?: "preview" | "apply" | "recover",
        plan?: string,
      ) => Promise<{ status: string; plan: string }>,
      nativePlan: {
        mediaFiles: { path: string; sha256: string; byteSize: number }[];
      },
      report: Record<string, unknown>,
      capture: string,
    ) => Promise<void>;
  },
) {
  const sources = preparation?.sources ?? [source];
  const selectedSources = preparation?.selectedSources ?? [];
  const owner = {
    jobs: ["1", "2"] as [string, string],
    job: ["1", "3"] as [string, string],
    lock: ["1", "4"] as [string, string],
  };
  const ordinaryPlan = hash("ordinary " + source.executionId),
    science = hash("science " + source.executionId),
    media = hash("media " + source.executionId);
  const upload = randomUUID();
  const indexed = {
    assignment: source.assignmentSignature,
    sources: [{ upload }],
    workerInstance: source.sourceInstanceId,
  };
  const saved = {
    complete: true,
    outcome: "duplicate-files",
    planSha256: ordinaryPlan,
    scientificSha256: science,
    mediaSha256: media,
    verifiedArchives: 1,
    files: 1,
    bytes: 64,
  };
  const manifests: closed.ClosedProgressiveManifest[] = [
    {
      directory:
        sources[0]!.path
          .slice(`jobs/${source.executionId}/`.length)
          .split("/images/")[0] + "/evidence",
      catalogSha256: hash("catalog"),
      manifestSha256: hash("manifest"),
      manifestByteSize: 32,
      brokeredUploadId: upload,
      generation: "9007199254740993123",
      receiptHmac: hash("signed fixture"),
      regime: "urans" as const,
      keepMedia: [],
    },
  ];
  const readbacks = [
    {
      brokeredUploadId: upload,
      generation: manifests[0]!.generation,
      storedSha256: hash("archive"),
      storedByteSize: 32,
      verifiedAt: new Date().toISOString(),
      restored: {
        manifestSha256: hash("manifest"),
        memberSetSha256: hash("members"),
        memberCount: 1,
        sample: {
          path: "openfoam/log.solver",
          sha256: hash("solver"),
          byteSize: 6,
        },
      },
    },
  ];
  const plan = {
    job_id: source.executionId,
    state: "planned" as const,
    replayed: true,
    plan: ordinaryPlan,
    files: 1,
    bytes: 64,
    nativeOwner: owner,
    mediaFiles: [...sources, ...selectedSources].map((original) => ({
      path: original.path.slice(`jobs/${source.executionId}/`.length),
      sha256: original.sha256,
      byteSize: original.byteSize,
    })).concat(preparation?.extraFiles ?? []),
    workingPaths: [],
  };
  const previous = (
    await db.execute(
      sql`SELECT strip_report FROM sim_jobs WHERE id=${source.executionId}::uuid`,
    )
  )[0]!.strip_report;
  await db.execute(
    sql`UPDATE sim_jobs SET status='done',engine_state='completed' WHERE id=${source.executionId}::uuid`,
  );
  await db.execute(
    sql`UPDATE result_attempts SET status='done',regime='urans',converged=true,valid_for_polar=true WHERE id=${source.remoteAttemptId}::uuid`,
  );
  await db.execute(
    sql`UPDATE results SET status='done',current_result_attempt_id=${source.remoteAttemptId}::uuid WHERE id=${source.remoteResultId}::uuid`,
  );
  await db.execute(sql`INSERT INTO progressive_worker_archive_receipts(sim_job_id,point_content_signature,brokered_upload_id,receipt)
    VALUES(${source.executionId}::uuid,${source.pointSignature},${upload}::uuid,'{}')`);
  await db.execute(sql`INSERT INTO progressive_worker_archive_reclaims(sim_job_id,point_content_signature,completed_at,reclaimed_bytes)
    VALUES(${source.executionId}::uuid,${source.pointSignature},clock_timestamp(),0)`);
  const peer = join(volume, "retirement-preview.sh"),
    capture = join(volume, "retirement-packets.jsonl");
  const worktreeRoot = fileURLToPath(new URL("../../../", import.meta.url));
  const localPython = fileURLToPath(new URL("../../../.venv/bin/python", import.meta.url));
  const python = process.env.AIRFOILFOAM_RETENTION_PYTHON ?? (() => {
    if (existsSync(localPython)) return localPython;
    const commonGitDir = execFileSync(
      "git",
      ["rev-parse", "--path-format=absolute", "--git-common-dir"],
      { cwd: worktreeRoot },
    )
      .toString()
      .trim();
    return join(dirname(commonGitDir), ".venv/bin/python");
  })();
  const bridge = fileURLToPath(
    new URL("./fixtures/original-media-retirement-peer.py", import.meta.url),
  );
  const quote = (value: string) => "'" + value.replaceAll("'", "'\\''") + "'";
  await writeFile(
    join(volume, "retirement-science.json"),
    JSON.stringify({ sources, selectedSources, retirementPlan: hash("physical retirement") }),
  );
  await writeFile(
    peer,
    `#!/bin/sh\nexec ${quote(python)} -IB ${quote(bridge)} "$@"\n`,
  );
  await chmod(peer, 0o700);
  const previousPython = process.env.AIRFOILFOAM_RETENTION_PYTHON;
  process.env.AIRFOILFOAM_RETENTION_PYTHON = peer;
  const filePeer = vi
    .spyOn(RetentionFiles.prototype, "reclaimClosedProgressiveFiles")
    .mockResolvedValue(plan);
  const scientificPeer = vi
    .spyOn(closed, "closedProgressiveJob")
    .mockImplementation(async (_db, backend) => {
      preparation?.replayCounter && preparation.replayCounter.count++;
      await backend.reclaimClosedProgressiveFiles(
        source.executionId,
        manifests,
      );
      return {
        plan,
        points: [
          {
            attemptId: source.remoteAttemptId,
            resultId: source.remoteResultId,
            pointSignature: source.pointSignature,
            status: "done",
            regime,
          },
        ],
        readbacks,
        scientificSha256: science,
        mediaSha256: media,
        workingRead: indexed,
        settled: false,
      } as any;
    });
  const run = (
    action: "preview" | "apply" | "recover" = "preview",
    plan?: string,
  ) =>
    retireClosedWorkerJob(db, source.executionId, {
      action,
      plan,
      volume,
      timeoutMs: 10_000,
      signal: AbortSignal.timeout(45_000),
    });
  let regime: "urans" | "rans" = preparation?.regime ?? "urans";
  try {
    if (preparation) {
      if (regime === "rans") {
        delete manifests[0]!.regime;
        await db.execute(sql`UPDATE result_attempts SET regime='rans',method_key='openfoam.rans',
          stalled=false,unsteady=false,error=NULL WHERE id=${source.remoteAttemptId}::uuid`);
      }
      const report = {
        closedProgressiveFiles: saved,
        closedWorkingFileRead: indexed,
      };
      await db.execute(
        sql`UPDATE sim_jobs SET strip_report=${JSON.stringify(report)}::jsonb WHERE id=${source.executionId}::uuid`,
      );
      await preparation.exercise(run, plan, report, capture);
      return;
    }
    for (const candidate of ["urans", "rans"] as const) {
      regime = candidate;
      if (regime === "rans") delete manifests[0]!.regime;
      await db.execute(sql`UPDATE result_attempts SET regime=${regime},method_key=${`openfoam.${regime}`},
        stalled=false,unsteady=false,error=NULL WHERE id=${source.remoteAttemptId}::uuid`);
      for (const automatic of [true, false]) {
        await db.execute(sql`UPDATE sim_campaigns SET status=${automatic ? "active" : "completed"}
        WHERE id=(SELECT campaign_id FROM sim_jobs WHERE id=${source.executionId}::uuid)`);
        await db.execute(sql`UPDATE progressive_generations SET status=${automatic ? "active" : "complete"}
        WHERE campaign_id=(SELECT campaign_id FROM sim_jobs WHERE id=${source.executionId}::uuid)`);
        const report = {
          closedProgressiveFiles: {
            ...saved,
            ...(automatic
              ? {
                  automaticVerification: {
                    state: "verified",
                    owner,
                    restoreSha256: hash("restored"),
                  },
                }
              : {}),
          },
          closedWorkingFileRead: indexed,
        };
        await db.execute(
          sql`UPDATE sim_jobs SET strip_report=${JSON.stringify(report)}::jsonb WHERE id=${source.executionId}::uuid`,
        );
        const result = await run();
        expect(result.status).toBe("planned");
        const packet = JSON.parse(
          (await readFile(capture, "utf8")).trim().split("\n").at(-1)!,
        );
        expect(packet.originalMedia).toHaveLength(1);
        expect(packet.originalMedia[0].receipt.source).toEqual(source);
        expect(packet.originalMedia[0].readback.challengeId).toBe(
          packet.originalMedia[0].challengeId,
        );
        expect(packet.manifests).toEqual(manifests);
        expect(packet.readbacks).toEqual(readbacks);
        expect(
          (
            await db.execute(
              sql`SELECT strip_report FROM sim_jobs WHERE id=${source.executionId}::uuid`,
            )
          )[0]!.strip_report,
        ).toEqual(report);
        const nativeBefore = await readFile(capture);
        for (const [change, restore] of [
          [
            sql`UPDATE result_attempts SET valid_for_polar=false WHERE id=${source.remoteAttemptId}::uuid`,
            sql`UPDATE result_attempts SET valid_for_polar=true WHERE id=${source.remoteAttemptId}::uuid`,
          ],
          [
            sql`UPDATE result_attempts SET converged=false WHERE id=${source.remoteAttemptId}::uuid`,
            sql`UPDATE result_attempts SET converged=true WHERE id=${source.remoteAttemptId}::uuid`,
          ],
          [
            sql`UPDATE results SET current_result_attempt_id=NULL WHERE id=${source.remoteResultId}::uuid`,
            sql`UPDATE results SET current_result_attempt_id=${source.remoteAttemptId}::uuid WHERE id=${source.remoteResultId}::uuid`,
          ],
          [
            sql`UPDATE sim_jobs SET status='running' WHERE id=${source.executionId}::uuid`,
            sql`UPDATE sim_jobs SET status='done' WHERE id=${source.executionId}::uuid`,
          ],
          [
            sql`UPDATE progressive_worker_archive_reclaims SET completed_at=NULL,reclaimed_bytes=NULL WHERE sim_job_id=${source.executionId}::uuid`,
            sql`UPDATE progressive_worker_archive_reclaims SET completed_at=clock_timestamp(),reclaimed_bytes=0 WHERE sim_job_id=${source.executionId}::uuid`,
          ],
        ]) {
          await db.execute(change!);
          await expect(run()).rejects.toThrow();
          await db.execute(restore!);
          expect(await readFile(capture)).toEqual(nativeBefore);
        }
        if (regime === "rans") {
          for (const [change, restore] of [
            [
              sql`UPDATE result_attempts SET stalled=true WHERE id=${source.remoteAttemptId}::uuid`,
              sql`UPDATE result_attempts SET stalled=false WHERE id=${source.remoteAttemptId}::uuid`,
            ],
            [
              sql`UPDATE result_attempts SET unsteady=true WHERE id=${source.remoteAttemptId}::uuid`,
              sql`UPDATE result_attempts SET unsteady=false WHERE id=${source.remoteAttemptId}::uuid`,
            ],
            [
              sql`UPDATE result_attempts SET status='failed' WHERE id=${source.remoteAttemptId}::uuid`,
              sql`UPDATE result_attempts SET status='done' WHERE id=${source.remoteAttemptId}::uuid`,
            ],
            [
              sql`UPDATE result_attempts SET method_key='openfoam.urans' WHERE id=${source.remoteAttemptId}::uuid`,
              sql`UPDATE result_attempts SET method_key='openfoam.rans' WHERE id=${source.remoteAttemptId}::uuid`,
            ],
            [
              sql`UPDATE result_attempts SET error='retained diagnostic' WHERE id=${source.remoteAttemptId}::uuid`,
              sql`UPDATE result_attempts SET error=NULL WHERE id=${source.remoteAttemptId}::uuid`,
            ],
            [
              sql`UPDATE result_attempts SET engine_job_id=${randomUUID()} WHERE id=${source.remoteAttemptId}::uuid`,
              sql`UPDATE result_attempts SET engine_job_id=${source.executionId} WHERE id=${source.remoteAttemptId}::uuid`,
            ],
            [
              sql`UPDATE results SET engine_case_slug='foreign-case' WHERE id=${source.remoteResultId}::uuid`,
              sql`UPDATE results SET engine_case_slug=${source.caseSlug} WHERE id=${source.remoteResultId}::uuid`,
            ],
            [
              sql`UPDATE results SET sim_job_id=NULL WHERE id=${source.remoteResultId}::uuid`,
              sql`UPDATE results SET sim_job_id=${source.executionId}::uuid WHERE id=${source.remoteResultId}::uuid`,
            ],
            [
              sql`UPDATE result_media SET storage_key=${`jobs/${randomUUID()}/cases/${source.caseSlug}/a0/images/pressure.png`}
                WHERE id=${source.mediaId}::uuid`,
              sql`UPDATE result_media SET storage_key=${source.path} WHERE id=${source.mediaId}::uuid`,
            ],
          ]) {
            await db.execute(change!);
            await expect(run()).rejects.toThrow();
            await db.execute(restore!);
            expect(await readFile(capture)).toEqual(nativeBefore);
          }
          for (const state of [
            "needs_urans",
            "rejected",
            "superseded_by_urans",
          ] as const) {
            await db.execute(sql`INSERT INTO result_classifications(result_id,result_attempt_id,airfoil_id,
              simulation_preset_revision_id,aoa_deg,regime,classifier_version,state)
            SELECT result_id,id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,'retirement-fixture',${state}
            FROM result_attempts WHERE id=${source.remoteAttemptId}::uuid`);
            await expect(run()).rejects.toThrow();
            await db.execute(
              sql`DELETE FROM result_classifications WHERE result_attempt_id=${source.remoteAttemptId}::uuid`,
            );
            expect(await readFile(capture)).toEqual(nativeBefore);
          }
        }
        scientificPeer.mockRejectedValueOnce(
          Error("authenticated science archive unavailable"),
        );
        await expect(run()).rejects.toThrow(/science archive/);
        expect(await readFile(capture)).toEqual(nativeBefore);
        const originalPath = join(volume, source.path),
          originalBytes = await readFile(originalPath);
        await writeFile(originalPath, Buffer.alloc(originalBytes.length));
        try {
          await withResultMediaAnalyzeFence(db, () =>
            expect(run()).rejects.toThrow(/Original media proof refused/),
          );
        } finally {
          await writeFile(originalPath, originalBytes);
        }
        expect(await readFile(capture)).toEqual(nativeBefore);
        failOriginalRead(true);
        try {
          await expect(run()).rejects.toThrow();
        } finally {
          failOriginalRead(false);
        }
        expect(await readFile(capture)).toEqual(nativeBefore);
      }
    }
  } finally {
    scientificPeer.mockRestore();
    filePeer.mockRestore();
    if (previousPython === undefined)
      delete process.env.AIRFOILFOAM_RETENTION_PYTHON;
    else process.env.AIRFOILFOAM_RETENTION_PYTHON = previousPython;
    await db.execute(
      sql`UPDATE sim_jobs SET strip_report=${JSON.stringify(previous)}::jsonb WHERE id=${source.executionId}::uuid`,
    );
  }
}
