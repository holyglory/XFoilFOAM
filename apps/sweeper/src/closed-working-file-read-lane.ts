import type { DB } from "@aerodb/db";
import type { Sql } from "@aerodb/db/client";
import { sql } from "drizzle-orm";
import { registerClosedWorkingFileRead } from "./closed-progressive-retention";
import { FileRetentionHold, RetentionFiles } from "./retention-files";

type Candidate = { job: string; plan: string };
export type ClosedWorkingFileReadReceipt = {
  version: 1;
  kind: "closed-working-file-read";
  job: string;
  status: "registered";
  plan: string;
  files: number;
  sources: number;
};

/** Registers metadata only; the registrar always uses a read-only completed replay. */
export async function registerClosedWorkingFileCandidate(
  db: DB, candidate: Candidate, signal: AbortSignal, volume: string, retentionSql?: Sql,
): Promise<ClosedWorkingFileReadReceipt | null> {
  if (signal.aborted) return null;
  const deadline = AbortSignal.any([signal, AbortSignal.timeout(20 * 60_000)]);
  try {
    const peer = new RetentionFiles(volume, deadline);
    if (!peer.available()) throw new FileRetentionHold("Working-file reader unavailable");
    const read = await registerClosedWorkingFileRead(db, peer, candidate.job, candidate.plan, deadline, false, 30_000, retentionSql);
    await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report-'closedWorkingFileReadRetry'
      WHERE id=${candidate.job}::uuid AND strip_report#>>'{closedProgressiveFiles,planSha256}'=${candidate.plan}
        AND strip_report#>>'{closedWorkingFileRead,plan}'=${read.plan}`);
    return { version: 1, kind: "closed-working-file-read", job: candidate.job, status: "registered",
      plan: read.plan, files: read.files, sources: read.sources.length };
  } catch (error) {
    if (signal.aborted) return null;
    const message = error instanceof Error ? error.message : "";
    const phase = error instanceof FileRetentionHold || /archive|restore|readback|native|reader|byte|member/i.test(message)
      ? "read" : "proof";
    const reason = deadline.aborted ? "timeout" : phase === "read" ? "archive or local read" : "signed proof or database";
    const attempts = sql`CASE WHEN strip_report#>>'{closedWorkingFileReadRetry,plan}'=${candidate.plan}
      THEN greatest(0,least(6,coalesce((strip_report#>>'{closedWorkingFileReadRetry,attempts}')::int,0))) ELSE 0 END`;
    // One attempt per turn, exponential cooldown capped at 16 hours. Rotate
    // attempted candidates behind never-tried work; failures cannot pin the lane.
    await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report ||
      jsonb_build_object('closedWorkingFileReadRetry',jsonb_build_object(
        'plan',${candidate.plan}::text,'phase',${phase}::text,'reason',${reason}::text,
        'attempts',least(6,(${attempts})+1),
        'attemptedAt',clock_timestamp(),'after',clock_timestamp()+interval '30 minutes' *
          power(2,least(5,(${attempts})))))
      WHERE id=${candidate.job}::uuid AND stripped_at IS NULL
        AND strip_report#>>'{closedProgressiveFiles,planSha256}'=${candidate.plan}
        AND NOT (strip_report ? 'closedWorkingFileRead')`);
    console.warn(JSON.stringify({component:"remote-workspace-retention",operation:"closed-working-file-read",
      job:candidate.job,phase,held:reason}));
    return null;
  }
}
