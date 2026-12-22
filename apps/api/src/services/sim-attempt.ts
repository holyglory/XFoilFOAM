import { airfoils, crossedWallSql, publicSimAttemptVisibleSql, resultAttempts, results } from "@aerodb/db";
import { and, eq, isNull, or, sql } from "drizzle-orm";
import { db } from "../db";

export { publicSimAttemptVisibleSql };

/** Resolve an explicit pair without falling back to the selected or a sibling attempt.
 * Reads without an attempt continue to use only the selected generation. */
export async function resolvePublicMediaAttempt(
  resultId: string,
  resultAttemptId?: string,
): Promise<{ id: string; resultAttemptId: string | null } | null> {
  const [row] = await db
    .select({
      id: results.id,
      resultAttemptId: resultAttempts.id,
    })
    .from(results)
    .leftJoin(
      resultAttempts,
      and(
        eq(resultAttempts.id, resultAttemptId ?? results.currentResultAttemptId),
        eq(resultAttempts.resultId, results.id),
        eq(resultAttempts.airfoilId, results.airfoilId),
        sql`${resultAttempts.bcId} IS NOT DISTINCT FROM ${results.bcId}`,
        sql`${resultAttempts.simulationPresetRevisionId} IS NOT DISTINCT FROM ${results.simulationPresetRevisionId}`,
        eq(resultAttempts.aoaDeg, results.aoaDeg),
      ),
    )
    .leftJoin(airfoils, eq(airfoils.id, results.airfoilId))
    .where(and(
      eq(results.id, resultId),
      resultAttemptId ? undefined : sql`NOT ${crossedWallSql(results.currentResultAttemptId)}`,
      resultAttemptId
        ? or(
            eq(resultAttempts.id, results.currentResultAttemptId),
            and(
              eq(airfoils.id, results.airfoilId),
              isNull(airfoils.archivedAt),
              isNull(airfoils.deletedAt),
              publicSimAttemptVisibleSql(resultId, resultAttemptId),
            ),
          )
        : undefined,
    ))
    .limit(1);
  if (!row || (resultAttemptId && row.resultAttemptId !== resultAttemptId)) return null;
  return row;
}
