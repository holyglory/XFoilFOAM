import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { analysisContentHash } from "./analysis-target";
import type { AttemptEvidenceArchiveReader } from "./attempt-evidence-reader";
import { assertProgressiveStorageEvidenceRecoveryHost } from "./progressive-storage-recovery-scope";
import { withRequiredPreparedRemoteReportReads } from "./progressive-report-reader";
import { diagnosticJson, targetedDiagnosticTransaction, type DiagnosticRow } from "./progressive-targeted-diagnostic-state";
import { exhaustedGroupBlockers, proveExhaustedGroup, readExhaustedGroup, requireExhausted, type ExhaustedGroup } from "./progressive-fast-exhausted-claims-proof";

const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i;
const SHA = /^[a-f0-9]{64}$/;
const KIND = "progressive-fast-exhausted-claims-gap-v1";
const MAX_UNITS = 128;

export interface FastExhaustedClaimsInput {
  campaignId: string;
  generationId: string;
  expectedCount: number;
  unitIds: string[];
  apply?: boolean;
  expectedSignature?: string;
}

export function validateFastExhaustedClaimsInput(input: FastExhaustedClaimsInput) {
  requireExhausted(UUID.test(input.campaignId) && UUID.test(input.generationId) &&
    Number.isSafeInteger(input.expectedCount) && input.expectedCount>0 && input.expectedCount<=MAX_UNITS &&
    Array.isArray(input.unitIds) && input.unitIds.length===input.expectedCount &&
    input.unitIds.every(id => typeof id==="string" && UUID.test(id)) &&
    new Set(input.unitIds.map(id => id.toLowerCase())).size===input.expectedCount,
  "requires a unique exact allowlist of 1–128 reviewed unit IDs and one campaign/generation");
  requireExhausted(input.expectedSignature===undefined || SHA.test(input.expectedSignature), "invalid reviewed proof hash");
  requireExhausted(!input.apply || input.expectedSignature, "apply requires a separately reviewed dry-run proof hash");
  return { campaignId:input.campaignId.toLowerCase(),generationId:input.generationId.toLowerCase(),
    expectedCount:input.expectedCount,unitIds:input.unitIds.map(id => id.toLowerCase()).sort() };
}

async function readGroups(db: DB, chosen: ReturnType<typeof validateFastExhaustedClaimsInput>, lock: boolean, signal?: AbortSignal) {
  signal?.throwIfAborted();
  await assertProgressiveStorageEvidenceRecoveryHost(db);
  const rows = await db.execute<DiagnosticRow>(sql`SELECT unit.id,work.generation_id,generation.campaign_id,
      plan.parent_job_id FROM progressive_cfd_units unit
    JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    LEFT JOIN progressive_cfd_recovery_plans plan ON plan.unit_id=unit.id AND plan.ordinal=1
    WHERE unit.id IN (${sql.join(chosen.unitIds.map(id => sql`${id}::uuid`),sql`, `)}) ORDER BY unit.id`);
  requireExhausted(rows.length===chosen.expectedCount && rows.every(row => row.parent_job_id &&
    row.campaign_id===chosen.campaignId && row.generation_id===chosen.generationId),
  "reviewed IDs, original plan parent, campaign or generation changed");
  const parents = [...new Set<string>(rows.map(row => String(row.parent_job_id)))].sort();
  const groups: ExhaustedGroup[] = [];
  let members = 0;
  for (const parentId of parents) {
    signal?.throwIfAborted();
    const group = await readExhaustedGroup(db,parentId,chosen.unitIds,lock,signal);
    members += group.members.length;
    requireExhausted(members<=2048, "work membership exceeds the bounded review ceiling");
    requireExhausted(group.state.context?.generation.id===chosen.generationId &&
      group.state.campaign?.id===chosen.campaignId, "parent group changed current generation or campaign");
    groups.push(group);
  }
  requireExhausted(groups.reduce((count,group) => count+group.candidates.length,0)===chosen.expectedCount,
    "reviewed unit ownership is missing or duplicated across original parents");
  return diagnosticJson(groups);
}

/** An explicit operator only: it is not called by admission or settlement.
 * It closes exhausted FAST work as gaps without spending or granting a retry.
 * All cold authentication precedes the one compare-and-swap transaction. */
export async function settleProgressiveFastExhaustedClaims(db: DB, input: FastExhaustedClaimsInput,
  options: { attemptReader?: AttemptEvidenceArchiveReader; signal?: AbortSignal } = {}) {
  const chosen = validateFastExhaustedClaimsInput(input);
  options.signal?.throwIfAborted();
  const reviewed = new Set(chosen.unitIds);
  const prepared = await targetedDiagnosticTransaction(db,tx => readGroups(tx,chosen,false,options.signal));
  const heldGroups = prepared.flatMap(group => {
    const blockers = exhaustedGroupBlockers(group,reviewed);
    return blockers.length ? [{ workId:String(group.state.context!.work.id),blockingUnitIds:blockers,
      reviewedUnitIds:group.candidates.map(row => String(row.id)) }] : [];
  });
  const heldWorks = new Set(heldGroups.map(group => group.workId));
  const eligibleUnitIds = prepared.filter(group => !heldWorks.has(String(group.state.context!.work.id)))
    .flatMap(group => group.candidates.map(row => String(row.id))).sort();
  const sourceSignatures: string[] = [];
  for (const group of prepared) if (!heldWorks.has(String(group.state.context!.work.id)))
    sourceSignatures.push(await proveExhaustedGroup(db,group,options));
  options.signal?.throwIfAborted();
  if (heldGroups.length) {
    requireExhausted(!input.apply, "incomplete work groups remain held; review a new exact complete subset");
    return { kind:KIND,mode:"dry-run" as const,eligible:eligibleUnitIds.length,transitioned:0,
      unitIds:eligibleUnitIds,heldGroups,scopeSignature:null };
  }
  const scopeSignature = analysisContentHash({ kind:KIND,selection:chosen,groups:prepared,sourceSignatures });
  requireExhausted(input.expectedSignature===undefined || input.expectedSignature===scopeSignature,
    "reviewed source, plan, membership or state changed; nothing was applied");

  return withRequiredPreparedRemoteReportReads(() => targetedDiagnosticTransaction(db,async tx => {
    const current = await readGroups(tx,chosen,true,options.signal);
    requireExhausted(analysisContentHash(current)===analysisContentHash(prepared),
      "prepared proof changed before the guarded transaction; nothing was applied");
    // The pinned snapshot includes every work member, job, claim, native stop,
    // immutable request/recipe, accounting proof and report publisher. No cold
    // I/O or ordinary settlement runs while these locks are held.
    if (!input.apply) return { kind:KIND,mode:"dry-run" as const,eligible:chosen.expectedCount,transitioned:0,
      unitIds:chosen.unitIds,heldGroups:[],scopeSignature };
    options.signal?.throwIfAborted();
    const transitioned = await tx.execute(sql`UPDATE progressive_cfd_units unit
      SET state='gap',retry_after=NULL
      WHERE unit.id IN (${sql.join(chosen.unitIds.map(id => sql`${id}::uuid`),sql`, `)})
        AND unit.state='pending' AND unit.lease_token IS NULL AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
      RETURNING unit.id`);
    requireExhausted(transitioned.length===chosen.expectedCount, "atomic transition count changed");
    options.signal?.throwIfAborted();
    return { kind:KIND,mode:"apply" as const,eligible:chosen.expectedCount,transitioned:transitioned.length,
      unitIds:chosen.unitIds,heldGroups:[],scopeSignature };
  }));
}
