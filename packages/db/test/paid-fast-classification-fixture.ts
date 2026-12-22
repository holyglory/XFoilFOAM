import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { expect,vi } from "vitest";
import type { DB } from "../src/client";
import type { ProgressiveRemoteEvidenceDelivery } from "../src/progressive-remote-evidence-receipts";
import { settleProgressiveCfdExecution } from "../src/progressive-cfd-settlement";
import { releaseResultClaimsForJob } from "../src/result-claim-lifecycle";
import { fastRansCreditSql } from "../src/progressive-fast-rans-credit";
import * as classification from "../../../apps/sweeper/src/progressive-retained-classification";
import * as polarCache from "../src/polar-cache";
import * as dbExports from "../src/index";
import { settleProgressiveRemoteJob } from "../../../apps/sweeper/src/progressive-remote-settlement";
import { retireSettledProgressivePromise } from "../../../apps/sweeper/src/progressive-remote-lease-retirement";
import { recheckPaidFastEvidence } from "../../../apps/sweeper/src/paid-fast-evidence-recheck";
import { parsePaidFastEvidenceRecheckCli } from "../../../apps/sweeper/src/paid-fast-evidence-recheck-cli";
import { pilotFixture } from "./progressive-targeted-diagnostic-recovery-fixture";

type Delivery=ProgressiveRemoteEvidenceDelivery & {resultAttemptId:string};

export async function verifyPaidFastClassificationRace(db: DB, delivery: Delivery) {
  const executionId=delivery.engineJobId;
  const refresh=polarCache.refreshPolarClassificationsForJob;
  const delayed=vi.spyOn(classification,'classifyRetainedProgressiveEvidence').mockResolvedValue(0);
  const delayedPublication=vi.spyOn(polarCache,'refreshPolarClassificationsForJob').mockResolvedValue([]);
  try {
    expect(await settleProgressiveRemoteJob(db,executionId)).toMatchObject({kind:'waiting',reason:'classification'});
    expect(await db.execute(sql`SELECT job."ingestedAt",attempt.outcome,unit.state
      FROM sim_jobs job JOIN progressive_cfd_attempts attempt ON attempt.sim_job_id=job.id
      JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id WHERE job.id=${executionId}::uuid`))
      .toEqual([{ingestedAt:null,outcome:'running',state:'leased'}]);
    await pilotFixture.rollback(db,'a provisional missing-scheme verdict cannot spend the paid claim',async tx=>{
      const [job]=await tx.execute(sql`SELECT airfoil_id,simulation_preset_revision_id FROM sim_jobs WHERE id=${executionId}::uuid`);
      await refresh(tx,String(job.airfoil_id),String(job.simulation_preset_revision_id),executionId);
      await tx.execute(sql`UPDATE result_classifications SET state='rejected',reasons=ARRAY['rans-unverified-momentum-scheme']
        WHERE result_attempt_id=${delivery.resultAttemptId}::uuid`);
      const unverified=vi.spyOn(dbExports,'steadySchemeStatusSql').mockReturnValue(sql`'unverified'`);
      try {
        expect(await settleProgressiveRemoteJob(tx,executionId)).toMatchObject({kind:'waiting',reason:'classification'});
        expect(await tx.execute(sql`SELECT "ingestedAt" FROM sim_jobs WHERE id=${executionId}::uuid`)).toEqual([{ingestedAt:null}]);
      } finally { unverified.mockRestore(); }
    });
  } finally { delayed.mockRestore();delayedPublication.mockRestore(); }
  expect(await settleProgressiveRemoteJob(db,executionId)).toMatchObject({kind:'settled',counts:{complete:1,gaps:0,retry:0}});
  expect(await db.execute(sql`SELECT raw.id FROM result_attempts raw JOIN results cell ON cell.current_result_attempt_id=raw.id
    WHERE raw.id=${delivery.resultAttemptId}::uuid`)).toHaveLength(1);
}

export async function verifyFailedPaidFastEvidenceRecheck(db: DB, delivery: Delivery) {
  const previous=process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
  process.env.AIRFOILFOAM_DEPLOYMENT_ROLE='hub';
  try { await verifyFailedPaidFastEvidenceRecheckOnHub(db,delivery); }
  finally {
    if (previous===undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE=previous;
  }
}

async function verifyFailedPaidFastEvidenceRecheckOnHub(db: DB, delivery: Delivery) {
  const executionId=delivery.engineJobId;
  // Reproduce the old ordering with the same low-level settlement that used
  // to run before classification. Reports, raw points and custody are real
  // fixture deliveries through the API; no accepted evidence is fabricated.
  await db.execute(sql`UPDATE sim_jobs SET status='done',engine_state='completed',"ingestedAt"=clock_timestamp(),
    "finishedAt"=clock_timestamp(),ingest_lease_token=NULL,ingest_lease_expires_at=NULL WHERE id=${executionId}::uuid`);
  await releaseResultClaimsForJob(db,executionId,['queued','running']);
  await retireSettledProgressivePromise(db,executionId);
  expect(await settleProgressiveCfdExecution(db,executionId)).toMatchObject({complete:0,gaps:1,retry:0});
  const [claim]=await db.execute(sql`SELECT attempt.token,unit.id FROM progressive_cfd_attempts attempt
    JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id WHERE attempt.sim_job_id=${executionId}::uuid`);
  const input={executionId,unitId:String(claim.id),attemptToken:String(claim.token),resultAttemptId:delivery.resultAttemptId,mode:'dry-run' as const};
  const args=[input.executionId,input.unitId,input.attemptToken,input.resultAttemptId];
  expect(parsePaidFastEvidenceRecheckCli(args)).toEqual(input);
  for (const tail of [['--apply'],['--apply','0'.repeat(64),'extra'],['--dry-run','0'.repeat(64)],['--open-window'],['--dry-run','--start']])
    expect(()=>parsePaidFastEvidenceRecheckCli([...args,...tail])).toThrow();
  const snapshot=()=>db.execute(sql`SELECT to_jsonb(raw) AS raw,to_jsonb(job) AS job,to_jsonb(attempt) AS claim,to_jsonb(unit) AS unit,
    to_jsonb(cell) AS cell,(SELECT jsonb_agg(to_jsonb(c) ORDER BY c.id) FROM result_classifications c
      WHERE c.result_attempt_id=raw.id OR c.result_id=cell.id) AS classifications,
    (SELECT jsonb_agg(to_jsonb(s) ORDER BY s.unit_id) FROM progressive_fast_wake_claims s WHERE s.unit_id=unit.id) AS spent,
    (SELECT jsonb_agg(to_jsonb(w) ORDER BY w.id) FROM registered_short_work_only_windows w
      WHERE w.solver_id=${delivery.solverId}::uuid) AS windows
    FROM result_attempts raw JOIN sim_jobs job ON job.id=raw.sim_job_id JOIN results cell ON cell.id=raw.result_id
    JOIN progressive_cfd_attempts attempt ON attempt.sim_job_id=job.id JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
    WHERE raw.id=${delivery.resultAttemptId}::uuid`);
  const before=await snapshot();
  expect(before[0]).toMatchObject({classifications:null,claim:{outcome:'failed'},unit:{state:'gap'},cell:{current_result_attempt_id:null}});
  await pilotFixture.rollback(db,'ingested stage-2 verifier classifies but never reopens a claim',async tx=>{
    expect(await classification.classifyRetainedProgressiveEvidence(tx,{jobIds:[executionId]})).toBe(1);
    expect(await tx.execute(sql`SELECT attempt.outcome,unit.state FROM progressive_cfd_attempts attempt
      JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id WHERE attempt.token=${input.attemptToken}::uuid`))
      .toEqual([{outcome:'failed',state:'gap'}]);
  });
  expect(await snapshot()).toEqual(before);
  const preview=await recheckPaidFastEvidence(db,input);
  expect(preview).toMatchObject({result:'eligible',fullFastCredit:true,newAttempts:0,addedActiveSeconds:0});
  expect(await snapshot()).toEqual(before);
  expect(await recheckPaidFastEvidence(db,input)).toEqual(preview);
  await expect(recheckPaidFastEvidence(db,{...input,mode:'apply',expectedSignature:'0'.repeat(64)})).rejects.toThrow('changed');
  expect(await snapshot()).toEqual(before);
  const mutations=[
    ['active campaign',sql`UPDATE sim_campaigns SET status='active' WHERE id=(SELECT campaign_id FROM sim_jobs WHERE id=${executionId}::uuid)`],
    ['owned unit',sql`UPDATE progressive_cfd_units SET lease_owner='competing-owner' WHERE id=${input.unitId}::uuid`],
    ['occupied cell',sql`UPDATE results SET sim_job_id=${executionId}::uuid WHERE id=(SELECT result_id FROM result_attempts WHERE id=${input.resultAttemptId}::uuid)`],
    ['obsolete epoch',sql`UPDATE calculation_epochs SET current=false WHERE id=(SELECT epoch_id FROM progressive_generations
      WHERE id=(SELECT generation_id FROM progressive_work WHERE id=(SELECT work_id FROM progressive_cfd_units WHERE id=${input.unitId}::uuid)))`],
    ['superseded archive',sql`UPDATE solver_evidence_archives SET state='superseded',"supersededAt"=clock_timestamp()
      WHERE result_attempt_id=${input.resultAttemptId}::uuid`],
  ] as const;
  for (const [label,query] of mutations) await pilotFixture.rollback(db,label,async tx=>{
    await tx.execute(query);
    await expect(recheckPaidFastEvidence(tx,input),label).rejects.toThrow();
  });
  for (const field of ['first_order_fallback','unsteady','stalled'] as const)
    await pilotFixture.rollback(db,`retained scalar ${field} must still pass full credit`,async tx=>{
      await pilotFixture.shadow(tx,'result_attempts');
      await tx.execute(sql`UPDATE pg_temp.result_attempts SET ${sql.identifier(field)}=true WHERE id=${input.resultAttemptId}::uuid`);
      await expect(recheckPaidFastEvidence(tx,input)).rejects.toThrow();
    });
  await expect(recheckPaidFastEvidence(db,{...input,resultAttemptId:randomUUID()})).rejects.toThrow();
  expect(await snapshot()).toEqual(before);
  const applied=await recheckPaidFastEvidence(db,{...input,mode:'apply',expectedSignature:preview.reviewSha256});
  expect(applied).toMatchObject({result:'rechecked',fullFastCredit:true,newAttempts:0,addedActiveSeconds:0});
  const [after]=await snapshot();
  expect(after).toMatchObject({raw:before[0].raw,job:before[0].job,spent:before[0].spent,windows:before[0].windows,
    claim:{...before[0].claim as object,outcome:'complete',error:null},
    unit:{...before[0].unit as object,state:'complete',error:null},cell:{current_result_attempt_id:input.resultAttemptId,status:'done'}});
  expect(await db.execute(sql`SELECT ${fastRansCreditSql()} AS credited FROM progressive_cfd_units unit
    JOIN progressive_work work ON work.id=unit.work_id JOIN progressive_generations generation ON generation.id=work.generation_id
    WHERE unit.id=${input.unitId}::uuid`)).toEqual([{credited:true}]);
  const completed=await snapshot();
  await expect(recheckPaidFastEvidence(db,{...input,mode:'apply',expectedSignature:preview.reviewSha256})).rejects.toThrow();
  expect(await snapshot()).toEqual(completed);
}
