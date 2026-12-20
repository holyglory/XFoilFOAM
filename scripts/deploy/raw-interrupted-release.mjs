// Private one-shot HZ working-file release peer. Imported only by the
// separately packaged operator, never by registration or ordinary retirement.
import { createHash } from "node:crypto";
import { isDeepStrictEqual as same } from "node:util";

const need = ok => { if (!ok) throw Error("Raw working-file authority refused"); };
const hash = value => createHash("sha256").update(value).digest("hex");
const sha = /^[a-f0-9]{64}$/;
const time = /^\d{4}-\d\d-\d\dT(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,6})?(?:Z|[+-]\d\d:\d\d)$/;

// The registered scalar reader contracts also include non-canonical URLs,
// evidenceBase, caches and encoded paths. With no source-owned results, any
// reference to this UUID (even through another engine) is a hard exclusion.
// Never load a provider URL or opaque report into a diagnostic or receipt.
const paths = {
  result_media: ["storage_key", "engine_url"],
  solver_evidence_artifacts: ["storage_key", "engine_url", "metadata->>'evidenceBase'"],
  field_render_cache: ["storage_key", "engine_url"],
  remote_asset_references: ["local_storage_key", "cached_storage_key", "remote_download_url", "remote_render_url"],
  solver_evidence_orphan_quarantines: ["evidence_path"],
  solver_evidence_incomplete_quarantines: ["evidence_path"],
  result_media_storage_bindings: ["local_storage_key"],
  registered_worker_original_media: ["original_path"],
};

async function noAliases(tx, sql, id) {
  // Plain, absolute and dot-segment paths still contain the UUID. Bound
  // percent-encoded exceptions separately and refuse unresolved aliases.
  const tests = Object.entries(paths).map(([table, columns]) =>
    sql`EXISTS(SELECT FROM ${sql.identifier(table)} WHERE ${sql.join(columns.map(c =>
      sql`strpos(${sql.raw(c)},${id})>0`),sql` OR `)})`);
  const [plain] = await tx.execute(sql`SELECT ${sql.join(tests,sql` OR `)} AS hit`);
  need(plain.hit === false);
  for (const [table, columns] of Object.entries(paths)) {
    const field = c => sql.raw(c);
    // Keep the 0261 expression-index predicates for the six reader tables.
    const candidates = columns.map(c => sql`(${field(c)}) ~ '(processor|%)'`);
    const encoded = columns.map(c => sql`strpos(${field(c)},'%')>0`);
    const rows = await tx.execute(sql`SELECT path FROM ${sql.identifier(table)}
      CROSS JOIN LATERAL unnest(ARRAY[${sql.join(columns.map(field),sql`,`)}]) AS f(path)
      WHERE (${sql.join(candidates,sql` OR `)}) AND (${sql.join(encoded,sql` OR `)})
        AND strpos(path,'%')>0 LIMIT 4097`);
    need(rows.length <= 4096);
    for (const row of rows) {
      let value = row.path;
      need(value.length <= 8192);
      for (let i=0; value.includes("%"); i++) {
        need(i < 32);
        value = decodeURIComponent(value);
        need(!value.toLowerCase().includes(id));
      }
    }
  }
  const [registration] = await tx.execute(sql`SELECT EXISTS(SELECT FROM sim_jobs
    WHERE strip_report ?| ARRAY['closedProcessorFileRead','closedWorkingFileRead','processorRegistered']
      AND (id=${id}::uuid OR strpos(strip_report::text,${id})>0 OR strpos(strip_report::text,'%')>0)) AS held`);
  need(!registration.held);
}

const noEvidence = [
  "progressive_worker_evidence_attempts", "progressive_worker_hub_receipts", "progressive_worker_delivery_failures",
  "progressive_worker_archive_deliveries", "progressive_worker_archive_reclaims", "progressive_worker_archive_receipts",
  "progressive_worker_evidence_delivery_claims", "progressive_worker_report_conflicts",
  "progressive_remote_report_sources", "progressive_remote_evidence_receipts", "progressive_remote_diagnostic_receipts",
  "progressive_historical_raw_archives", "progressive_ingestion_ownership_recoveries", "progressive_publication_recoveries",
  "attempt_evidence_archives", "sim_precalc_obligation_attempts", "sim_urans_requests", "sim_urans_verify_queue",
];

async function negatives(tx, sql, q, input, committed) {
  const b = input.scope.binding, id = b.engineJobId, hub = input.role === "hub";
  const request = input.terminalReport, state = request.status.state;
  const tokens = JSON.stringify(b.units.map(u=>u.token));
  const assignment = JSON.stringify(b.units);
  const own = sql`SELECT token::uuid FROM jsonb_array_elements_text(${tokens}::jsonb) AS u(token)`;
  const continuation = ["engineRequest", "remoteProgressiveExecution,request"].map(key => {
    const source = sql.raw(`request_payload#>>'{${key},continue_from,engine_job_id}'`);
    return sql`NOT EXISTS(SELECT FROM sim_jobs WHERE
      (CASE WHEN octet_length(${source})<=36 THEN ${source} ELSE NULL::text END)=${id})`;
  });
  const [job] = await tx.execute(sql`SELECT j.status,j.engine_state,j.strip_report,
    encode(sha256(convert_to((to_jsonb(j)-'polledAt'-'updatedAt'-'strip_report')::text,'UTF8')),'hex') AS identity
    FROM sim_jobs j
    WHERE j.id=${id}::uuid AND j.engine_job_id=j.id::text AND j.completed_cases=0
      AND j.parent_job_id IS NULL AND j.stripped_at IS NULL
      AND j.request_payload#>>'{engineRequest,continue_from}' IS NULL
      AND j.request_payload#>>'{remoteProgressiveExecution,request,continue_from}' IS NULL
      AND NOT EXISTS(SELECT FROM sim_jobs other WHERE other.parent_job_id=j.id)
      AND NOT EXISTS(SELECT FROM sim_jobs other WHERE other.id<>j.id AND other.engine_job_id=j.id::text)
      AND ${sql.join(continuation,sql` AND `)}
      AND ${sql.raw(q.checkpoints)}
      AND NOT EXISTS(SELECT FROM progressive_cfd_budget_extensions
        WHERE source_attempt_token IN (${own}) OR claim_attempt_token IN (${own}))
      AND NOT EXISTS(SELECT FROM progressive_cfd_evidence WHERE attempt_token IN (${own}))
      AND NOT EXISTS(SELECT FROM progressive_cfd_recovery_plans WHERE parent_job_id=j.id OR parent_attempt_token IN (${own}))
      AND NOT EXISTS(SELECT FROM progressive_cfd_attempts a WHERE
        (a.sim_job_id=j.id OR a.token IN (${own})) AND
        (a.sim_job_id IS DISTINCT FROM j.id OR a.finished_at IS NULL OR a.outcome IS NULL
          OR a.outcome NOT IN ('failed','cancelled','expired')
          OR NOT EXISTS(SELECT FROM progressive_cfd_units u WHERE u.id=a.unit_id
            AND ${assignment}::jsonb @> jsonb_build_array(jsonb_build_object(
              'token',a.token,'unitId',u.id,'alpha',u.aoa_deg)))))
      AND NOT EXISTS(SELECT FROM progressive_cfd_units WHERE lease_token IN (${own}))
      AND NOT EXISTS(SELECT FROM sync_sweep_promise_points WHERE promise_id=${b.promiseId}::uuid AND status='active')
      AND NOT EXISTS(SELECT FROM sync_remote_result_deliveries WHERE sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM sync_remote_promise_cancellations WHERE promise_id=${b.promiseId}::uuid AND state<>'delivered')
      AND NOT EXISTS(SELECT FROM sync_import_conflicts WHERE status='pending' AND
         (incoming_payload->>'engineJobId'=j.id::text OR incoming_payload->>'promiseId'=${b.promiseId}
          OR artifact_manifest->>'promiseId'=${b.promiseId}))
      AND NOT EXISTS(SELECT FROM sync_brokered_evidence_uploads WHERE engine_job_id=j.id::text)
      AND NOT EXISTS(SELECT FROM registered_worker_original_media WHERE execution_id=j.id)
      AND ${sql.join(noEvidence.map(table => sql`NOT EXISTS(SELECT FROM ${sql.identifier(table)} WHERE sim_job_id=j.id)`),sql` AND `)}
      AND ${sql.join(["solver_evidence_incomplete_quarantines","solver_evidence_orphan_quarantines",
        "solver_evidence_interrupted_packages","results","result_attempts","solver_evidence_artifacts"].map(table =>
        sql`NOT EXISTS(SELECT FROM ${sql.identifier(table)} WHERE sim_job_id=j.id OR engine_job_id=j.id::text)`),sql` AND `)}`);
  need(job && job.engine_state === state && job.status === (hub ? state : "cancelled"));
  const strip = job.strip_report ?? {};
  need(typeof strip === "object" && !Array.isArray(strip)
    && Object.keys(strip).every(key=>key === "closedProgressiveScan" || (committed && key === "rawInterruptedWorkingFiles")));
  if (committed) need(same(strip.rawInterruptedWorkingFiles,committed));
  await noAliases(tx,sql,id);
  return { identity:job.identity, strip:strip.closedProgressiveScan ?? null };
}

async function stopAndAssignment(tx, ctx, input, current, anchor) {
  const {deps:{sql},analysisContentHash,catalogue} = ctx;
  const b = input.scope.binding, id = b.engineJobId, stop = current.stopProof;
  need(current.points.length === 0 && current.scopeSha256 === input.scopeSha256
    && current.assignmentOwner.executionId === id && !current.engineRequest.continue_from);
  // The externally pinned signed body is the original. Neither side's stored
  // header may contradict it, even if the row still has the expected hash.
  const table = input.role === "hz" ? sql`progressive_worker_reports` : sql`progressive_remote_reports`;
  const [last] = await tx.execute(sql`SELECT sequence FROM ${table}
    WHERE sim_job_id=${id}::uuid AND sequence=${b.stop.sequence} AND content_signature=${b.stop.contentSignature}
      AND report->>'executionId'=${id} AND report->>'assignmentSignature'=${b.assignmentSignature}
      AND report->>'solverId'=${b.registeredSolverId} AND report->>'promiseId'=${b.promiseId}
      AND report->'sequence'=to_jsonb(sequence) AND report->'stopProof'=${JSON.stringify(stop)}::jsonb
      AND report#>>'{status,job_id}'=${id} AND report#>>'{status,state}'=${input.terminalReport.status.state}
      AND report#>'{status,completed_cases}'='0'::jsonb
      AND report#>'{status,total_cases}'=to_jsonb(${b.units.length}::int)`);
  need(last);
  if (input.role === "hz") {
    const [match] = await tx.execute(sql`SELECT j.id FROM sim_jobs j WHERE j.id=${id}::uuid
      AND j.request_payload->'engineRequest'=j.request_payload#>'{remoteProgressiveExecution,request}'
      AND (NOT (j.request_payload ? 'progressive') OR
        j.request_payload->'progressive'=j.request_payload#>'{remoteProgressiveExecution,scope}')
      AND (NOT (j.request_payload ? 'solverId') OR j.request_payload->>'solverId'=${b.registeredSolverId})
      AND NOT EXISTS(SELECT FROM progressive_worker_reports r WHERE r.sim_job_id=j.id AND
        (r.acknowledged_at IS NULL OR r.assignment_signature IS DISTINCT FROM ${b.assignmentSignature}
        OR r.stopped_engine_job_id IS DISTINCT FROM CASE WHEN r.sequence=${b.stop.sequence} THEN j.id::text END))
      AND NOT EXISTS(SELECT FROM progressive_worker_evidence_receipts e JOIN progressive_worker_reports r
        USING(sim_job_id,sequence) WHERE e.sim_job_id=j.id AND e.content_signature IS DISTINCT FROM r.content_signature)
      AND NOT EXISTS(SELECT FROM progressive_remote_dispatches WHERE sim_job_id=j.id)`);
    need(match);
    return;
  }
  const {anchors:doc} = await catalogue.readAcknowledgement(tx,anchor.id,anchor.acknowledgementSha256,ctx.deps);
  need(doc.pins.scopeSha256 === input.scopeSha256 && doc.pins.terminalSha256 === anchor.terminalSha256
    && doc.pins.hubSemanticSha256 === hash(catalogue.canonical(catalogue.semanticOwner(current)))
    && current.campaignOwner.campaignId === ctx.boot.release.campaign);
  // Authenticate the full stop before comparing either the exact instant or
  // the single historical JS Date projection. The ack always uses the original.
  need(time.test(stop.observed_at) && Number.isFinite(Date.parse(stop.observed_at)));
  const [match] = await tx.execute(sql`SELECT j.id FROM sim_jobs j
    JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id
    JOIN progressive_generations g ON g.id=${b.generationId}::uuid AND g.epoch_id=${b.epochId}::uuid
      AND g.campaign_id=j.campaign_id AND g.status='active' AND NOT g.benchmark_only
      AND g.retained_benchmark_campaign_id IS NULL
    JOIN progressive_cfd_execution_stops s ON s.sim_job_id=j.id AND s.epoch_id=g.epoch_id AND s.engine_job_id=j.id::text
    WHERE j.id=${id}::uuid AND j.request_payload->'progressive'=d.envelope->'scope'
      AND s.proof=${JSON.stringify(stop)}::jsonb AND s.proof_signature=${analysisContentHash(stop)}
      AND s.observed_at>'1970-01-01'::timestamptz AND s.acknowledged_at<=clock_timestamp()
      AND s.acknowledged_at>=${stop.observed_at}::timestamptz
      AND s.observed_at IN (${stop.observed_at}::timestamptz,date_trunc('milliseconds',${stop.observed_at}::timestamptz))
      AND NOT EXISTS(SELECT FROM raw_interrupted_custody_acknowledgements a WHERE a.sim_job_id=j.id AND a.id<>${anchor.id}::uuid)
      AND NOT EXISTS(SELECT FROM progressive_remote_reports r
        LEFT JOIN progressive_remote_progress_receipts g ON g.sim_job_id=r.sim_job_id AND g.sequence=r.sequence
        LEFT JOIN progressive_remote_report_inventories i ON i.sim_job_id=r.sim_job_id AND i.sequence=r.sequence
        WHERE r.sim_job_id=j.id AND (g.content_signature IS DISTINCT FROM r.content_signature
          OR i.report_content_signature IS DISTINCT FROM r.content_signature OR i.source_count IS DISTINCT FROM 0))`);
  need(match);
}


// FK-covered children are held through the historical row locks. These
// remaining text aliases, mutable claims and alternate catalogs need their
// own short non-key barrier. No storage call is permitted under this gate.
async function fence(tx, ctx, queries, id) {
  const {sql} = ctx.deps;
  need(!(await tx.execute(sql.raw(queries.foreignKeys))).length);
  for (const statement of queries.locks) await tx.execute(sql.raw(statement));
  await tx.execute(sql`LOCK TABLE attempt_evidence_archives,progressive_ingestion_ownership_recoveries,
    progressive_publication_recoveries,registered_worker_original_media,result_media_storage_bindings,
    sim_precalc_obligation_attempts,sim_urans_requests,sim_urans_verify_queue,
    solver_evidence_interrupted_packages,sync_brokered_evidence_uploads,sync_import_conflicts,
    sync_remote_promise_cancellations,sync_remote_result_deliveries IN SHARE MODE NOWAIT`);
  await tx.execute(sql`SELECT id FROM sync_api_settings WHERE id=1 FOR SHARE NOWAIT`);
  await tx.execute(sql`SELECT id FROM sim_jobs WHERE id=${id}::uuid FOR UPDATE NOWAIT`);
}

export function session(ctx) {
  const {boot,frames,db,deps,owner,catalogue} = ctx;
  const {sql} = deps, {job:id,queries} = boot.release;
  const q = JSON.parse(Buffer.from(queries,"base64").toString("utf8"));
  let staged;
  const receipt = async () => {
    need(boot.role === "hz");
    const [row] = await db.execute(sql`SELECT strip_report->'rawInterruptedWorkingFiles' AS receipt
      FROM sim_jobs WHERE id=${id}::uuid AND engine_job_id=${id}`);
    need(row);
    return {receipt:row.receipt};
  };
  async function prove(tx, data) {
    const {input,original,anchor,committed} = data;
    const current = await owner.inspectOwner(tx,input,deps);
    const previous = await ctx.historicalProof(tx,input);
    if (!committed) {
      await catalogue.verifyCapturedOwner(tx,input,original,ctx.historyOwner,ctx.historical().deps);
    }
    const semantic = catalogue.semanticOwner(current);
    need(same(semantic,catalogue.semanticOwner(original)) && same(semantic,catalogue.semanticOwner(previous)));
    await stopAndAssignment(tx,ctx,input,current,anchor);
    const snapshot = await negatives(tx,sql,q,input,committed);
    return {current,previous,pin:hash(catalogue.canonical({semantic, snapshot}))};
  }
  return async request => {
    if (request.op === "raw-receipt") return receipt();
    if (request.op === "raw-stage") {
      const {scope,terminal,anchor,original,committed} = request;
      const bytes = Buffer.from(terminal,"base64"), body = Buffer.from(scope,"base64");
      need(ctx.historical() && bytes.length <= 536870912 && hash(bytes)===anchor.terminalSha256
        && hash(body)===original.scopeSha256 && boot.role === original.role);
      const input = {role:boot.role,scope:JSON.parse(body),scopeSha256:original.scopeSha256,
        terminalReport:JSON.parse(bytes),hubInstanceId:original.hubInstanceId,nodeRuntimeSha256:ctx.runtime};
      const {binding:b, selection:s} = input.scope;
      const r = input.terminalReport;
      need(b.engineJobId===id && b.completedCases===0 && s.kind==="whole-unreported-job"
        && same(s.roots,["cases","meshes"]) && s.unitId===null && r.status.completed_cases===0
        && r.status.total_cases===b.units.length && ["cancelled","failed"].includes(r.status.state)
        && (r.result===null || (r.result.job_id===id && r.result.state===r.status.state && same(r.result.polars,[])))
        && r.stopProof.version===1 && r.stopProof.fence===(r.status.state==="failed"?"terminal_result":"cancel_marker"));
      if (committed) need(boot.role==="hz" && same((await receipt()).receipt,committed));
      const data = {input,anchor,original,committed};
      const verified = await db.transaction(async tx => {
        await tx.execute(sql`SET LOCAL jit=off`);
        need(!(await tx.execute(sql.raw(q.foreignKeys))).length);
        return prove(tx,data);
      },{accessMode:"read only",isolationLevel:"repeatable read"});
      if (staged) need(same(staged.verified,verified));
      staged={...data,verified};
      return verified;
    }
    need(request.op==="raw-lock" && staged && !staged.committed);
    const {item,planSha256,expiresAt} = request;
    need(sha.test(planSha256) && hash(catalogue.canonical(item))===planSha256
      && item.basis==="raw-interrupted-working-files-v1" && item.job===id
      && item.acknowledgementId===staged.anchor.id && item.acknowledgementSha256===staged.anchor.acknowledgementSha256
      && item[boot.role+"Pin"]===staged.verified.pin
      && Number.isSafeInteger(item.files) && item.files>0
      && Number.isSafeInteger(item.links) && item.links>=0 && item.files+item.links<=32768
      && Number.isSafeInteger(expiresAt) && expiresAt<=boot.deadlineAt && expiresAt-Date.now()<=5000);
    const cutoff = performance.now() + expiresAt - Date.now();
    const held = () => need(Date.now()<expiresAt && performance.now()<cutoff);
    held();
    // READ COMMITTED deliberately refreshes after all row and alias fences.
    // A snapshot opened before the locks could hide a just-committed reader.
    await db.transaction(async transaction => {
      await transaction.execute(sql`SET LOCAL jit=off`);
      await transaction.execute(sql`SET LOCAL idle_in_transaction_session_timeout='5s'`);
      // Like the historical checked_query, charge every statement, including
      // all the pinned reader calls, to the same non-renewable commit lease.
      const tx = {execute:async query => {
        const ms = Math.floor(Math.min(expiresAt - Date.now(), cutoff - performance.now()));
        need(ms > 0 && ms <= 5000);
        await transaction.execute(sql.raw(`SET LOCAL statement_timeout='${ms}ms'`));
        held();
        const rows = await transaction.execute(query);
        held();
        return rows;
      }};
      const [gate] = await tx.execute(sql`SELECT txid_current()::text AS xid`);
      await fence(tx,ctx,q,id);
      held();
      need(same(await prove(tx,staged),staged.verified));
      const [locked] = await tx.execute(sql`SELECT txid_current_if_assigned()::text AS xid`);
      need(gate.xid && gate.xid === locked.xid);
      held();
      const confirmation = frames.next();
      confirmation.catch(()=>{});
      await frames.send({held:boot.role,planSha256,expiresAt});
      const answer = await confirmation;
      held();
      need(same(answer,{op:"raw-commit",planSha256}));
      if (boot.role==="hz") {
        const value = {basis:item.basis,job:id,acknowledgementId:item.acknowledgementId,planSha256,
          files:item.files,links:item.links,allocatedBytes:item.allocatedBytes};
        const [changed] = await tx.execute(sql`UPDATE sim_jobs SET strip_report=coalesce(strip_report,'{}'::jsonb)
          || jsonb_build_object('rawInterruptedWorkingFiles',${JSON.stringify(value)}::jsonb)
          WHERE id=${id}::uuid AND NOT (coalesce(strip_report,'{}'::jsonb) ? 'rawInterruptedWorkingFiles')
          RETURNING strip_report->'rawInterruptedWorkingFiles' AS receipt`);
        need(same(changed?.receipt,value));
      }
      held();
    },{isolationLevel:"read committed"});
    staged=null;
    return {released:boot.role,planSha256};
  };
}
