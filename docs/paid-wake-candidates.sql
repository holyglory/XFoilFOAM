BEGIN READ ONLY;
SET LOCAL statement_timeout='5s';
SET LOCAL jit=off;
-- Count only. Neither this query nor the cursor authenticates a history.
WITH pinned AS MATERIALIZED (
  SELECT g.id FROM progressive_generations g
  JOIN calculation_epochs e ON e.id=g.epoch_id AND e.current
  JOIN sim_campaigns c ON c.id=g.campaign_id AND c.current_plan_revision_id=g.plan_revision_id
  JOIN campaign_fast_pass_policies fp ON fp.campaign_id=c.id AND fp.policy='steady-fast-passes-v1'
  WHERE g.id=:'generation'::uuid AND g.campaign_id=:'campaign'::uuid
    AND g.epoch_id=:'epoch'::uuid AND g.plan_revision_id=:'plan'::uuid
    AND g.scope_signature=:'signature' AND g.status='active' AND c.status='paused'
    AND NOT g.benchmark_only AND g.retained_benchmark_campaign_id IS NULL
    AND NOT EXISTS (SELECT FROM progressive_scope_requests q WHERE q.campaign_id=c.id
      AND (q.requested_version>q.processed_version OR q.error IS NOT NULL))
), grid AS MATERIALIZED (
  SELECT x.generation_id,x.target_id FROM progressive_generation_targets x
  JOIN pinned g ON g.id=x.generation_id
  WHERE x.target_id > :'after_target' ORDER BY x.target_id LIMIT 128
), low30 AS MATERIALIZED (
  SELECT w.id AS work_id,w.state AS work_state,
    polar_geometry_requires_preservation(t.physical->'geometry') AS finite_edge
  FROM grid x JOIN progressive_work w USING(generation_id,target_id)
  JOIN polar_analysis_targets t ON t.id=x.target_id
  WHERE w.stage=2 AND t.physical#>'{flow,speedMps}'='30'::jsonb
), owed AS MATERIALIZED (
  SELECT u.id,u.work_id,u.active_seconds
  FROM low30 w JOIN progressive_cfd_units u USING(work_id)
  WHERE w.work_state='pending' AND w.finite_edge AND u.state='pending' AND u.attempts=2
    AND u.lease_token IS NULL AND (u.retry_after IS NULL OR u.retry_after<=statement_timestamp())
    AND u.active_budget_seconds=900 AND u.active_seconds>0 AND u.active_seconds<900
    AND u.error='terminal execution has no measured case evidence'
    AND u.aoa_deg NOT BETWEEN 0 AND 5
    AND u.recipe->>'recipe_id'='openfoam-fast-wall-v2'
    AND u.recipe#>>'{selection,solver}'='simpleFoam' AND u.recipe#>>'{mesh,mesher}'='blockmesh-cgrid'
    AND NOT EXISTS (SELECT FROM progressive_fast_wake_grants gr WHERE gr.unit_id=u.id)
    AND NOT EXISTS (SELECT FROM progressive_diagnostic_retry_reviews r WHERE r.unit_id=u.id)
    AND NOT EXISTS (SELECT FROM progressive_publication_recoveries r WHERE r.unit_id=u.id)
    AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions b WHERE b.unit_id=u.id)
    AND NOT EXISTS (SELECT FROM progressive_cfd_units other WHERE other.work_id=w.work_id
      AND (other.state IN ('complete','leased','blocked') OR other.lease_token IS NOT NULL))
), shortlist AS (
  SELECT u.id,u.work_id FROM owed u JOIN progressive_cfd_attempts a ON a.unit_id=u.id
  JOIN sim_jobs j ON j.id=a.sim_job_id AND j.status='failed' AND j.engine_state='failed'
    AND j.total_cases=2 AND j.completed_cases=2
  JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id AND d.solver_id=:'solver'::uuid
  JOIN progressive_cfd_execution_stops s ON s.sim_job_id=j.id AND s.engine_job_id=j.engine_job_id
    AND s.proof->>'ownership_basis'='recorded_execution_namespace'
  WHERE a.outcome='failed' AND a.active_seconds>0 AND a.finished_at IS NOT NULL
    AND EXISTS (SELECT FROM progressive_cfd_recovery_plans p WHERE p.unit_id=u.id AND p.ordinal=1
      AND p.scope='targeted' AND p.reason='hard_solver' AND p.recipe#>>'{selection,solver}'='pimpleFoam'
      AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_claims rc WHERE rc.recovery_plan_id=p.id))
    AND NOT EXISTS (SELECT FROM progressive_cfd_attempts member JOIN progressive_cfd_attempts history
      ON history.unit_id=member.unit_id JOIN progressive_cfd_evidence ev ON ev.attempt_token=history.token
      WHERE member.sim_job_id=j.id)
  GROUP BY u.id,u.work_id,u.active_seconds
  HAVING count(*)=2 AND count(DISTINCT j.id)=2 AND count(DISTINCT a.execution_recipe_id)=1
    AND sum(a.active_seconds)=u.active_seconds
)
SELECT EXISTS(SELECT FROM pinned) AS scope_current,
       (SELECT count(*) FROM grid) AS scanned,(SELECT max(target_id) FROM grid) AS next_target,
       (SELECT count(*) FROM low30) AS stage2_polars_30,
       (SELECT count(*) FROM owed) AS stock_candidates,
       count(DISTINCT work_id) AS possible_polars,count(*) AS possible_units,
       jsonb_agg(jsonb_build_array(work_id,id) ORDER BY work_id,id) AS work_units
FROM shortlist;
ROLLBACK;
