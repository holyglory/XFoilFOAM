-- Publication policy only. The reviewed withdrawal stays the sole record of an
-- operator decision. Capture a separate immutable negative witness, never a
-- classification, unit transition, grant or rewrite of the archived evidence.
-- Keep it even if storage is superseded or a reviewed attempt is later retired.
CREATE TABLE public.result_wall_holds (
  id uuid PRIMARY KEY, -- exact held result_attempt_id, also the 0282 revocation key
  result_id uuid NOT NULL,
  airfoil_id uuid NOT NULL,
  reviewed_attempt_id uuid NOT NULL,
  review_signature text NOT NULL,
  members jsonb,
  archive_id uuid,
  member_ids uuid[],
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  CONSTRAINT wall_hold_source CHECK (
    (id=reviewed_attempt_id AND archive_id IS NULL AND member_ids IS NULL) OR
    (id<>reviewed_attempt_id AND archive_id IS NOT NULL AND members IS NOT NULL
      AND member_ids IS NOT NULL AND cardinality(member_ids)=3))
);
--> statement-breakpoint
CREATE INDEX result_wall_holds_result_idx ON public.result_wall_holds(result_id);
--> statement-breakpoint
CREATE INDEX result_wall_mesh_key_idx ON public.result_wall_holds(airfoil_id,members)
  WHERE id=reviewed_attempt_id AND members IS NOT NULL;
--> statement-breakpoint
-- Exact logical member bytes, never a case name, profile slug, chord or mesh
-- recipe. 0067 enforces immutable verified blob, archive ownership and unique
-- archive paths. A superseded archive remains evidence for its original attempt.
-- Resolve one archive at a time; partial membership cannot be mixed across blobs.
CREATE FUNCTION public.wall_archive_mesh(wanted uuid)
RETURNS TABLE(attempt uuid, result uuid, airfoil uuid, members jsonb, member_ids uuid[])
LANGUAGE sql STABLE STRICT ROWS 1 SET search_path=pg_catalog,public,pg_temp AS $$
  SELECT a.id, a.result_id, a.airfoil_id,
    jsonb_object_agg(split_part(m.member_path,'/',4),jsonb_build_array(f.sha256,f.byte_size)),
    array_agg(f.id ORDER BY m.member_path)
  FROM solver_evidence_archives ar
  JOIN solver_evidence_blobs b ON b.id=ar.blob_id AND b."verifiedAt" IS NOT NULL
  JOIN result_attempts a ON a.id=ar.result_attempt_id AND a.result_id=ar.result_id
  JOIN solver_evidence_artifact_members m ON m.archive_id=ar.id
    AND m.member_path IN ('openfoam/constant/polyMesh/boundary','openfoam/constant/polyMesh/faces',
                          'openfoam/constant/polyMesh/points')
  JOIN solver_evidence_artifacts f ON f.id=m.artifact_id AND f.kind='mesh' AND f.role='mesh'
    AND f.result_attempt_id=a.id AND f.result_id=a.result_id AND f.airfoil_id=a.airfoil_id
    AND f.byte_size>0 AND f.sha256 ~ '^[0-9a-f]{64}$'
  WHERE ar.id=wanted
  GROUP BY a.id HAVING count(*)=3
$$;
--> statement-breakpoint
-- Never trust caller-supplied identity or digest fields, even on a manual insert.
CREATE FUNCTION public.prove_result_wall_hold() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public,pg_temp AS $$
BEGIN
  IF NEW.archive_id IS NULL THEN
    SELECT w.result_id,a.airfoil_id,w.result_attempt_id,w.review_signature,w.proof->'members'
    INTO STRICT NEW.result_id,NEW.airfoil_id,NEW.reviewed_attempt_id,NEW.review_signature,NEW.members
    FROM result_wall_withdrawals w JOIN result_attempts a
      ON a.id=w.result_attempt_id AND a.result_id=w.result_id
    WHERE w.result_attempt_id=NEW.id;
    NEW.member_ids := NULL;
  ELSE
    SELECT m.result,m.airfoil,h.id,h.review_signature,m.members,m.member_ids
    INTO STRICT NEW.result_id,NEW.airfoil_id,NEW.reviewed_attempt_id,NEW.review_signature,NEW.members,NEW.member_ids
    FROM wall_archive_mesh(NEW.archive_id) m JOIN result_wall_holds h
      ON h.airfoil_id=m.airfoil AND h.members=m.members AND h.id=h.reviewed_attempt_id
    WHERE m.attempt=NEW.id AND h.id<>m.attempt
    ORDER BY h.id LIMIT 1;
  END IF;
  NEW.created_at := clock_timestamp();
  RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER wall_hold_proof BEFORE INSERT ON public.result_wall_holds
  FOR EACH ROW EXECUTE FUNCTION public.prove_result_wall_hold();
--> statement-breakpoint
CREATE TRIGGER wall_hold_immutable BEFORE UPDATE OR DELETE ON public.result_wall_holds
  FOR EACH ROW EXECUTE FUNCTION public.reject_result_interpretation_ledger_mutation();
--> statement-breakpoint
CREATE TRIGGER wall_hold_no_truncate BEFORE TRUNCATE ON public.result_wall_holds
  FOR EACH STATEMENT EXECUTE FUNCTION public.reject_result_interpretation_ledger_mutation();
--> statement-breakpoint
-- 0282 already handles every direct withdrawal. Revoke only additional
-- matches here. A direct-only exclusion is unchanged by the migration.
CREATE TRIGGER publication_wall_hold AFTER INSERT ON public.result_wall_holds
  FOR EACH ROW WHEN (NEW.id<>NEW.reviewed_attempt_id)
  EXECUTE FUNCTION public.revoke_progressive_publications();
--> statement-breakpoint
-- A receipt and a final mesh link may arrive in either order. Serialize those
-- two infrequent events by airfoil, including on an empty set of prior receipts.
-- Bump a row, not just an advisory lock, to reject a stale repeatable snapshot.
CREATE FUNCTION public.lock_wall_proofs(airfoils uuid[]) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,public,pg_temp AS $$
DECLARE slots integer[] := progressive_publication_slots(airfoils);
BEGIN
  PERFORM slot FROM progressive_publication_fences WHERE slot=ANY(slots) ORDER BY slot FOR NO KEY UPDATE;
  UPDATE progressive_publication_fences SET marker=NOT marker WHERE slot=ANY(slots);
  IF (SELECT count(*) FROM progressive_publication_fences WHERE slot=ANY(slots))<>cardinality(slots)
    THEN RAISE EXCEPTION 'Missing wall proof fence'; END IF;
END $$;
--> statement-breakpoint
-- Restrict backfill to reviewed airfoils (result_attempts_airfoil_bc_idx),
-- then archive owner keys, then three archive/path probes. No scan of the
-- general artifact store, public catalogue or CFD workload.
CREATE FUNCTION public.capture_reviewed_walls(reviewed uuid[]) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,public,pg_temp AS $$
DECLARE profiles uuid[];
BEGIN
  profiles := ARRAY(SELECT DISTINCT a.airfoil_id FROM result_attempts a WHERE a.id=ANY(reviewed));
  PERFORM lock_wall_proofs(profiles);
  INSERT INTO result_wall_holds(id)
    SELECT unnest(reviewed) ORDER BY 1 ON CONFLICT DO NOTHING;
  INSERT INTO result_wall_holds(id,archive_id)
    SELECT DISTINCT ON (a.id) a.id,ar.id
    FROM unnest(profiles) p(airfoil_id)
    CROSS JOIN LATERAL (SELECT id FROM result_attempts
      WHERE airfoil_id=p.airfoil_id OFFSET 0) a
    CROSS JOIN LATERAL (SELECT id FROM solver_evidence_archives
      WHERE result_attempt_id=a.id OFFSET 0) ar
    CROSS JOIN LATERAL wall_archive_mesh(ar.id) m
    WHERE NOT EXISTS (SELECT FROM result_wall_holds present WHERE present.id=a.id)
      AND EXISTS (SELECT FROM result_wall_holds h WHERE h.id=h.reviewed_attempt_id
        AND h.airfoil_id=p.airfoil_id AND h.members=m.members)
    ORDER BY a.id,ar.id ON CONFLICT DO NOTHING;
END $$;
--> statement-breakpoint
CREATE FUNCTION public.reviewed_wall_received() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public,pg_temp AS $$
BEGIN
  PERFORM capture_reviewed_walls(ARRAY(SELECT result_attempt_id FROM reviewed));
  RETURN NULL;
END $$;
--> statement-breakpoint
CREATE TRIGGER wall_receipt_received AFTER INSERT ON public.result_wall_withdrawals
  REFERENCING NEW TABLE AS reviewed FOR EACH STATEMENT EXECUTE FUNCTION public.reviewed_wall_received();
--> statement-breakpoint
CREATE FUNCTION public.wall_members_received() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public,pg_temp AS $$
DECLARE archives uuid[];
BEGIN
  archives := ARRAY(SELECT DISTINCT archive_id FROM added WHERE member_path IN
    ('openfoam/constant/polyMesh/boundary','openfoam/constant/polyMesh/faces','openfoam/constant/polyMesh/points'));
  IF cardinality(archives)=0 THEN RETURN NULL; END IF;
  PERFORM lock_wall_proofs(ARRAY(SELECT DISTINCT a.airfoil_id FROM solver_evidence_archives ar
    JOIN result_attempts a ON a.id=ar.result_attempt_id WHERE ar.id=ANY(archives)));
  INSERT INTO result_wall_holds(id,archive_id)
    SELECT DISTINCT ON (a.id) a.id,ar.id
    FROM solver_evidence_archives ar JOIN result_attempts a ON a.id=ar.result_attempt_id
    CROSS JOIN LATERAL wall_archive_mesh(ar.id) m
    WHERE ar.id=ANY(archives) AND NOT EXISTS (SELECT FROM result_wall_holds present WHERE present.id=a.id)
      AND EXISTS (SELECT FROM result_wall_holds h WHERE h.id=h.reviewed_attempt_id
        AND h.airfoil_id=a.airfoil_id AND h.members=m.members)
    ORDER BY a.id,ar.id ON CONFLICT DO NOTHING;
  RETURN NULL;
END $$;
--> statement-breakpoint
CREATE TRIGGER wall_mesh_received AFTER INSERT ON public.solver_evidence_artifact_members
  REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION public.wall_members_received();
--> statement-breakpoint
-- Protect incoming pointer changes, canonical selections and both layers of
-- approval. Keep the historical row and receipts unchanged. A clean replacement
-- on the same cell may still be selected and classified in its own right.
CREATE OR REPLACE FUNCTION public.check_withdrawn_wall_publication() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public,pg_temp AS $$
BEGIN
  IF TG_TABLE_NAME='results' THEN
    IF EXISTS (SELECT FROM result_wall_holds WHERE id=NEW.current_result_attempt_id)
      OR EXISTS (SELECT FROM result_interpretations i JOIN result_wall_holds w
        ON w.id=i.result_attempt_id WHERE i.id=NEW.current_result_interpretation_id)
      OR EXISTS (SELECT FROM result_canonical_selections s JOIN result_wall_holds w
        ON w.id=s.result_attempt_id WHERE s.id=NEW.current_canonical_selection_id)
    THEN RAISE EXCEPTION 'Cannot select withdrawn wall evidence'; END IF;
  ELSIF EXISTS (SELECT FROM result_wall_holds WHERE id=NEW.result_attempt_id)
    OR (NEW.result_attempt_id IS NULL AND EXISTS (
      SELECT FROM result_wall_holds w JOIN results r ON r.id=w.result_id
      WHERE w.result_id=NEW.result_id AND (r.current_result_attempt_id IS NULL OR r.current_result_attempt_id=w.id)))
  THEN RAISE EXCEPTION 'Cannot publish withdrawn wall evidence'; END IF;
  RETURN NULL;
END $$;
--> statement-breakpoint
CREATE TRIGGER wall_canonical_publication AFTER INSERT ON public.result_canonical_selections
  FOR EACH ROW EXECUTE FUNCTION public.check_withdrawn_wall_publication();
--> statement-breakpoint
-- Follow the existing fast-pass invalidation path for direct and reused
-- evidence. The cache always refreshes from real stopped evidence.
DO $$
DECLARE
  old text := pg_get_functiondef('public.invalidate_fast_pass_targets()'::regprocedure);
  changed text := replace(old, 'WHEN ''result_attempts'' THEN raw_ids',
                               'WHEN ''result_attempts'', ''result_wall_holds'' THEN raw_ids');
BEGIN
  IF old=changed THEN RAISE EXCEPTION 'Unexpected FAST credit invalidation'; END IF;
  EXECUTE changed;
END $$;
--> statement-breakpoint
CREATE TRIGGER fast_pass_wall_hold AFTER INSERT ON public.result_wall_holds
  FOR EACH ROW EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
-- Fence the short policy transition against an old prover. All certificates
-- depending on a newly held attempt are evicted below, including memberships
-- that were only exclusions. The remaining 0282 proofs are equivalent.
LOCK TABLE public.progressive_model_publications IN SHARE ROW EXCLUSIVE MODE;
--> statement-breakpoint
-- Change only the exact attempt relation of the frozen Drizzle expression.
-- Verify both byte identities. Never splice a different installation's policy.
DO $upgrade$
DECLARE
  prior constant text := 'e383931f23f45d78ad1ce7f94d0da6183ade9c310f22773a9edf7b0b49c97698';
  updated constant text := '12bb12fa06acd638b2f5aac10683b2c03a98c7dbdd751e4112d6c2754a37696d';
  predicate regprocedure := 'public.progressive_publication_check(text)'::regprocedure;
  checker text := pg_get_functiondef(predicate);
  prover text := pg_get_functiondef('public.prove_progressive_publication()'::regprocedure);
  expression text;
BEGIN
  FOR step IN 1..2 LOOP
    SELECT split_part(split_part(prosrc,E'BEGIN\nRETURN (\nSELECT\n',2),
      E'\nFROM progressive_polar_models model WHERE model.id=wanted',1)
      INTO STRICT expression FROM pg_proc WHERE oid=predicate;
    IF encode(sha256(convert_to(expression,'UTF8')),'hex') IS DISTINCT FROM
      (CASE WHEN step=1 THEN prior ELSE updated END)
      THEN RAISE EXCEPTION 'Unrecognized wall publication policy'; END IF;
    IF step=1 THEN
      EXECUTE replace(checker,E'result_wall_withdrawals wall\n        WHERE wall.result_attempt_id',
                              E'result_wall_holds wall\n        WHERE wall.id');
    END IF;
  END LOOP;
  IF position(prior IN prover)=0 THEN RAISE EXCEPTION 'Unexpected publication prover'; END IF;
  EXECUTE replace(prover,prior,updated);
END $upgrade$;
--> statement-breakpoint
SELECT public.capture_reviewed_walls(ARRAY(SELECT result_attempt_id FROM public.result_wall_withdrawals));
