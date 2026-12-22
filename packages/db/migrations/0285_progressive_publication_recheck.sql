-- Derived publication work only. Existing scientific proofs and fences stay
-- installed. No scan/backfill, model edits, fits, credit or solver work.
CREATE TABLE public.progressive_publication_rechecks (
  model_id text PRIMARY KEY REFERENCES public.progressive_polar_models(id) ON DELETE CASCADE,
  prediction_id text NOT NULL REFERENCES public.neuralfoil_predictions(id) ON DELETE CASCADE,
  epoch_id uuid NOT NULL REFERENCES public.calculation_epochs(id) ON DELETE CASCADE,
  source_version integer NOT NULL,
  failures integer NOT NULL DEFAULT 0 CHECK (failures BETWEEN 0 AND 6),
  not_before timestamptz NOT NULL DEFAULT clock_timestamp()
);
--> statement-breakpoint
CREATE INDEX progressive_publication_rechecks_due ON public.progressive_publication_rechecks(not_before,model_id);
--> statement-breakpoint
CREATE FUNCTION public.enqueue_progressive_publication_recheck() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public,pg_temp AS $$
DECLARE
  wanted text;
BEGIN
  IF TG_OP='DELETE' THEN
    wanted := OLD.model_id;
  ELSE
    IF NEW.state<>'ready' OR NEW.model_id IS NULL THEN RETURN NULL; END IF;
    wanted := NEW.model_id;
    IF EXISTS (SELECT FROM progressive_model_publications WHERE model_id=wanted) THEN RETURN NULL; END IF;
  END IF;
  INSERT INTO progressive_publication_rechecks(model_id,prediction_id,epoch_id,source_version)
  SELECT m.id,p.id,p.epoch_id,f.source_version
  FROM progressive_polar_models m
  JOIN neuralfoil_predictions p ON p.id=m.prediction_id
  JOIN calculation_epochs e ON e.id=p.epoch_id AND e.current
  JOIN progressive_polar_fit_work f ON f.prediction_id=p.id AND f.state='ready' AND f.model_id=m.id
  WHERE m.id=wanted
    AND p.id=(SELECT l.id FROM neuralfoil_predictions l WHERE l.target_id=p.target_id AND l.epoch_id=p.epoch_id
      ORDER BY l.created_at DESC,l.id LIMIT 1)
  ON CONFLICT(model_id) DO UPDATE SET prediction_id=excluded.prediction_id,epoch_id=excluded.epoch_id,
    source_version=excluded.source_version,failures=0,not_before=clock_timestamp();
  IF FOUND THEN PERFORM pg_notify('progressive_publication_changed',''); END IF;
  RETURN NULL;
END $$;
--> statement-breakpoint
CREATE TRIGGER publication_recheck_revoked AFTER DELETE ON public.progressive_model_publications
  FOR EACH ROW EXECUTE FUNCTION public.enqueue_progressive_publication_recheck();
--> statement-breakpoint
-- Alphabetically after progressive_selected_order: queue only a busy first
-- proof. A successful or held proof is already complete and needs no retry.
CREATE TRIGGER progressive_selected_publication_recheck AFTER INSERT OR UPDATE OF model_id,state
  ON public.progressive_polar_fit_work FOR EACH ROW
  EXECUTE FUNCTION public.enqueue_progressive_publication_recheck();
--> statement-breakpoint
CREATE FUNCTION public.finish_progressive_publication_recheck() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public,pg_temp AS $$
BEGIN
  DELETE FROM progressive_publication_rechecks WHERE model_id=NEW.model_id;
  RETURN NULL;
END $$;
--> statement-breakpoint
CREATE TRIGGER publication_recheck_proved AFTER INSERT ON public.progressive_model_publications
  FOR EACH ROW EXECUTE FUNCTION public.finish_progressive_publication_recheck();
--> statement-breakpoint
