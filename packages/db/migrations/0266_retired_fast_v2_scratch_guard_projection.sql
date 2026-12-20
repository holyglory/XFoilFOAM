-- Keep the 0264 trigger identity and exact TG_ARGV rule JSON.  Only project
-- declared columns into the document inspected by the guard; never serialize
-- an unrelated multi-megabyte row field.
CREATE OR REPLACE FUNCTION guard_retired_fast_v2_scratch() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE rule_ jsonb; doc_ jsonb; documents_ jsonb; value_ text; matched_ boolean:=false;
  active_ timestamptz; n_ bigint; old_pairs_ text; new_pairs_ text; statement_ text;
BEGIN
  IF TG_OP='UPDATE' AND NEW IS NOT DISTINCT FROM OLD THEN RETURN NEW; END IF;
  -- The empty-key check is indexed and does not lock a production writer.
  EXECUTE format('SELECT EXISTS(SELECT FROM %I.retired_fast_v2_scratch_keys)',TG_TABLE_SCHEMA)
    INTO matched_;
  IF NOT matched_ THEN
    IF TG_OP='DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
  END IF;
  matched_:=false;

  -- TG_ARGV[0] is the exact catalogue snapshot installed by 0264.  Build one
  -- projected row expression from those columns only.  jsonb_build_object
  -- preserves SQL NULL as JSON null just as to_jsonb(row) did, while %I keeps
  -- column lookup identifier-safe and %L preserves the exact JSON key name.
  SELECT string_agg(format('%L,($1).%I',value->>'column',value->>'column'),',' ORDER BY ord),
         string_agg(format('%L,($2).%I',value->>'column',value->>'column'),',' ORDER BY ord)
    INTO old_pairs_,new_pairs_
  FROM jsonb_array_elements(TG_ARGV[0]::jsonb) WITH ORDINALITY AS rules(value,ord);
  IF old_pairs_ IS NULL OR new_pairs_ IS NULL THEN
    RAISE EXCEPTION 'Retired Fast-v2 scratch guard has no reviewed column rules';
  END IF;
  IF TG_OP='INSERT' THEN
    statement_:=format('SELECT jsonb_build_array(jsonb_build_object(%s))',old_pairs_);
    EXECUTE statement_ INTO documents_ USING NEW;
  ELSIF TG_OP='DELETE' THEN
    statement_:=format('SELECT jsonb_build_array(jsonb_build_object(%s))',old_pairs_);
    EXECUTE statement_ INTO documents_ USING OLD;
  ELSE
    statement_:=format('SELECT jsonb_build_array(jsonb_build_object(%s),jsonb_build_object(%s))',
                       old_pairs_,new_pairs_);
    EXECUTE statement_ INTO documents_ USING OLD,NEW;
  END IF;

  FOR doc_ IN SELECT value FROM jsonb_array_elements(documents_) LOOP
    FOR rule_ IN SELECT value FROM jsonb_array_elements(TG_ARGV[0]::jsonb) LOOP
      IF rule_->>'kind'='document' THEN
        EXECUTE format($query$
          SELECT EXISTS(SELECT FROM jsonb_path_query($1,'$.** ? (@.type() == "string")') v,
            %I.retired_fast_v2_scratch_keys k
            WHERE v#>>'{}'=k.id OR (k.kind='jobs' AND
              k.id=substring(v#>>'{}' FROM '(?:^|/)jobs/([a-f0-9-]{36})(?:/|$)')))
        $query$,TG_TABLE_SCHEMA) INTO matched_ USING doc_->(rule_->>'column');
      ELSE
        value_:=doc_->>(rule_->>'column');
        IF value_ IS NULL THEN CONTINUE; END IF;
        EXECUTE format('SELECT EXISTS(SELECT FROM %I.retired_fast_v2_scratch_keys
          WHERE (kind=$1 AND id=$2) OR ($1=''jobPath'' AND kind=''jobs''
            AND id=substring($2 FROM ''(?:^|/)jobs/([a-f0-9-]{36})(?:/|$)'')))',TG_TABLE_SCHEMA)
          INTO matched_ USING rule_->>'kind',value_;
      END IF;
      EXIT WHEN matched_;
    END LOOP;
    EXIT WHEN matched_;
  END LOOP;
  IF matched_ THEN
    -- Older snapshots cannot ignore a newly committed fence. Activation also
    -- refuses every transaction predating key publication, including 2PC.
    IF current_setting('transaction_isolation')<>'read committed' THEN
      RAISE EXCEPTION 'Retired Fast-v2 scratch mutation requires a current read-committed snapshot';
    END IF;
    EXECUTE format('SELECT active_at FROM %I.retired_fast_v2_scratch_fence FOR SHARE',TG_TABLE_SCHEMA)
      INTO active_;
    GET DIAGNOSTICS n_=ROW_COUNT;
    IF n_<>1 OR active_ IS NOT NULL THEN
      RAISE EXCEPTION 'Retired Fast-v2 scratch is durably fenced';
    END IF;
  END IF;
  IF TG_OP='DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
END;
$$;
