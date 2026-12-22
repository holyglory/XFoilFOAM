from __future__ import annotations

import json
import shutil
import fcntl
import base64
import hashlib
import io
import os
import tarfile
import contextlib
from itertools import combinations
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import airfoilfoam.pipeline as pipeline
from airfoilfoam.api.main import app
from airfoilfoam.config import Settings, get_settings
from airfoilfoam.evidence_store import (
    extract_verified_evidence_archive,
    transcode_gzip_tar_to_zst,
)
from airfoilfoam.models import CaseSpec, ForceHistory
from airfoilfoam.material_domain import material_domain_failure
from airfoilfoam.openfoam.runner import RunResult
from airfoilfoam.pipeline import CaseOutcome
from airfoilfoam.retention import JobRetentionRefused, delete_job_dir, strip_job_dir
from test_api import fast_wake_request, finite_d_request, rho_tail_request  # noqa: F401
from test_hz_processor_custody import (  # noqa: F401
    _assert_terminal_rank_effect,
    _inventory_snapshot,
    terminal_rank_pilot,
)


@pytest.fixture(autouse=True)
def native_retention_wal_boundary(request):
    yield
    if (os.environ.get('XFOILFOAM_NATIVE_RETENTION_PREPARED')
            and 'obsolete_attempt_database' in request.fixturenames):
        from scripts.dev.retention_database import checkpoint_boundary
        checkpoint_boundary(os.environ)


@pytest.fixture(scope="module")
def obsolete_attempt_database(request):
    """The governed engine check owns this disposable PostgreSQL instance.

    Existing retirement coverage above exercises files and generated SQL only.
    These cases extend that acceptance path through the real migrated schema,
    FK cascades and immutable triggers; no production transport is invoked.
    """
    import subprocess

    if not os.environ.get("DEVCOORDINATOR_RUN_ID"):
        pytest.skip("requires a governed disposable PostgreSQL check")
    assert os.environ.get("PGHOST") and os.environ.get("PGPORT"), "governed PostgreSQL required"
    root = Path(__file__).parents[1]

    def sql(text):
        run = subprocess.run(["psql", "-X", "-qAtw", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=terse"],
                             input=text, capture_output=True, text=True, timeout=100, cwd=root)
        if run.returncode:
            # SQL fixture values contain no secrets. Do not include connection
            # environment or URLs in assertion failures or retained logs.
            message = run.stderr.strip()[:500]
            # Keep one bounded server reason visible while unrelated archive
            # cases continue. Expected refusals still raise normally.
            terminal = request.config.pluginmanager.getplugin("terminalreporter")
            if terminal:
                terminal.write_line("stale-attempt SQL: " + message.splitlines()[0])
            raise ValueError(message)
        return run.stdout.strip()

    prepared = os.environ.get('XFOILFOAM_NATIVE_RETENTION_PREPARED')
    if prepared:
        assert prepared == 'native-retention-v1:' + os.environ['DEVCOORDINATOR_RUN_ID']
        assert sql("SELECT current_database()||'|'||shobj_description(oid,'pg_database') "
                   "FROM pg_database WHERE datname=current_database() AND pg_get_userbyid(datdba)=current_user") == \
            os.environ['PGDATABASE'] + '|' + prepared, 'native fixture preparation receipt differs'
        # The adoption guard intentionally inspects every backend in this
        # coordinator-owned disposable database. Disable autovacuum on its
        # ordinary public tables before fixture writes so an ordinary-table
        # worker cannot look like an unrelated old application transaction.
        # System catalogs remain under PostgreSQL's anti-wraparound policy; the
        # freshly cloned database keeps that XID age far below the fence. The
        # old-transaction regression still opens an explicit repeatable-read
        # session and exercises the real guard.
        sql("""DO $$
          DECLARE relation_ record;
          BEGIN
            FOR relation_ IN
              SELECT n.nspname, c.relname
              FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
              WHERE n.nspname='public' AND c.relkind='r'
            LOOP
              EXECUTE format('ALTER TABLE %I.%I SET (autovacuum_enabled=false, toast.autovacuum_enabled=false)',
                             relation_.nspname, relation_.relname);
            END LOOP;
          END $$;""")
        assert sql("""SELECT count(*)::text FROM pg_class c
          JOIN pg_namespace n ON n.oid=c.relnamespace
          WHERE n.nspname='public' AND c.relkind='r'
            AND NOT ('autovacuum_enabled=false'=ANY(coalesce(c.reloptions,ARRAY[]::text[])))""") == "0"
    else:
        for action in ("migrate", "seed"):
            run = subprocess.run(["corepack", "pnpm", "--filter", "@aerodb/db", action], cwd=root,
                                 capture_output=True, text=True, timeout=300)
            assert run.returncode == 0, f"disposable database {action} failed"
    # Catalog seeding deliberately creates no immutable setup revisions.
    # Compose one explicit test-only revision from seeded reusable profiles.
    sql("""INSERT INTO boundary_conditions(slug,name,medium_id,reynolds,reference_chord_m,speed_mps,
        density,dynamic_viscosity,kinematic_viscosity)
      SELECT 'retirement-fixture-bc','Retirement fixture',id,1085411,0.7312387,21.672369,
        1.225,0.00001789,0.000014604 FROM mediums WHERE slug='air';
      WITH flow AS (
      INSERT INTO flow_conditions(slug,name,medium_id,speed_mps) SELECT
        'retirement-fixture-flow','Retirement fixture',medium_id,21.672369
        FROM boundary_conditions WHERE slug='retirement-fixture-bc' RETURNING id),
      geometry AS (INSERT INTO reference_geometry_profiles(slug,name,reference_length_m)
        VALUES('retirement-fixture-geometry','Retirement fixture',0.7312387) RETURNING id),
      sweep AS (INSERT INTO sweep_definitions(slug,name)
        VALUES('retirement-fixture-sweep','Retirement fixture') RETURNING id),
      preset AS (INSERT INTO simulation_presets(slug,name,flow_condition_id,reference_geometry_profile_id,
        boundary_profile_id,mesh_profile_id,solver_profile_id,scheduling_profile_id,output_profile_id,sweep_definition_id)
        SELECT 'retirement-fixture-preset','Retirement fixture',flow.id,geometry.id,
          (SELECT id FROM boundary_profiles ORDER BY id LIMIT 1),(SELECT id FROM mesh_profiles ORDER BY id LIMIT 1),
          (SELECT id FROM solver_profiles ORDER BY id LIMIT 1),(SELECT id FROM scheduling_profiles ORDER BY id LIMIT 1),
          (SELECT id FROM output_profiles ORDER BY id LIMIT 1),sweep.id FROM flow,geometry,sweep RETURNING id)
      INSERT INTO simulation_preset_revisions(preset_id,revision_number,signature_hash,snapshot,reynolds,reference_length_m)
        SELECT id,1,'retirement-fixture','{"fixture":"retirement-only"}'::jsonb,1085411,0.7312387 FROM preset;
      """)
    yield sql


@pytest.fixture(params=["ascending", "descending"])
def obsolete_attempt_peer(obsolete_attempt_database, monkeypatch, tmp_path, request):
    import runpy
    import uuid

    sql = obsolete_attempt_database
    module = runpy.run_path(str(Path(__file__).parents[1] / "scripts/deploy/retire-obsolete-hz-results.py"))
    namespace = module["stale_sql"].__globals__
    # Keep every case reproducible and independent of random UUID ordering.
    # Reverse job/attempt order as well as retained-sibling order; the two-old
    # case also exercises insertion order opposite to the signed manifest.
    suffix = uuid.uuid5(uuid.NAMESPACE_URL, "xfoilfoam/obsolete-attempt/" + request.node.nodeid).int & ((1 << 96) - 1)
    ranks = range(1, 11) if request.param == "ascending" else range(10, 0, -1)
    identities = [str(uuid.UUID(int=(rank << 96) | suffix)) for rank in ranks]
    job, promise, fresh, result, attempt, sibling = identities[:6]
    bindings = {job: f"{job}|{'a' * 64}|{promise}"}
    row = (attempt, job, result, job)
    roster = {attempt: row}
    historical = []
    airfoil, bc, revision = sql("""SELECT a.id,b.id,r.id FROM airfoils a CROSS JOIN boundary_conditions b
      CROSS JOIN simulation_preset_revisions r WHERE b.slug='retirement-fixture-bc'
        AND r.signature_hash='retirement-fixture' ORDER BY a.slug LIMIT 1""").split("|")
    payload = json.dumps({"syncPromiseId": promise, "remoteProgressiveExecution": {
        "contentSignature": "a" * 64, "scope": {"epochId": module["reset"]["OLD"],
        "generationId": module["reset"]["GENERATION"], "executionId": job}}})
    sql(f"""BEGIN;
      INSERT INTO sync_api_settings(id,remote_solver_enabled,remote_solver_transfer_paused,remote_solver_registered_id)
      VALUES(1,true,false,'{module['reports']['SOLVER']}') ON CONFLICT(id) DO UPDATE SET
      remote_solver_enabled=true,remote_solver_transfer_paused=false,remote_solver_registered_id=EXCLUDED.remote_solver_registered_id;
      INSERT INTO sim_jobs(id,engine_job_id,airfoil_id,bc_ids,reference_chord_m,status,engine_state,
        request_payload,"createdAt","finishedAt","ingestedAt") VALUES
        ('{job}','{job}','{airfoil}','[]',1,'cancelled','cancelled','{payload}','2026-10-01','2026-10-02','2026-10-02'),
        ('{fresh}','{fresh}','{airfoil}','[]',1,'done','completed','{{}}','2026-12-01','2026-12-02','2026-12-02');
      INSERT INTO results(id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id,status,"createdAt")
        VALUES('{result}','{airfoil}','{bc}',123.456789,'{job}','{job}','pending','2026-10-01');
      INSERT INTO result_attempts(id,result_id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id,
        status,evidence_payload,"createdAt") VALUES
        ('{attempt}','{result}','{airfoil}','{bc}',123.456789,'{job}','{job}','failed','{{}}','2026-10-01'),
        ('{sibling}','{result}','{airfoil}','{bc}',123.456789,'{fresh}','{fresh}','done','{{}}','2026-12-01');
      INSERT INTO result_classifications(id,result_id,result_attempt_id,airfoil_id,simulation_preset_revision_id,
        aoa_deg,classifier_version,state) VALUES
        ('{identities[9]}','{result}','{attempt}','{airfoil}','{revision}',123.456789,'retirement-fixture','rejected');
      INSERT INTO result_attempt_ingest_completions(result_attempt_id,result_id,projection_version,payload_signature)
        VALUES('{attempt}','{result}',1,'{'b' * 64}');
      CREATE SCHEMA hz_retirement_test_hub;
      CREATE TABLE hz_retirement_test_hub.result_attempts (LIKE public.result_attempts);
      CREATE TABLE hz_retirement_test_hub.results (LIKE public.results);
      CREATE TABLE hz_retirement_test_hub.progressive_remote_evidence_receipts (LIKE public.progressive_remote_evidence_receipts);
      CREATE TABLE hz_retirement_test_hub.sync_brokered_evidence_uploads (LIKE public.sync_brokered_evidence_uploads);
      COMMIT;""")
    auth_calls, transactions, remote_calls, snapshots = [], [], [], []

    def authenticate(args):
        auth_calls.append(True)
        return bindings.copy(), module["unarchived_stale_rows"](roster, historical)

    def database(text):
        transactions.append(text)
        raw = sql(text)
        snapshots.append(json.loads(raw))
        return raw

    def remote_database(host, text):
        remote_calls.append(host)
        assert host == module["HUB"]
        return sql("BEGIN READ ONLY; SET LOCAL search_path=hz_retirement_test_hub,pg_catalog;\n" + text + ";\nROLLBACK;")

    # Replace only the two-host transport and fixed historical fixture roster.
    # The complete manifest/controller, job authentication, snapshot checks,
    # deletion, triggers, constraints and postproof execute unchanged.
    monkeypatch.setitem(namespace, "stale_authenticate", authenticate)
    monkeypatch.setitem(namespace, "check_db", remote_database)
    monkeypatch.setitem(namespace, "database", database)
    peer = dict(module=module, sql=sql, bindings=bindings, roster=roster, historical=historical, row=row, job=job, fresh=fresh,
                result=result, attempt=attempt, sibling=sibling, revision=revision,
                airfoil=airfoil, bc=bc, auth_calls=auth_calls, transactions=transactions,
                remote_calls=remote_calls, snapshots=snapshots, additional_ids=identities[6:9],
                manifest=tmp_path / "stale.json", namespace=namespace)
    yield peer
    # All rows are owned by this fixture. Remove references in dependency order;
    # current attempts remain untouched until the fixture itself is disposed.
    sql(f"""DROP TABLE IF EXISTS public.hz_retirement_test_reference;
      DROP SCHEMA hz_retirement_test_hub CASCADE;
      UPDATE results SET current_result_attempt_id=NULL,current_canonical_selection_id=NULL,
        current_result_interpretation_id=NULL WHERE id='{result}';
      DELETE FROM results WHERE id='{result}';
      DELETE FROM sim_jobs WHERE id=ANY({module['ids']([*bindings, fresh])});""")


def _obsolete_attempt_cli(peer, monkeypatch, capsys, phase, **overrides):
    import sys

    argv = ["retire-obsolete-hz-results.py", "--scope", "stale-attempts", "--phase", phase,
            "--attempts", "unused-fixture-attempts.gz", "--history", "unused-fixture-history.gz",
            "--points", "unused-fixture-points.gz", "--manifest", str(peer["manifest"]), "--limit", str(peer.get("limit", 1))]
    if phase != "preview":
        raw = peer["manifest"].read_bytes()
        sha = hashlib.sha256(raw).hexdigest()
        discard = peer["module"]["digest"](peer["module"]["STALE_VERSION"] + peer["module"]["SEAL"] + sha)
        argv.extend(["--manifest-sha256", overrides.get("sha", sha), "--discard", overrides.get("discard", discard)])
    monkeypatch.setattr(sys, "argv", argv)
    try:
        peer["module"]["main"]()
    except ValueError as exc:
        if phase == "preview":
            # Only fixture IDs, hashes and blocker reasons: never evidence
            # bodies. Preserve the refusal instead of retrying a failed guard.
            exc.add_note("preview snapshots: " + json.dumps(peer["snapshots"][-2:], sort_keys=True))
        raise
    if phase == "preview":
        manifest = json.loads(peer["manifest"].read_bytes())
        assert [row["id"] for row in manifest["rows"]] == sorted(peer["roster"])[:peer.get("limit", 1)]
    return json.loads(capsys.readouterr().out)


@pytest.mark.parametrize("old_count", [1, 2])
def test_obsolete_shared_attempt_cli_rolls_back_then_removes_only_the_old_leaf(
    obsolete_attempt_peer, monkeypatch, capsys, old_count,
):
    p = obsolete_attempt_peer
    sql, rid, aid = p["sql"], p["result"], p["attempt"]
    if old_count == 2:
        another, job, promise = p["additional_ids"]
        signature = "d" * 64
        request = json.dumps({"syncPromiseId": promise, "remoteProgressiveExecution": {
            "contentSignature": signature, "scope": {"epochId": p["module"]["reset"]["OLD"],
            "generationId": p["module"]["reset"]["GENERATION"], "executionId": job}}})
        sql(f"""BEGIN;
          INSERT INTO sim_jobs(id,engine_job_id,airfoil_id,bc_ids,reference_chord_m,status,engine_state,
            request_payload,"createdAt","finishedAt","ingestedAt")
          VALUES('{job}','{job}','{p['airfoil']}','[]',1,'cancelled','cancelled','{request}',
            '2026-10-01','2026-10-02','2026-10-02');
          INSERT INTO result_attempts(id,result_id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id,
            status,evidence_payload,"createdAt")
          VALUES('{another}','{rid}','{p['airfoil']}','{p['bc']}',123.456789,'{job}','{job}',
            'failed','{{}}','2026-10-01'); COMMIT;""")
        p["bindings"][job] = f"{job}|{signature}|{promise}"
        p["roster"][another] = (another, job, rid, p["job"])
        p["limit"] = 2
    sql(f"""UPDATE result_attempts SET evidence_payload='{{"failure":{{"phase":"mesh","kind":"fixture-only"}},"log_tail":["failed"],"values":[1,2]}}'
      WHERE id='{aid}';""")
    original = sql(f"SELECT to_jsonb(r) FROM results r WHERE id='{rid}'")
    sibling = sql(f"SELECT to_jsonb(a) FROM result_attempts a WHERE id='{p['sibling']}'")
    planned = _obsolete_attempt_cli(p, monkeypatch, capsys, "preview")
    assert planned["attempts"] == old_count and len(p["auth_calls"]) == 2
    doc = json.loads(p["manifest"].read_bytes())
    assert {r["id"] for r in doc["rows"]} == set(p["roster"]) and "evidence_payload" not in p["manifest"].read_text()
    _obsolete_attempt_cli(p, monkeypatch, capsys, "rehearse")
    assert sql(f"SELECT count(*) FROM result_attempts WHERE id='{aid}'") == "1"
    assert sql(f"SELECT count(*) FROM result_attempt_ingest_completions WHERE result_attempt_id='{aid}'") == "1"
    result = _obsolete_attempt_cli(p, monkeypatch, capsys, "purge")
    assert result["committed"] and result["shared_results_preserved"] and result["archives_preserved"]
    assert result["removed"] == old_count
    assert sql(f"SELECT count(*) FROM result_attempts WHERE id=ANY({p['module']['ids'](list(p['roster']))})") == "0"
    assert sql(f"SELECT count(*) FROM result_attempts WHERE id='{aid}'") == "0"
    for relation in ("result_classifications", "result_attempt_ingest_completions"):
        assert sql(f"SELECT count(*) FROM {relation} WHERE result_attempt_id='{aid}'") == "0"
    assert sql(f"SELECT to_jsonb(r) FROM results r WHERE id='{rid}'") == original
    assert sql(f"SELECT to_jsonb(a) FROM result_attempts a WHERE id='{p['sibling']}'") == sibling
    assert sql(f"SELECT count(*) FROM sim_jobs WHERE id IN ('{p['job']}','{p['fresh']}')") == "2"
    # The same immutable manifest remains usable after a completed/interrupted
    # commit, without rediscovering a replacement attempt from display values.
    assert _obsolete_attempt_cli(p, monkeypatch, capsys, "purge")["removed"] == 0
    _obsolete_attempt_cli(p, monkeypatch, capsys, "prove")
    rehearsal = next(q for q in p["transactions"] if "DELETE FROM public.result_attempts" in q)
    assert rehearsal.endswith("ROLLBACK;\n")
    assert rehearsal.removesuffix("ROLLBACK;\n") + "COMMIT;\n" in p["transactions"]
    assert all("DISABLE TRIGGER" not in q and "DELETE FROM public.results" not in q for q in p["transactions"])


@pytest.mark.parametrize("fault", ["current", "canonical", "changed-attempt", "changed-parent", "changed-sibling", "archive", "payload-pointer",
    "cascade", "set-null", "restrict", "composite", "metadata-child", "accepted", "writer", "job-scope",
    "wrong-digest", "wrong-seal", "authentication", "concurrent-selection", "hub-attempt", "hub-selection",
    "substituted-roster", "forged-parent", "forged-source", "duplicate-attempt", "noncanonical-json",
    "historical-archive", "historical-parent", "point-current", "point-prior"])
def test_obsolete_shared_attempt_cli_refuses_changed_or_referenced_rows(
    obsolete_attempt_peer, monkeypatch, capsys, fault,
):
    p = obsolete_attempt_peer
    sql, rid, aid = p["sql"], p["result"], p["attempt"]
    _obsolete_attempt_cli(p, monkeypatch, capsys, "preview")
    if fault == "current":
        sql(f"UPDATE results SET current_result_attempt_id='{p['sibling']}' WHERE id='{rid}'")
    elif fault == "canonical":
        sql(f"""WITH reducer AS (INSERT INTO result_reducer_versions(reducer_key,reducer_version,build_id,policy_sha256)
          VALUES('retirement-fixture','1','{aid}','{'c' * 64}') RETURNING id),
          interpretation AS (INSERT INTO result_interpretations(result_id,result_attempt_id,reducer_version_id,
            source,input_evidence_signature,state,regime) SELECT '{rid}','{p['sibling']}',id,
            'engine_reported','fixture','legacy_uncertified','legacy_engine_reported' FROM reducer RETURNING id),
          selection AS (INSERT INTO result_canonical_selections(result_id,result_attempt_id,result_interpretation_id,
            selection_namespace,reason) SELECT '{rid}','{p['sibling']}',id,'fixture','retained' FROM interpretation RETURNING id,result_interpretation_id)
          UPDATE results SET current_canonical_selection_id=selection.id,
            current_result_interpretation_id=selection.result_interpretation_id FROM selection WHERE results.id='{rid}';""")
    elif fault == "changed-attempt":
        sql(f"UPDATE result_attempts SET error='new evidence' WHERE id='{aid}'")
    elif fault == "changed-parent":
        sql(f"UPDATE results SET error='new parent state' WHERE id='{rid}'")
    elif fault == "changed-sibling":
        sql(f"UPDATE result_attempts SET error='new sibling state' WHERE id='{p['sibling']}'")
    elif fault == "archive":
        sql(f"""UPDATE result_attempts SET evidence_payload='{{"force_history":{{"t":[0,1],"cl":[0.1,0.2],"cd":[0.01,0.02]}}}}' WHERE id='{aid}';
          INSERT INTO attempt_evidence_archives(source_instance,result_attempt_id,result_id,sim_job_id,
            source_sha256,source_byte_size,history_series,history_byte_size,envelope_sha256,envelope_byte_size,
            stored_sha256,stored_byte_size,bucket,object_key,generation,crc32c,verified_at)
          SELECT 'retirement-test',id,result_id,sim_job_id,encode(sha256(convert_to(evidence_payload::text,'UTF8')),'hex'),
            octet_length(evidence_payload::text),attempt_evidence_series_inventory(evidence_payload),
            (SELECT sum((v->>'byteSize')::bigint) FROM jsonb_array_elements(attempt_evidence_series_inventory(evidence_payload)) v),
            '{'e' * 64}',100,'{'f' * 64}',100,'test-custody','retained/{aid}','7','AAAAAA==',now()
          FROM result_attempts WHERE id='{aid}';""")
    elif fault == "payload-pointer":
        sql(f"UPDATE result_attempts SET evidence_payload='{{\"prior\":{{\"archiveId\":\"{aid}\"}}}}' WHERE id='{aid}'")
    elif fault in ("cascade", "set-null", "restrict"):
        rule = {"cascade": "CASCADE", "set-null": "SET NULL", "restrict": "RESTRICT"}[fault]
        sql(f"""CREATE TABLE public.hz_retirement_test_reference(attempt uuid REFERENCES result_attempts(id) ON DELETE {rule});
          INSERT INTO public.hz_retirement_test_reference VALUES('{aid}');""")
    elif fault == "composite":
        sql(f"""CREATE TABLE public.hz_retirement_test_reference(attempt uuid,result uuid,
          FOREIGN KEY(attempt,result) REFERENCES result_attempts(id,result_id) ON DELETE CASCADE);
          INSERT INTO public.hz_retirement_test_reference VALUES('{aid}','{rid}');""")
    elif fault == "metadata-child":
        sql(f"""CREATE TABLE public.hz_retirement_test_reference(classification uuid REFERENCES result_classifications(id) ON DELETE CASCADE);
          INSERT INTO public.hz_retirement_test_reference SELECT id FROM result_classifications WHERE result_attempt_id='{aid}';""")
    elif fault == "accepted":
        sql(f"UPDATE result_classifications SET state='accepted' WHERE result_attempt_id='{aid}'")
    elif fault == "writer":
        sql(f"UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid(),ingest_lease_expires_at=now()+interval '1 hour' WHERE id='{p['job']}'")
    elif fault == "job-scope":
        sql(f"UPDATE sim_jobs SET request_payload='{{}}' WHERE id='{p['job']}'")
    elif fault in ("historical-archive", "historical-parent"):
        p["historical"].append(["attempt", "f", p["sibling"], rid,
            aid if fault == "historical-archive" else "", p["job"], *([""] * 11)])
    elif fault in ("point-current", "point-prior"):
        p["historical"].append(["point", "f", p["sibling"], rid,
            aid if fault == "point-prior" else p["sibling"], p["job"], *([""] * 11)])
        # Never let a point archive on one parent block an unrelated parent.
        others = dict(p["roster"])
        others[p["job"]] = (p["job"], p["job"], rid, p["job"])
        others[p["fresh"]] = (p["fresh"], p["job"], p["fresh"], p["job"])
        assert set(p["module"]["unarchived_stale_rows"](others, p["historical"])) == {p["fresh"]}
    elif fault == "hub-attempt":
        sql(f"INSERT INTO hz_retirement_test_hub.result_attempts SELECT * FROM result_attempts WHERE id='{aid}'")
    elif fault == "hub-selection":
        sql(f"""INSERT INTO hz_retirement_test_hub.results SELECT * FROM results WHERE id='{rid}';
          UPDATE hz_retirement_test_hub.results SET current_result_attempt_id='{aid}' WHERE id='{rid}';""")
    elif fault in ("substituted-roster", "forged-parent", "forged-source", "duplicate-attempt", "noncanonical-json"):
        manifest = json.loads(p["manifest"].read_bytes())
        if fault == "substituted-roster":
            manifest["rows"][0]["id"] = p["sibling"]
        elif fault == "forged-parent":
            manifest["rows"][0]["parent"] = "0" * 64
        elif fault == "forged-source":
            manifest["source_sha256"] = "0" * 64
        elif fault == "duplicate-attempt":
            manifest["rows"].append(manifest["rows"][0].copy())
        raw = json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n"
        p["manifest"].write_text(raw + (" " if fault == "noncanonical-json" else ""))
    elif fault == "authentication":
        calls = []
        original_auth = p["namespace"]["stale_authenticate"]
        def changed(args):
            calls.append(True)
            if len(calls) == 2:
                raise ValueError("second authentication refused")
            return original_auth(args)
        monkeypatch.setitem(p["namespace"], "stale_authenticate", changed)
    elif fault == "concurrent-selection":
        original_auth = p["namespace"]["stale_authenticate"]
        calls = []
        def changed(args):
            calls.append(True)
            if len(calls) == 2:
                sql(f"UPDATE results SET current_result_attempt_id='{p['sibling']}' WHERE id='{rid}'")
            return original_auth(args)
        monkeypatch.setitem(p["namespace"], "stale_authenticate", changed)
    overrides = {"sha": "0" * 64} if fault == "wrong-digest" else {"discard": "0" * 64} if fault == "wrong-seal" else {}
    if fault in ("archive", "cascade", "set-null", "restrict", "composite", "metadata-child"):
        snapshot = json.loads(p["module"]["stale_sql"].__globals__["database"](
            p["module"]["stale_sql"]([p["row"]], p["bindings"])))
        assert "retained FK dependency" in snapshot[0]["blocked"]
    with pytest.raises(ValueError):
        _obsolete_attempt_cli(p, monkeypatch, capsys, "purge", **overrides)
    assert sql(f"SELECT count(*) FROM result_attempts WHERE id IN ('{aid}','{p['sibling']}')") == "2"
    assert sql(f"SELECT count(*) FROM results WHERE id='{rid}'") == "1"
    assert sql(f"SELECT count(*) FROM result_attempt_ingest_completions WHERE result_attempt_id='{aid}'") == "1"
    if fault == "archive":
        assert sql(f"SELECT generation FROM attempt_evidence_archives WHERE result_attempt_id='{aid}'") == "7"


@pytest.mark.parametrize("busy", ["attempt", "parent", "sibling", "classification", "ingest"])
def test_obsolete_shared_attempt_cli_refuses_a_real_concurrent_writer(
    obsolete_attempt_peer, monkeypatch, capsys, busy,
):
    import select
    import subprocess

    p = obsolete_attempt_peer
    _obsolete_attempt_cli(p, monkeypatch, capsys, "preview")
    column = "id"
    if busy == "parent":
        relation, key = "results", p["result"]
    elif busy == "classification":
        relation = "result_classifications"
        key = p["sql"](f"SELECT id FROM result_classifications WHERE result_attempt_id='{p['attempt']}'")
    elif busy == "ingest":
        relation, column, key = "result_attempt_ingest_completions", "result_attempt_id", p["attempt"]
    else:
        relation, key = "result_attempts", p["attempt"] if busy == "attempt" else p["sibling"]
    holder = subprocess.Popen(["psql", "-X", "-qAtw", "-v", "ON_ERROR_STOP=1"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1)
    try:
        holder.stdin.write(f"BEGIN; SELECT {column} FROM {relation} WHERE {column}='{key}' FOR UPDATE;\n")
        holder.stdin.flush()
        assert select.select([holder.stdout], [], [], 5)[0], "fixture writer did not acquire its row lock"
        assert holder.stdout.readline().strip() == key
        with pytest.raises(ValueError):
            _obsolete_attempt_cli(p, monkeypatch, capsys, "purge")
    finally:
        holder.communicate("ROLLBACK;\n\\q\n", timeout=10)
    assert holder.returncode == 0
    assert p["sql"](f"SELECT count(*) FROM result_attempts WHERE result_id='{p['result']}'") == "2"


def _write(path: Path, payload: bytes = b"x" * 17) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    return path


def _write_json(path: Path, payload: dict) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _write_gzip_evidence_archive(
    path: Path,
    manifest: Path,
    members: dict[str, bytes],
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    archived = {
        "evidence_manifest.json": manifest.read_bytes(),
        **members,
    }
    with tarfile.open(path, mode="w:gz", format=tarfile.PAX_FORMAT) as archive:
        for name, payload in archived.items():
            info = tarfile.TarInfo(name)
            info.size = len(payload)
            info.mtime = 0
            archive.addfile(info, io.BytesIO(payload))
    return path


def _retention_snapshot(root: Path) -> dict:
    return {
        path.relative_to(root).as_posix(): (
            ("link", os.readlink(path)) if path.is_symlink()
            else ("directory", None) if path.is_dir()
            else ("file", path.read_bytes())
        )
        for path in root.rglob("*") if path.name != ".execute.lock"
    }


def _make_realistic_job(job_root: Path, *, unknown: bool = False) -> dict[str, Path]:
    job_root.mkdir(parents=True, exist_ok=True)
    job_id = job_root.name
    _write_json(job_root / "request.json", {"job_id": job_id})
    _write_json(job_root / "result.json", {"job_id": job_id, "state": "completed"})
    _write_json(job_root / "status.json", {"job_id": job_id, "state": "completed"})
    _write_json(job_root / "runtime.json", {"job_id": job_id, "process_count": 0})

    _write(job_root / "meshes" / "c1" / "constant" / "polyMesh" / "points", b"mesh-points")

    case = job_root / "cases" / "c1_u25"
    _write(case / "0" / "U", b"U0")
    _write(case / "141" / "U", b"U141")
    _write(case / "3.5" / "p", b"p3.5")
    (case / "constant").mkdir()
    (case / "constant" / "polyMesh").symlink_to(
        job_root / "meshes" / "c1" / "constant" / "polyMesh", target_is_directory=True
    )
    _write(case / "system" / "controlDict", b"control")
    _write(case / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat", b"coeffs")
    _write(case / "VTK" / "case.vtu", b"case-vtk")
    _write(case / "dynamicCode" / "code.C", b"code")
    _write(case / "log.simpleFoam", b"log")
    # Production finalization snapshots this evidence into the canonical
    # engine archive under openfoam/mesh_evidence.  The live case copy is
    # therefore duplicate solver state after a full strip.
    mesh_evidence = _write(
        case / "mesh-evidence" / "system" / "blockMeshDict",
        b"archived-mesh-dictionary",
    )
    _write(case / "images" / "root.png", b"\x89PNG\r\n\x1a\nroot")
    _write(case / "frames" / "vorticity" / "f0000.png", b"\x89PNG\r\n\x1a\nroot-frame")

    segment = case / "a0"
    media_png = _write(segment / "images" / "velocity_magnitude.png", b"\x89PNG\r\n\x1a\nmedia")
    media_video = _write(segment / "images" / "velocity_magnitude.mp4", b"mp4")
    frame_png = _write(segment / "frames" / "vorticity" / "f0000.png", b"\x89PNG\r\n\x1a\nframe")

    evidence = segment / "evidence"
    scaled = _write(evidence / "scaled_media" / "default_v1" / "v1" / "pressure.png", b"\x89PNG scaled")
    custom = _write(evidence / "custom_renders" / "hash" / "pressure.png", b"\x89PNG custom")
    rerender_vtk = _write(evidence / "VTK" / "window.vtu", b"vtk-window")
    rerender_series = _write(evidence / "VTK" / "window.series", b"series")
    archived_frame = _write(evidence / "frames" / "vorticity" / "f0000.png", b"\x89PNG archived-frame")
    redundant_openfoam = _write(evidence / "openfoam" / "system" / "controlDict", b"control")
    redundant_time = _write(evidence / "time_directories" / "141" / "U", b"U141")
    incomplete_quarantine_controls = [
        _write(evidence / name, f"retained-{name}".encode("utf-8"))
        for name in (
            "incomplete_evidence_quarantine.tar.zst",
            "incomplete_evidence_quarantine.remote.json",
            "incomplete_evidence_quarantine.manifest.json",
            "incomplete_evidence_quarantine.receipt.json",
            "incomplete_evidence_quarantine.database.json",
        )
    ]
    archive_members = {
        "VTK/window.vtu": rerender_vtk.read_bytes(),
        "VTK/window.series": rerender_series.read_bytes(),
        "openfoam/system/controlDict": redundant_openfoam.read_bytes(),
        "time_directories/141/U": redundant_time.read_bytes(),
    }
    # A successful full strip needs exact custody of *all* removed science.
    # Earlier times and MPI partitions omitted by normal finalization are
    # tested separately as refusals, never declared disposable by this fixture.
    for source, member in (
        ("0/U", "time_directories/0/U"),
        ("3.5/p", "time_directories/3.5/p"),
        ("constant/polyMesh/points", "openfoam/constant/polyMesh/points"),
        ("postProcessing/forceCoeffs1/0/coefficient.dat", "openfoam/postProcessing/forceCoeffs1/0/coefficient.dat"),
        ("mesh-evidence/system/blockMeshDict", "openfoam/mesh_evidence/system/blockMeshDict"),
        ("log.simpleFoam", "openfoam/logs/c1_u25/log.simpleFoam"),
        ("VTK/case.vtu", "VTK/case.vtu"),
    ):
        archive_members[member] = (case / source).read_bytes()
    manifest = _write_json(
        evidence / "evidence_manifest.json",
        {
            "casePath": str(case),
            "postPath": str(case),
            "windowStart": 0.0,
            "windowEnd": 141.0,
            "bundleExcludes": ["frames"],
            "files": [
                {
                    "path": name,
                    "byteSize": len(payload),
                    "sha256": hashlib.sha256(payload).hexdigest(),
                }
                for name, payload in archive_members.items()
            ],
        },
    )
    bundle = _write_gzip_evidence_archive(
        evidence / "openfoam_evidence.tar.gz",
        manifest,
        archive_members,
    )

    unknown_path = None
    if unknown:
        unknown_path = _write(case / "operator_notes.dat", b"must survive")

    return {
        "case": case,
        "media_png": media_png,
        "media_video": media_video,
        "frame_png": frame_png,
        "manifest": manifest,
        "bundle": bundle,
        "scaled": scaled,
        "custom": custom,
        "rerender_vtk": rerender_vtk,
        "rerender_series": rerender_series,
        "archived_frame": archived_frame,
        "redundant_openfoam": redundant_openfoam,
        "redundant_time": redundant_time,
        "incomplete_quarantine_controls": incomplete_quarantine_controls,
        "mesh_evidence": mesh_evidence,
        "unknown": unknown_path,
    }


def _clean_store_job(job_id: str) -> Path:
    root = get_settings().job_dir(job_id)
    if root.exists():
        shutil.rmtree(root)
    return root


def _write_remote_pointer(evidence: Path, archive: Path, *, stored_sha: str | None = None) -> Path:
    payload = archive.read_bytes()
    return _write_json(
        evidence / "engine_evidence.remote.json",
        {
            "schemaVersion": 1,
            "format": "tar+zstd",
            "bucket": "airfoils-pro-storage-bucket",
            "objectKey": "solver-evidence/v1/sha256/aa/archive.tar.zst",
            "generation": 1234567890123456789,
            "storedSha256": stored_sha or hashlib.sha256(payload).hexdigest(),
            "storedSize": len(payload),
            "tarSha256": "b" * 64,
            "tarSize": 123,
            "crc32c": base64.b64encode(b"\0\0\0\0").decode("ascii"),
            "zstdLevel": 10,
            "createdAt": "2026-07-15T00:00:00+00:00",
        },
    )


@pytest.mark.parametrize("keep_case_state", [False, True])
def test_strip_retains_known_initialization_evidence_without_permanent_unknowns(tmp_path, keep_case_state):
    job_root = tmp_path / "initialization-evidence"
    paths = _make_realistic_job(job_root)
    retained = []
    for directory in (paths["case"], paths["case"] / "transient_a0"):
        for name in ("pressure-initialization.json", "acoustic-startup.json", "material-domain-diagnostic.json"):
            retained.append(_write(directory / name, b'{"fixture":"retained diagnostic"}'))
        retained.append(_write(directory / "pressure_initialization" / "U.potential", b"initialization velocity"))
        retained.append(_write(directory / "steady_initialization" / "postProcessing" / "coefficient.dat", b"iteration-based history"))
    before = {path: path.read_bytes() for path in retained}
    report = strip_job_dir(job_root, keep_case_state=keep_case_state)
    assert report.unknown_entries == []
    assert {path: path.read_bytes() for path in retained} == before
    assert strip_job_dir(job_root, keep_case_state=keep_case_state).no_op


@pytest.mark.parametrize("keep_case_state", [False, True])
def test_strip_preserves_material_failure_logs_without_an_archive(tmp_path, keep_case_state):
    job_root = tmp_path / "failed-material-job"
    _write_json(job_root / "status.json", {"state": "failed"})
    _write_json(job_root / "result.json", {"state": "failed", "polars": []})
    case = job_root / "cases" / "c1_u1021"
    retained = {}
    ordinary_logs = []
    for directory in (case, case / "transient_a13", case / "transient_a13" / "transient_retry"):
        for temperature in (92.4, 89.1):
            stdout = (
                "Time = 14\n"
                "attempt to use janafThermo<EquationOfState> out of temperature range "
                f"100 -> 2000; T = {temperature}\n"
            )
            failure = material_domain_failure(directory, RunResult("rhoCentralFoam", -15, stdout))
            assert failure is not None
            diagnostic = json.loads((directory / "material-domain-diagnostic.json").read_text())
            log_path = directory / diagnostic["solver_log"]
            assert hashlib.sha256(log_path.read_bytes()).hexdigest() == diagnostic["solver_log_sha256"]
            retained[log_path] = stdout.encode()
        diagnostic_path = directory / "material-domain-diagnostic.json"
        retained[diagnostic_path] = diagnostic_path.read_bytes()
        ordinary_logs.append(_write(directory / "log.rhoCentralFoam", b"ordinary solver output"))
        ordinary_logs.append(_write(directory / "log.material-domain-unrelated", b"unrelated log"))
    assert not list(job_root.rglob("evidence_manifest.json"))
    if keep_case_state:
        report = strip_job_dir(job_root, keep_case_state=True)
        assert report.unknown_entries == []
    # The old test allowed ordinary raw logs to disappear without custody.
    # Full strip now also protects those logs, including early failed jobs
    # which never reached archive finalization.
    with pytest.raises(JobRetentionRefused, match="no exact authenticated archive coverage"):
        strip_job_dir(job_root, keep_case_state=False)
    assert {path: path.read_bytes() for path in retained} == retained
    assert all(path.is_file() for path in ordinary_logs)


def test_material_log_preservation_does_not_classify_a_directory_as_a_diagnostic(tmp_path):
    job_root = tmp_path / "material-log-lookalike"
    _write_json(job_root / "status.json", {"state": "failed"})
    case = job_root / "cases" / "c1_u1021"
    lookalike = case / ("log.material-domain-" + "a" * 64)
    payload = _write(lookalike / "unrecognized", b"keep unknown evidence")
    report = strip_job_dir(job_root)
    assert report.unknown_entries == [lookalike.relative_to(job_root).as_posix()]
    assert payload.read_bytes() == b"keep unknown evidence"
    assert not (job_root / ".stripped.json").exists()


def test_strip_removes_bulk_and_keeps_consumed_files(tmp_path: Path):
    job_root = tmp_path / "job-strip"
    paths = _make_realistic_job(job_root)
    case = paths["case"]

    report = strip_job_dir(job_root)

    assert report.bytes_freed > 0
    assert report.files_removed > 0
    assert report.kept_case_state is False
    assert not (job_root / "meshes").exists()
    for rel in ("0", "141", "3.5", "constant", "system", "postProcessing", "VTK", "dynamicCode"):
        assert not (case / rel).exists()
    assert not (case / "log.simpleFoam").exists()
    # MUST-CATCH (2026-07-17 production canary): a full strip must not leave
    # the archived live mesh-evidence copy as an unknown case entry.
    assert not (case / "mesh-evidence").exists()
    assert report.unknown_entries == []
    assert (case / "a0" / "evidence" / "openfoam").exists()
    assert (case / "a0" / "evidence" / "time_directories").exists()

    for rel in ("request.json", "result.json", "status.json", "runtime.json"):
        assert (job_root / rel).is_file()
    for key in (
        "media_png",
        "media_video",
        "frame_png",
        "manifest",
        "bundle",
        "scaled",
        "custom",
        "rerender_vtk",
        "rerender_series",
        "archived_frame",
    ):
        assert paths[key].is_file(), key
    for control in paths["incomplete_quarantine_controls"]:
        assert control.is_file(), control


def test_finished_urans_archives_immutable_transient_markers_before_full_strip(
    tmp_path: Path,
    monkeypatch,
):
    """MUST-CATCH: guarded OpenCFD 2606 canaries completed physical URANS,
    then retention found immutable transient-root JSON records missing from
    their canonical archives.  Both the trajectory boundary and certified
    early-stop averaging window must be in the real archive before cleanup;
    the mutable watchdog budget must not be mistaken for immutable evidence.
    """

    job_root = tmp_path / "job-forced-urans-retention"
    job_id = job_root.name
    _write_json(job_root / "request.json", {"job_id": job_id})
    _write_json(job_root / "result.json", {"job_id": job_id, "state": "completed"})
    _write_json(job_root / "status.json", {"job_id": job_id, "state": "completed"})
    _write_json(job_root / "runtime.json", {"job_id": job_id, "process_count": 0})

    case = job_root / "cases" / "c0p05_u166_a0"
    transient = case / "transient"
    _write(case / "system" / "controlDict", b"application simpleFoam;\n")
    _write(case / "constant" / "polyMesh" / "points", b"steady mesh\n")
    _write(transient / "system" / "controlDict", b"application pimpleFoam;\n")
    _write(transient / "constant" / "polyMesh" / "points", b"transient mesh\n")
    _write(transient / "0.4" / "U", b"final velocity field\n")
    _write(transient / "0.4" / "p", b"final pressure field\n")

    # Exact bytes and SHA observed in the preserved failed production job.
    transient_start_bytes = b'{\n  "transient_start": 0.0\n}\n'
    transient_start = _write(
        transient / pipeline.TRANSIENT_START_MARKER,
        transient_start_bytes,
    )
    assert hashlib.sha256(transient_start_bytes).hexdigest() == (
        "b50f4dc750325e2969c0c8192e88592d7144f0680651ee69787dce9815b71bcf"
    )
    # Exact bytes and SHA observed in the third failed production canary
    # (job b57cb2d8cee741eaa146b528d6fbdc6f).  This record owns the retained
    # window used to compute the published result; it is not process arming.
    early_stop_bytes = (
        b'{\n'
        b'  "cycles": 2,\n'
        b'  "frame_count": 58,\n'
        b'  "frames_per_cycle": 29.0,\n'
        b'  "mean_drift": 0.014638154531983683,\n'
        b'  "period_s": 0.004088886963848821,\n'
        b'  "reason": "two stable periods with sufficient frames",\n'
        b'  "retain_from": 0.0013769880265579494,\n'
        b'  "similarity": 0.02387152845931142,\n'
        b'  "window_end": 0.0179609,\n'
        b'  "window_start": 0.009783126072302356\n'
        b'}\n'
    )
    early_stop = _write(
        transient / pipeline.URANS_EARLY_STOP_MARKER,
        early_stop_bytes,
    )
    assert hashlib.sha256(early_stop_bytes).hexdigest() == (
        "fb4225b911b1713d05163ced26291eaa0610a1e80b7c2ffdbb37641ecc293fb3"
    )
    march_budget = _write_json(
        transient / pipeline.MARCH_BUDGET_MARKER_FILENAME,
        {"end_t": 0.4, "budget_s": 14400.0, "wall_start": 123.0},
    )

    monkeypatch.setattr(
        pipeline,
        "get_settings",
        lambda: Settings(
            data_dir=tmp_path,
            evidence_bucket=None,
            evidence_remote_only=False,
        ),
    )
    outcome = CaseOutcome(
        spec=CaseSpec(chord=0.05, speed=166.0, aoa_deg=0.0),
        reynolds=568_493,
        unsteady=True,
    )
    pipeline._archive_case_evidence(case, transient, outcome)

    evidence = case / "evidence"
    manifest_path = evidence / "evidence_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    archived_start_path = "openfoam/transient/transient_start.json"
    start_entry = next(
        entry
        for entry in manifest["files"]
        if entry["path"] == archived_start_path
    )
    assert start_entry["role"] == "continuation_state"
    assert start_entry["sha256"] == hashlib.sha256(
        transient_start_bytes
    ).hexdigest()
    assert start_entry["byteSize"] == len(transient_start_bytes)
    archived_early_stop_path = "openfoam/transient/urans_early_stop.json"
    early_stop_entry = next(
        entry
        for entry in manifest["files"]
        if entry["path"] == archived_early_stop_path
    )
    assert early_stop_entry["role"] == "quality_evidence"
    assert early_stop_entry["sha256"] == hashlib.sha256(
        early_stop_bytes
    ).hexdigest()
    assert early_stop_entry["byteSize"] == len(early_stop_bytes)
    assert all(
        entry["path"] != "openfoam/transient/march_budget.json"
        for entry in manifest["files"]
    )
    start_artifact = next(
        artifact
        for artifact in outcome.evidence_artifacts
        if artifact.path == f"evidence/{archived_start_path}"
    )
    assert start_artifact.kind == "dictionary"
    assert start_artifact.role == "continuation_state"
    assert start_artifact.sha256 == start_entry["sha256"]
    early_stop_artifact = next(
        artifact
        for artifact in outcome.evidence_artifacts
        if artifact.path == f"evidence/{archived_early_stop_path}"
    )
    assert early_stop_artifact.kind == "field_data"
    assert early_stop_artifact.role == "quality_evidence"
    assert early_stop_artifact.sha256 == early_stop_entry["sha256"]

    # Inspect the actual canonical tar.zst, not merely the unpacked staging
    # copy or manifest claim.  The verified extractor authenticates all bundled
    # members against the manifest before making the selected evidence visible.
    restored = tmp_path / "restored-forced-urans-evidence"
    extract_verified_evidence_archive(
        evidence / "engine_evidence.tar.zst",
        restored,
        compression="zstd",
        include_prefixes=(archived_start_path, archived_early_stop_path),
        expected_manifest=manifest_path.read_bytes(),
    )
    archived_transient_start = evidence / archived_start_path
    archived_early_stop = evidence / archived_early_stop_path
    assert archived_transient_start.read_bytes() == transient_start_bytes
    assert archived_early_stop.read_bytes() == early_stop_bytes
    assert (restored / archived_start_path).read_bytes() == transient_start_bytes
    assert (restored / archived_early_stop_path).read_bytes() == early_stop_bytes
    archive = evidence / "engine_evidence.tar.zst"
    pointer = _write_remote_pointer(evidence, archive)
    # Production remote-only finalization removes this unpacked duplicate only
    # after a pinned all-member restore, while retaining the canonical archive,
    # manifest and pointer until database acknowledgement.
    shutil.rmtree(evidence / "openfoam")
    assert not archived_transient_start.exists()

    report = strip_job_dir(job_root)

    assert not transient_start.exists()
    assert not early_stop.exists()
    assert not march_budget.exists()
    assert archive.is_file()
    assert manifest_path.is_file()
    assert pointer.is_file()
    assert (restored / archived_start_path).read_bytes() == transient_start_bytes
    assert (restored / archived_early_stop_path).read_bytes() == early_stop_bytes
    assert report.unknown_entries == []


def test_keep_case_state_preserves_continuation_and_packaged_evidence(tmp_path: Path):
    job_root = tmp_path / "job-keep-state"
    paths = _make_realistic_job(job_root)
    case = paths["case"]
    transient_start = _write(
        case / "transient" / pipeline.TRANSIENT_START_MARKER,
        b'{\n  "transient_start": 0.0\n}\n',
    )
    early_stop = _write_json(
        case / "transient" / pipeline.URANS_EARLY_STOP_MARKER,
        {"retain_from": 0.1, "period_s": 0.02, "cycles": 2},
    )
    march_budget = _write_json(
        case / "transient" / pipeline.MARCH_BUDGET_MARKER_FILENAME,
        {"end_t": 0.4, "budget_s": 14400.0, "wall_start": 123.0},
    )

    # Prod cases symlink constant/polyMesh into the shared job-root meshes/
    # store (jobs.py mesh_reuse_mode="symlink"); a dangling link makes the
    # saved case not restartable, so this mode MUST keep meshes/ alive.
    poly = case / "constant" / "polyMesh"
    assert poly.is_symlink()
    _write(case / "processor0" / "141" / "U", b"decomposed")

    report = strip_job_dir(job_root, keep_case_state=True)

    assert report.kept_case_state is True
    assert (job_root / "meshes").exists()
    for rel in ("0", "141", "3.5", "constant", "system", "postProcessing", "processor0"):
        assert (case / rel).exists()
    assert paths["mesh_evidence"].is_file()
    assert transient_start.is_file()
    assert early_stop.is_file()
    assert march_budget.is_file()
    assert not (case / "VTK").exists()
    assert (case / "log.simpleFoam").is_file()
    # MUST-CATCH (continuation restartability): the shared-mesh symlink still
    # resolves to real mesh files after a case-state-preserving strip.
    assert (case / "constant" / "polyMesh" / "points").is_file()
    assert (case / "a0" / "evidence" / "openfoam").exists()
    assert (case / "a0" / "evidence" / "time_directories").exists()
    assert paths["rerender_vtk"].is_file()


def test_remote_pointer_alone_never_authorizes_raw_vtk_or_local_zstd_removal(
    tmp_path: Path,
):
    job_root = tmp_path / "job-remote-backed"
    paths = _make_realistic_job(job_root)
    evidence = paths["case"] / "a0" / "evidence"
    archive = _write(evidence / "engine_evidence.tar.zst", b"verified-zstd")
    pointer = _write_remote_pointer(evidence, archive)

    strip_job_dir(job_root)

    assert pointer.is_file()
    assert paths["manifest"].is_file()
    assert archive.is_file()
    assert (evidence / "VTK").is_dir()
    assert (evidence / "openfoam").exists()
    assert (evidence / "time_directories").exists()
    # The legacy encoding is retained for the dedicated migration to prove
    # tar equivalence before it removes that historical source.
    assert paths["bundle"].is_file()


def test_awaiting_database_registration_prevents_retention_cleanup(
    tmp_path: Path,
) -> None:
    job_root = tmp_path / "job-migration-pending"
    paths = _make_realistic_job(job_root)
    evidence = paths["case"] / "a0" / "evidence"
    archive = _write(evidence / "engine_evidence.tar.zst", b"verified-zstd")
    _write_remote_pointer(evidence, archive)
    receipt = _write_json(
        evidence / "storage_migration.json",
        {"schemaVersion": 1, "state": "awaiting_database_registration"},
    )

    report = strip_job_dir(job_root)

    for path in (
        archive,
        paths["bundle"],
        paths["rerender_vtk"],
        paths["redundant_openfoam"],
        paths["redundant_time"],
    ):
        assert path.exists(), path
    assert str(receipt.relative_to(job_root)) in report.unknown_entries


def test_mismatched_remote_pointer_never_authorizes_evidence_deletion(tmp_path: Path):
    job_root = tmp_path / "job-bad-pointer"
    paths = _make_realistic_job(job_root)
    evidence = paths["case"] / "a0" / "evidence"
    archive = _write(evidence / "engine_evidence.tar.zst", b"local-zstd")
    pointer = _write_remote_pointer(evidence, archive, stored_sha="f" * 64)

    report = strip_job_dir(job_root)

    assert archive.is_file()
    assert paths["rerender_vtk"].is_file()
    assert (evidence / "openfoam").exists()
    assert (evidence / "time_directories").exists()
    assert str(pointer.relative_to(job_root)) in report.unknown_entries


@pytest.mark.parametrize("bundle_bytes", [b"", b"truncated-not-a-tar"])
def test_invalid_local_bundle_refuses_full_strip_before_mutation(
    tmp_path: Path,
    bundle_bytes: bytes,
) -> None:
    job_root = tmp_path / "job-corrupt-bundle"
    paths = _make_realistic_job(job_root)
    paths["bundle"].write_bytes(bundle_bytes)

    with pytest.raises(JobRetentionRefused, match="no local evidence archive"):
        strip_job_dir(job_root)

    assert (job_root / "meshes" / "c1" / "constant" / "polyMesh" / "points").is_file()
    assert (paths["case"] / "141" / "U").is_file()
    assert paths["bundle"].is_file()
    assert paths["rerender_vtk"].is_file()
    assert paths["redundant_openfoam"].is_file()
    assert paths["redundant_time"].is_file()
    assert not (job_root / ".stripped.json").exists()


def test_truncated_production_style_gzip_preserves_all_live_and_raw_evidence(
    tmp_path: Path,
) -> None:
    """MUST-CATCH: job 7dcc.../a19 had a present but truncated gzip.

    Retention must authenticate the bundle before its first removal.  Keeping
    only the corrupt archive after deleting the shared mesh and live case would
    make the completed result neither reproducible nor continuable.
    """

    job_root = tmp_path / "7dcc-retention-regression"
    paths = _make_realistic_job(job_root)
    case = paths["case"]
    _write(case / "processor0" / "141" / "U", b"decomposed")
    (case / "a0").rename(case / "a19")
    evidence = case / "a19" / "evidence"
    gzip_archive = evidence / "openfoam_evidence.tar.gz"
    complete_bundle = gzip_archive.read_bytes()
    truncated_bundle = complete_bundle[:-8]
    gzip_archive.write_bytes(truncated_bundle)

    with pytest.raises(JobRetentionRefused, match="no local evidence archive"):
        strip_job_dir(job_root)

    # Shared mesh and the complete live solver state survive the failed proof.
    assert (job_root / "meshes" / "c1" / "constant" / "polyMesh" / "points").is_file()
    for relative in (
        "0/U",
        "141/U",
        "3.5/p",
        "constant/polyMesh/points",
        "system/controlDict",
        "postProcessing/forceCoeffs1/0/coefficient.dat",
        "VTK/case.vtu",
        "processor0/141/U",
        "log.simpleFoam",
    ):
        assert (case / relative).is_file(), relative

    # The corrupt source and every unpacked raw/rerender source also survive.
    assert gzip_archive.read_bytes() == truncated_bundle
    for relative in (
        "VTK/window.vtu",
        "VTK/window.series",
        "openfoam/system/controlDict",
        "time_directories/141/U",
    ):
        assert (evidence / relative).is_file(), relative
    assert not (job_root / ".stripped.json").exists()


def test_one_valid_alternate_archive_allows_full_strip(tmp_path: Path) -> None:
    job_root = tmp_path / "job-valid-alternate-archive"
    paths = _make_realistic_job(job_root)
    evidence = paths["case"] / "a0" / "evidence"
    transcode_gzip_tar_to_zst(
        paths["bundle"],
        evidence / "engine_evidence.tar.zst",
    )
    paths["bundle"].write_bytes(paths["bundle"].read_bytes()[:-8])

    report = strip_job_dir(job_root)

    assert report.unknown_entries == []
    assert not (job_root / "meshes").exists()
    assert (job_root / ".stripped.json").is_file()


def test_every_evidence_directory_passes_before_full_strip_mutates_job(
    tmp_path: Path,
) -> None:
    job_root = tmp_path / "job-one-corrupt-segment"
    paths = _make_realistic_job(job_root)
    case = paths["case"]
    shutil.copytree(case / "a0", case / "a1")
    corrupt = case / "a1" / "evidence" / "openfoam_evidence.tar.gz"
    corrupt.write_bytes(corrupt.read_bytes()[:-8])

    with pytest.raises(JobRetentionRefused, match="cases/c1_u25/a1/evidence"):
        strip_job_dir(job_root)

    assert (job_root / "meshes" / "c1" / "constant" / "polyMesh" / "points").is_file()
    assert (case / "141" / "U").is_file()
    assert paths["bundle"].is_file()
    assert corrupt.is_file()
    assert not (job_root / ".stripped.json").exists()


@pytest.mark.parametrize("state", ["completed", "failed", "cancelled"])
@pytest.mark.parametrize("relative", [
    "cases/c1_u25/1e-2/U",
    "cases/c1_u25/processor0/141/U",
    "cases/c1_u25/processors4/141/U",
    "cases/c1_u25/transient_a0/0.1/U",
    "cases/c1_u25/transient_a0/transient_retry/0.2/p",
    "cases/c1_u25/constant/transportProperties",
    "cases/c1_u25/system/fvSchemes",
    "cases/c1_u25/postProcessing/yPlus/0/yPlus.dat",
    "cases/c1_u25/mesh-evidence/system/meshDict",
    "cases/c1_u25/VTK/earlier.vtu",
    "cases/c1_u25/log.pimpleFoam",
    "meshes/unused/constant/polyMesh/points",
])
def test_full_strip_covers_every_scientific_deletion_target_before_any_removal(
    tmp_path: Path, state: str, relative: str,
) -> None:
    root = tmp_path / "partial-job"
    _make_realistic_job(root)
    _write_json(root / "status.json", {"state": state, "completed_cases": 1})
    _write_json(root / "result.json", {"state": state, "polars": []})
    _write(root / relative, b"unpackaged scientific state")
    # Even known disposable state must survive a refused whole-job preflight.
    _write(root / "cases/c1_u25/transient_a0/march_budget.json", b"process arming")
    before = _retention_snapshot(root)

    with pytest.raises(JobRetentionRefused, match="no exact authenticated archive coverage"):
        strip_job_dir(root)

    assert _retention_snapshot(root) == before


@pytest.mark.parametrize("relative", [
    "cases/sibling/141/U",
    "cases/c1_u25/transient_a1/141/U",
    "cases/c1_u25/processor0/141/U",
    "meshes/sibling/constant/polyMesh/points",
])
def test_equal_bytes_in_a_sibling_archive_do_not_prove_source_custody(tmp_path: Path, relative: str):
    root = tmp_path / "sibling-scope"
    paths = _make_realistic_job(root)
    # Matching an archive checksum somewhere in the job is insufficient: the
    # file must belong to the exact source identified by that manifest.
    payload = (paths["case"] / "141/U").read_bytes() if relative.endswith("/U") else b"mesh-points"
    _write(root / relative, payload)
    before = _retention_snapshot(root)
    with pytest.raises(JobRetentionRefused, match="no exact authenticated archive coverage"):
        strip_job_dir(root)
    assert _retention_snapshot(root) == before


@pytest.mark.parametrize("fault", [
    "missing-manifest", "missing-archive", "empty-bundle", "missing-source",
    "wrong-case", "wrong-post", "excluded-fields", "changed-live-bytes", "linked-time",
])
def test_full_strip_refuses_missing_stale_or_ambiguous_coverage(tmp_path: Path, fault: str):
    root = tmp_path / "damaged-proof"
    paths = _make_realistic_job(root)
    manifest = json.loads(paths["manifest"].read_bytes())
    with tarfile.open(paths["bundle"], "r:gz") as archive:
        members = {
            member.name: archive.extractfile(member).read()
            for member in archive if member.isfile() and member.name != "evidence_manifest.json"
        }
    if fault == "missing-manifest":
        paths["manifest"].unlink()
    elif fault == "missing-archive":
        paths["bundle"].unlink()
    elif fault == "changed-live-bytes":
        # Same length, different bytes: a size-only proof would lose this state.
        (paths["case"] / "141/U").write_bytes(b"V141")
    elif fault == "linked-time":
        saved = tmp_path / "saved-time"
        (paths["case"] / "141").rename(saved)
        (paths["case"] / "141").symlink_to(saved, target_is_directory=True)
    else:
        if fault == "empty-bundle":
            manifest["files"] = []
            members = {}
        elif fault == "missing-source":
            manifest.pop("casePath")
        elif fault == "wrong-case":
            manifest["casePath"] = str(root / "cases/sibling")
            manifest["postPath"] = manifest["casePath"]
        elif fault == "wrong-post":
            manifest["postPath"] = str(paths["case"] / "transient_a0")
        elif fault == "excluded-fields":
            manifest["bundleExcludes"].append("time_directories")
            members = {name: data for name, data in members.items() if not name.startswith("time_directories/")}
        _write_json(paths["manifest"], manifest)
        _write_gzip_evidence_archive(paths["bundle"], paths["manifest"], members)
    before = _retention_snapshot(root)

    with pytest.raises(JobRetentionRefused, match="full strip refused"):
        strip_job_dir(root)

    assert _retention_snapshot(root) == before
    if fault == "linked-time":
        assert (saved / "U").read_bytes() == b"U141"


def test_full_strip_still_removes_only_disposable_process_state_without_an_archive(tmp_path):
    root = tmp_path / "disposable"
    _write_json(root / "status.json", {"state": "cancelled", "completed_cases": 0})
    compiler = _write(root / "cases/case/dynamicCode/code.C", b"generated code")
    budget = _write(root / "cases/case/transient/march_budget.json", b"mutable watchdog")
    diagnostic = _write(root / "cases/case/material-domain-diagnostic.json", b"retained diagnostic")

    report = strip_job_dir(root)

    assert not compiler.exists() and not budget.exists()
    assert diagnostic.read_bytes() == b"retained diagnostic"
    assert report.unknown_entries == []
    assert strip_job_dir(root).no_op


def test_case_state_strip_does_not_require_complete_local_archive(
    tmp_path: Path,
) -> None:
    job_root = tmp_path / "job-keep-state-corrupt-bundle"
    paths = _make_realistic_job(job_root)
    paths["bundle"].write_bytes(paths["bundle"].read_bytes()[:-8])

    report = strip_job_dir(job_root, keep_case_state=True)

    assert report.kept_case_state is True
    assert (job_root / "meshes").is_dir()
    assert (paths["case"] / "141" / "U").is_file()
    assert paths["bundle"].is_file()


def test_uncovered_full_upgrade_preserves_the_continuation_strip_and_all_remaining_state(tmp_path):
    root = tmp_path / "continuation-upgrade"
    paths = _make_realistic_job(root)
    _write(paths["case"] / "processor0/141/U", b"unarchived restart")
    strip_job_dir(root, keep_case_state=True)
    before = _retention_snapshot(root)

    with pytest.raises(JobRetentionRefused, match="processor0/141/U.*no exact authenticated archive coverage"):
        strip_job_dir(root)

    assert _retention_snapshot(root) == before
    assert strip_job_dir(root, keep_case_state=True).no_op


def test_strip_idempotency_uses_marker(tmp_path: Path):
    job_root = tmp_path / "job-idempotent"
    _make_realistic_job(job_root)

    first = strip_job_dir(job_root)
    second = strip_job_dir(job_root)

    assert first.no_op is False
    assert (job_root / ".stripped.json").is_file()
    marker = json.loads((job_root / ".stripped.json").read_text())
    assert marker["schemaVersion"] == 2
    assert marker["complete"] is True
    assert second.no_op is True
    assert second.bytes_freed == 0
    assert second.files_removed == 0


def test_unknown_case_entries_are_retained_and_reported(tmp_path: Path):
    job_root = tmp_path / "job-unknown"
    paths = _make_realistic_job(job_root, unknown=True)

    report = strip_job_dir(job_root)

    assert paths["unknown"].is_file()
    assert "cases/c1_u25/operator_notes.dat" in report.unknown_entries
    # An incomplete pass must remain retryable.  A strength-only success marker
    # hid this unknown forever in production, even after a later engine learned
    # how to archive/remove it.
    assert not (job_root / ".stripped.json").exists()

    paths["unknown"].unlink()
    retried = strip_job_dir(job_root)
    assert retried.no_op is False
    assert retried.unknown_entries == []
    assert (job_root / ".stripped.json").is_file()


def test_legacy_strength_marker_is_not_complete_retention_proof(tmp_path: Path):
    """MUST-CATCH: schema-1 wrote a marker despite retained unknown entries.

    A legacy full-strength marker must get one real fail-safe re-evaluation,
    not suppress cleanup solely because its requested mode was already full.
    """

    job_root = tmp_path / "job-legacy-strip-marker"
    paths = _make_realistic_job(job_root)
    _write_json(
        job_root / ".stripped.json",
        {
            "timestamp": "2026-07-17T00:00:00+00:00",
            "mode": "full",
            "keep_case_state": False,
            "bytes_freed": 1,
            "files_removed": 1,
            "dirs_removed": 1,
        },
    )

    report = strip_job_dir(job_root)

    assert report.no_op is False
    assert report.unknown_entries == []
    assert not paths["case"].joinpath("constant").exists()
    marker = json.loads((job_root / ".stripped.json").read_text())
    assert marker["schemaVersion"] == 2
    assert marker["complete"] is True


def test_unrecognized_transient_json_is_not_deleted_by_marker_allowlist(tmp_path: Path):
    job_root = tmp_path / "job-unknown-transient-json"
    paths = _make_realistic_job(job_root)
    unknown = _write_json(
        paths["case"] / "transient" / "operator_diagnostic.json",
        {"must_survive": True},
    )

    report = strip_job_dir(job_root)

    assert unknown.is_file()
    assert (
        "cases/c1_u25/transient/operator_diagnostic.json"
        in report.unknown_entries
    )


def test_full_strip_retains_immutable_markers_without_exact_archive_members(
    tmp_path: Path,
    monkeypatch,
):
    """False-positive guard for the preserved failed production generation.

    Old engines left real trajectory/quality records but their manifest/archive
    did not contain those members.  A filename match alone must never authorize
    deletion; the unrelated mutable watchdog marker remains safe to remove.
    """

    job_root = tmp_path / "job-old-source-unarchived-start"
    job_id = job_root.name
    _write_json(job_root / "request.json", {"job_id": job_id})
    _write_json(job_root / "result.json", {"job_id": job_id, "state": "completed"})
    _write_json(job_root / "status.json", {"job_id": job_id, "state": "completed"})
    _write_json(job_root / "runtime.json", {"job_id": job_id, "process_count": 0})
    case = job_root / "cases" / "c0p05_u166_a0"
    transient = case / "transient"
    _write(case / "system" / "controlDict", b"application simpleFoam;\n")
    _write(case / "constant" / "polyMesh" / "points", b"steady mesh\n")
    _write(transient / "system" / "controlDict", b"application pimpleFoam;\n")
    _write(transient / "constant" / "polyMesh" / "points", b"transient mesh\n")
    _write(transient / "0.4" / "U", b"final velocity field\n")
    _write(transient / "0.4" / "p", b"final pressure field\n")
    monkeypatch.setattr(
        pipeline,
        "get_settings",
        lambda: Settings(
            data_dir=tmp_path,
            evidence_bucket=None,
            evidence_remote_only=False,
        ),
    )
    pipeline._archive_case_evidence(
        case,
        transient,
        CaseOutcome(
            spec=CaseSpec(chord=0.05, speed=166.0, aoa_deg=0.0),
            reynolds=568_493,
            unsteady=True,
        ),
    )
    manifest = json.loads(
        (case / "evidence" / "evidence_manifest.json").read_text(
            encoding="utf-8"
        )
    )
    assert all(
        entry["path"]
        not in {
            "openfoam/transient/transient_start.json",
            "openfoam/transient/urans_early_stop.json",
        }
        for entry in manifest["files"]
    )
    assert (case / "evidence" / "engine_evidence.tar.zst").is_file()

    # Recreate the exact preserved old-engine condition: the live files exist,
    # but the already-finalized immutable generation has no marker member.
    transient_start = _write(
        transient / pipeline.TRANSIENT_START_MARKER,
        b'{\n  "transient_start": 0.0\n}\n',
    )
    early_stop = _write(
        transient / pipeline.URANS_EARLY_STOP_MARKER,
        b'{\n  "retain_from": 0.0,\n  "period_s": 0.01\n}\n',
    )
    march_budget = _write_json(
        transient / pipeline.MARCH_BUDGET_MARKER_FILENAME,
        {"end_t": 0.4, "budget_s": 14400.0, "wall_start": 123.0},
    )

    report = strip_job_dir(job_root)

    assert transient_start.is_file()
    assert early_stop.is_file()
    assert not march_budget.exists()
    assert report.unknown_entries == [
        "cases/c0p05_u166_a0/transient/transient_start.json",
        "cases/c0p05_u166_a0/transient/urans_early_stop.json",
    ]
    assert not (job_root / ".stripped.json").exists()


def test_windowless_evidence_keeps_only_the_latest_real_field_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_root = tmp_path / "cancelled-windowless"
    _write_json(job_root / "status.json", {"state": "cancelled", "completed_cases": 1})
    case = job_root / "cases" / "case"
    transient = case / "transient"
    _write(case / "system" / "controlDict", b"application simpleFoam;\n")
    _write(transient / "system" / "controlDict", b"application pimpleFoam;\n")
    for time_name in ("0.1", "0.2", "0.3"):
        _write(transient / time_name / "U", time_name.encode("ascii"))
        _write(transient / time_name / "p", time_name.encode("ascii"))
    monkeypatch.setattr(
        pipeline,
        "get_settings",
        lambda: Settings(
            data_dir=tmp_path,
            evidence_bucket=None,
            evidence_remote_only=False,
        ),
    )

    outcome = CaseOutcome(
        spec=CaseSpec(chord=0.05, speed=90.0, aoa_deg=14.0),
        reynolds=300_000,
        unsteady=True,
        converged=False,
    )
    pipeline._archive_case_evidence(case, transient, outcome)

    manifest = json.loads(
        (case / "evidence" / "evidence_manifest.json").read_text()
    )
    time_members = sorted(
        entry["path"]
        for entry in manifest["files"]
        if entry["role"] == "time_directory"
    )
    assert time_members == [
        "time_directories/0.3/U",
        "time_directories/0.3/p",
    ]
    before = _retention_snapshot(job_root)
    with pytest.raises(JobRetentionRefused, match="0.1/U.*no exact authenticated archive coverage"):
        strip_job_dir(job_root)
    assert _retention_snapshot(job_root) == before


def test_exact_evidence_window_is_independent_of_media_rendering(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_root = tmp_path / "selected-window"
    _write_json(job_root / "status.json", {"state": "completed"})
    case = job_root / "cases" / "case"
    transient = case / "transient"
    _write(case / "system" / "controlDict", b"application simpleFoam;\n")
    _write(transient / "system" / "controlDict", b"application pimpleFoam;\n")
    for time_name in ("0.1", "0.2", "0.3", "0.4"):
        _write(transient / time_name / "U", time_name.encode("ascii"))
    monkeypatch.setattr(
        pipeline,
        "get_settings",
        lambda: Settings(
            data_dir=tmp_path,
            evidence_bucket=None,
            evidence_remote_only=False,
        ),
    )

    outcome = CaseOutcome(
        spec=CaseSpec(chord=0.05, speed=90.0, aoa_deg=14.0),
        reynolds=300_000,
        # Certified no-shedding URANS is displayed as steady-equivalent, but
        # its field evidence still belongs to the real retained URANS window.
        unsteady=False,
        converged=True,
        force_history=ForceHistory(
            t=[0.1, 0.2, 0.3, 0.4],
            cl=[0.1, 0.1, 0.1, 0.1],
            cd=[0.01, 0.01, 0.01, 0.01],
            cm=[0.0, 0.0, 0.0, 0.0],
            window_start=0.2,
            window_end=0.3,
        ),
    )
    start, end = pipeline._retained_field_evidence_window(outcome, None)
    pipeline._archive_case_evidence(
        case,
        transient,
        outcome,
        start_time=start,
        end_time=end,
        requested_fields=[],
    )

    manifest = json.loads(
        (case / "evidence" / "evidence_manifest.json").read_text()
    )
    assert sorted(
        entry["path"]
        for entry in manifest["files"]
        if entry["role"] == "time_directory"
    ) == ["time_directories/0.2/U", "time_directories/0.3/U"]
    before = _retention_snapshot(job_root)
    with pytest.raises(JobRetentionRefused, match="0.1/U.*no exact authenticated archive coverage"):
        strip_job_dir(job_root)
    assert _retention_snapshot(job_root) == before


def test_running_guard_refuses_strip_and_delete(tmp_path: Path):
    job_root = tmp_path / "job-running"
    _make_realistic_job(job_root)
    with (job_root / ".execute.lock").open("w") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(JobRetentionRefused):
            strip_job_dir(job_root)
        with pytest.raises(JobRetentionRefused):
            delete_job_dir(job_root)


def test_released_fresh_lock_does_not_delay_terminal_retention(tmp_path: Path):
    job_root = tmp_path / "job-released-lock"
    _make_realistic_job(job_root)
    _write(job_root / ".execute.lock", b"released moments ago")

    report = strip_job_dir(job_root)

    assert report.bytes_freed > 0


def test_api_strip_preserves_served_media_and_reports_maintenance():
    client = TestClient(app)
    job_id = "retention-api-strip"
    job_root = _clean_store_job(job_id)
    paths = _make_realistic_job(job_root)
    uncovered = _write(paths["case"] / "transient_a13/0.1/U", b"partial cancelled attempt")
    before = _retention_snapshot(job_root)
    refused = client.post(f"/jobs/{job_id}/strip", json={"keep_case_state": False})
    assert refused.status_code == 409
    assert "no exact authenticated archive coverage" in refused.json()["detail"]
    assert _retention_snapshot(job_root) == before
    # Remove only this deliberately unarchived test input, then exercise the
    # unchanged successful HTTP/media/maintenance journey below.
    uncovered.unlink()

    response = client.post(f"/jobs/{job_id}/strip", json={"keep_case_state": False})

    assert response.status_code == 200
    body = response.json()
    assert body["bytes_freed"] > 0
    assert body["unknown_entries_count"] == 0

    media = client.get(f"/jobs/{job_id}/files/cases/c1_u25/a0/images/velocity_magnitude.png")
    assert media.status_code == 200
    assert media.content.startswith(b"\x89PNG")

    jobs = client.get("/maintenance/jobs").json()
    # Cross-runtime contract pin: wrapped {"items": [...]}, never a bare list
    # (the node orphan sweep iterates response.items — incident 2026-07-10:
    # a bare list shipped and every prod orphan sweep failed "not iterable").
    assert isinstance(jobs, dict)
    assert any(row["job_id"] == job_id and row["mtime_epoch"] > 0 and row["bytes"] is None for row in jobs["items"])

    disk = client.get("/maintenance/disk").json()
    assert disk["total_bytes"] > 0
    assert disk["free_bytes"] >= 0
    assert 0 <= disk["used_pct"] <= 100


def test_api_running_guard_and_delete_status_codes(tmp_path):
    from airfoilfoam.automatic_retention import direct_request, disposable
    local = tmp_path / "legacy-mirror"
    _write_json(local / "request.json", {"execution_id":None})
    _write_json(local / "status.json", {"job_id":local.name,"state":"cancelled","completed_cases":0})
    _write(local / ".execute.lock", b"")
    record = _write(local / "cases/c0/a0/evidence/historical_raw_custody.database.json", b"registered physical custody")
    original = _write(record.parent / "engine_evidence.tar.zst", b"original stored bytes")
    with pytest.raises(JobRetentionRefused):
        disposable(local, None)
    with pytest.raises(JobRetentionRefused):
        strip_job_dir(local, keep_case_state=False, source_guard=direct_request)
    assert original.read_bytes() == b"original stored bytes" and record.is_file()
    redirected = tmp_path / "direct-case-with-alias"
    _write_json(redirected / "request.json", {"execution_id":None})
    _write_json(redirected / "status.json", {"job_id":redirected.name,"state":"failed","completed_cases":0})
    (redirected/"cases").mkdir()
    (redirected/"cases/other").symlink_to(local/"cases/c0",target_is_directory=True)
    with pytest.raises(JobRetentionRefused, match="unknown linked case"):
        strip_job_dir(redirected, keep_case_state=False, source_guard=direct_request)
    assert original.read_bytes() == b"original stored bytes"

    client = TestClient(app)
    running_id = "retention-api-running"
    running_root = _clean_store_job(running_id)
    _make_realistic_job(running_root)
    with (running_root / ".execute.lock").open("w") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert client.post(f"/jobs/{running_id}/strip", json={}).status_code == 409
        assert client.delete(f"/jobs/{running_id}").status_code == 409

    delete_id = "retention-api-delete"
    delete_root = _clean_store_job(delete_id)
    _make_realistic_job(delete_root)

    deleted = client.delete(f"/jobs/{delete_id}")
    assert deleted.status_code == 200
    assert deleted.json()["bytes_freed"] > 0
    assert not delete_root.exists()
    assert client.delete("/jobs/retention-api-missing").status_code == 404


@pytest.mark.parametrize("first_import", [
    "automatic_retention", "closed_progressive_retention", "working_file_recovery", "working_file_restore",
    "worker_retirement", "legacy_closed_rans", "cancelled_zero_output",
])
def test_worker_retirement_sweeper_retention_imports_only_docker_copy_sources(tmp_path, first_import):
    import shlex
    import subprocess
    import sys
    from airfoilfoam.evidence_store import verify_local_archive_manifest_members
    import textwrap

    from airfoilfoam.force_coefficient_files import FORCE_COEFFICIENT_FILENAMES, force_coefficient_file_generation
    from airfoilfoam.openfoam import dialects

    assert dialects.force_coefficient_file_generation is force_coefficient_file_generation
    assert tuple(dict.fromkeys(d.coefficient_filename for d in dialects._DIALECTS)) == FORCE_COEFFICIENT_FILENAMES
    repo = Path(__file__).resolve().parents[1]
    image = tmp_path / "image"
    stage = None
    # Derive membership from the real Dockerfile rather than a second file list.
    for line in (repo / "docker/Dockerfile.node").read_text().replace("\\\n", " ").splitlines():
        parts = shlex.split(line, comments=True)
        if not parts:
            continue
        if parts[0] == "FROM":
            stage = parts[-1]
        if stage == "sweeper" and parts[0] == "COPY" and any(p.startswith("src/airfoilfoam/") for p in parts[1:-1]):
            destination = image / Path(parts[-1]).relative_to("/")
            destination.mkdir(parents=True, exist_ok=True)
            for source in parts[1:-1]:
                assert source.startswith("src/airfoilfoam/") and (repo / source).is_file()
                shutil.copyfile(repo / source, destination / Path(source).name)
    source_root = image / "app/src"
    assert (source_root / "airfoilfoam/__init__.py").is_file()
    assert not (source_root / "airfoilfoam/openfoam").exists()
    assert not (source_root / "airfoilfoam/models.py").exists()
    probe = textwrap.dedent("""\
        import importlib
        from importlib.machinery import PathFinder
        from pathlib import Path
        import sys

        root = Path(sys.argv[1]).resolve()
        class ShippedPackageFinder:
            @staticmethod
            def find_spec(fullname, path=None, target=None):
                # The retention image deliberately omits the HTTP framework.
                if fullname.split(".", 1)[0] in ("fastapi", "starlette"):
                    raise ModuleNotFoundError(fullname + " is absent from the retention runtime")
                if fullname == "airfoilfoam" or fullname.startswith("airfoilfoam."):
                    spec = PathFinder.find_spec(fullname, [str(root)] if path is None else path)
                    if spec is None or spec.origin is None or not Path(spec.origin).resolve().is_relative_to(root):
                        raise ModuleNotFoundError(fullname + " is absent from the Docker COPY files")
                    return spec
        # Refuse editable installs and other full-tree fallbacks, even in this venv.
        sys.meta_path.insert(0, ShippedPackageFinder())
        importlib.import_module("airfoilfoam." + sys.argv[2])
        from airfoilfoam.automatic_retention import main
        from airfoilfoam.closed_progressive_retention import reclaim_closed_progressive_files
        from airfoilfoam.working_file_recovery import recover
        from airfoilfoam.force_coefficient_files import FORCE_COEFFICIENT_FILENAMES, force_coefficient_file_generation

        assert all(callable(f) for f in (main, reclaim_closed_progressive_files, recover))
        assert "airfoilfoam.openfoam" not in sys.modules and "numpy" not in sys.modules
        assert "fastapi" not in sys.modules and "starlette" not in sys.modules
        for filename in FORCE_COEFFICIENT_FILENAMES:
            stem = Path(filename).stem
            assert force_coefficient_file_generation(filename) == (filename, -1)
            for digits in ("0", "12", "012"):
                assert force_coefficient_file_generation(stem + "_" + digits + ".dat") == (filename, int(digits))
            for digits in ("-1", "1.5", "١", ""):
                assert force_coefficient_file_generation(stem + "_" + digits + ".dat") is None
        assert force_coefficient_file_generation("unrelated.dat") is None
    """)
    result = subprocess.run(
        [sys.executable, "-IB", "-c", probe, str(source_root), first_import],
        cwd=image, capture_output=True, text=True, timeout=30,
    )
    assert result.returncode == 0, result.stderr


def test_preserved_solver_samples_current_force_coefficient_generation(tmp_path):
    from airfoilfoam.closed_progressive_retention import _preserved_solver_tree

    root = tmp_path / "job"
    solver = root / "cases" / "foil" / "transient_a2" / "postProcessing" / "forceCoeffs1" / "0"
    _write(solver / "coefficient.dat", b"classic generation")
    _write(solver / "coefficient_0.dat", b"older numbered generation")
    current = _write(solver / "coefficient_12.dat", b"current numbered generation")
    _write(root / "cases/foil/transient_a2/pressure-initialization.json", b'{"state":"initialized"}')

    preserved = _preserved_solver_tree(root, Path("cases/foil/transient_a2"))

    assert preserved["sample"] == {
        "path": current.relative_to(root).as_posix(),
        "sha256": hashlib.sha256(current.read_bytes()).hexdigest(),
        "byteSize": current.stat().st_size,
    }
    assert "startupWitness" not in preserved and "startupCase" not in preserved
    assert (solver / "coefficient.dat").is_file()
    assert (solver / "coefficient_0.dat").is_file()

    mixed = _write(solver / "forceCoeffs.dat", b"mixed dialect")
    with pytest.raises(JobRetentionRefused, match="ambiguous force coefficient dialects"):
        _preserved_solver_tree(root, Path("cases/foil/transient_a2"))
    mixed.unlink()

    segment_alias = _write(solver.parent / "0.0" / "coefficient.dat", b"aliased segment")
    with pytest.raises(JobRetentionRefused, match="ambiguous force coefficient segments"):
        _preserved_solver_tree(root, Path("cases/foil/transient_a2"))
    segment_alias.unlink()

    _write(solver / "coefficient_012.dat", b"ambiguous generation")
    with pytest.raises(JobRetentionRefused, match="ambiguous force coefficient generations"):
        _preserved_solver_tree(root, Path("cases/foil/transient_a2"))

    (solver / "coefficient_012.dat").unlink()
    current.write_bytes(b"")
    with pytest.raises(JobRetentionRefused, match="current force coefficient generation is empty"):
        _preserved_solver_tree(root, Path("cases/foil/transient_a2"))


def _assert_startup_only_sibling_retention(root, proofs, readbacks, duplicates, protected, retained, lockpath,
                                         monkeypatch, mode):
    """Reuse the complete native custody fixture; exercise no host, server, or solver mutation."""
    from copy import deepcopy
    from airfoilfoam import closed_progressive_retention as native
    from airfoilfoam.evidence_store import create_tar_zst

    case = root / "cases/foil"
    directory = "cases/foil/transient_a2"
    solver = root / directory
    size = 872 if mode == "urans-preserve-startup" else 882 if mode == "urans-preserve-startup-markers" else 919
    prefix, suffix = b'{"state":"initialized","fixturePadding":"', b'"}\n'
    raw_witness = prefix + b"x" * (size - len(prefix) - len(suffix)) + suffix
    witness = _write(solver / "pressure-initialization.json", raw_witness)
    _write(solver / "0/U", b"original startup velocity field")
    _write(solver / "0/p", b"original startup pressure field")
    _write(solver / "system/controlDict", b"original startup dictionary")
    mesh = _write(root / "meshes/recipe/constant/polyMesh/faces", b"original shared mesh")
    (solver / "constant").mkdir()
    (solver / "constant/polyMesh").symlink_to(mesh.parent, target_is_directory=True)
    if mode != "urans-preserve-startup":
        _write_json(solver / "transient_start.json", {"state": "interrupted-startup"})
        _write_json(solver / "march_budget.json", {"state": "armed"})
    startup_case = case / "a2"
    if "case" in mode:
        evidence = startup_case / "evidence"
        raw = {"openfoam/pressure-initialization.json": raw_witness,
               "time_directories/0/U": b"unreported original field"}
        for name, payload in raw.items():
            _write(evidence / name, payload)
        _write_json(evidence / "evidence_manifest.json", {
            "casePath": str(case), "postPath": str(solver), "methodKey": "openfoam.urans",
            "files": [{"path": name, "byteSize": len(payload), "sha256": hashlib.sha256(payload).hexdigest()}
                      for name, payload in raw.items()],
        })
        create_tar_zst(evidence, evidence / "engine_evidence.tar.zst", level=10)

    # These are failed reported attempts on a cancelled job, never accepted points.
    result = json.loads((root / "result.json").read_bytes())
    attempts = result["polars"][0].pop("points")
    result.update(state="cancelled")
    result["polars"][0]["attempts"] = [dict(p, converged=False, failure_reason="interrupted URANS") for p in attempts]
    _write_json(root / "result.json", result)
    _write_json(root / "status.json", {"job_id": root.name, "state": "cancelled"})
    identity = [lockpath.stat().st_dev, lockpath.stat().st_ino]

    def call(plan=None, objects=readbacks, proof_list=proofs, **updates):
        options = {"preserve_solver": directory, "startup_only": True, "lock_identity": identity}
        options.update(updates)
        return native.reclaim_closed_progressive_files(root, proof_list, plan, objects if plan else [], **options)

    def refused(*args, match=None, **kwargs):
        before = _retention_snapshot(root)
        with pytest.raises(JobRetentionRefused, match=match):
            call(*args, **kwargs)
        assert _retention_snapshot(root) == before

    before = _retention_snapshot(root)
    plan = call()
    assert _retention_snapshot(root) == before
    assert plan["startupOnly"] is True and plan["state"] == "planned" and not plan["replayed"]
    preserved = plan["preservedSolver"]
    assert "sample" not in preserved and "linkedContinuation" not in preserved
    assert preserved["startupWitness"] == {"path": directory + "/pressure-initialization.json",
                                          "sha256": hashlib.sha256(raw_witness).hexdigest(), "byteSize": size}
    assert preserved["allocatedBytes"] == sum(p.stat().st_blocks * 512 for p in solver.rglob("*") if p.is_file())
    assert preserved["sharedMeshInventories"][0]["name"] == mesh.parent.relative_to(root).as_posix()
    if startup_case.exists():
        original_case = preserved["startupCase"]
        assert set(original_case) == {"directory", "treeSha256", "entries", "files", "byteSize", "allocatedBytes"}
        assert original_case["directory"] == "cases/foil/a2"
        assert original_case["entries"] == len(list(startup_case.rglob("*")))
        files = [p for p in startup_case.rglob("*") if p.is_file()]
        assert original_case["files"] == len(files)
        assert original_case["byteSize"] == sum(p.stat().st_size for p in files)
        assert original_case["allocatedBytes"] == sum(p.stat().st_blocks * 512 for p in files)
    else:
        assert "startupCase" not in preserved
    assert set(plan["workingPaths"]) == {p.relative_to(root).as_posix() for p in duplicates}
    assert plan["plannedAllocatedBytes"] == sum(p.stat().st_blocks * 512 for p in duplicates)
    assert not any(name.startswith((directory + "/", "cases/foil/a2/")) for name in plan["workingPaths"])
    rows = [[name, hashlib.sha256((root / name).read_bytes()).hexdigest(), (root / name).stat().st_size]
            for name in plan["workingPaths"]]
    fingerprint = [proofs, rows, plan["mediaFiles"], {"preservedSolver": preserved}, {"startupOnly": True}]
    assert plan["plan"] == hashlib.sha256(json.dumps(fingerprint, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    refused(startup_only=False)
    with pytest.raises(JobRetentionRefused):
        native.reclaim_closed_progressive_files(root, proofs, preserve_solver=directory, lock_identity=identity)
    assert _retention_snapshot(root) == before
    absent = root.with_name("absent-startup-job")
    with pytest.raises(JobRetentionRefused, match="startup-only preserved job is absent"):
        native.reclaim_closed_progressive_files(absent, proofs, preserve_solver=directory, startup_only=True)
    assert not absent.exists()
    refused(startup_only=1, match="explicit ordinary sibling scope")
    refused(preserve_solver=None, match="explicit ordinary sibling scope")
    refused(linked_continuation="another/job", match="explicit ordinary sibling scope")
    refused(include_working_paths=True, match="explicit ordinary sibling scope")
    refused(preserve_solver="cases/foil/transient_a3", match="next sibling")
    # Only the second angle has an empty image inventory. Without its
    # URANS proof the result must fail the stricter ordinary image check.
    refused(proof_list=proofs[:1], match="point has no instantaneous image inventory")
    refused(proof_list=proofs[1:], match="inventory differ")
    refused(proof_list=[{k: v for k, v in p.items() if k != "keepMedia"} for p in proofs], match="ordinary named URANS")
    refused(proof_list=[dict(p, regime="rans") for p in proofs], match="ordinary named URANS")
    refused(proof_list=[dict(p, historicalRaw={"original": True}) for p in proofs], match="ordinary named URANS")
    refused(proof_list=[proofs[0], dict(proofs[1], catalogSha256="0" * 64)], match="artifact inventories differ")
    refused(plan["plan"], objects=readbacks[:1], match="exhaustive fresh readback")
    for field, value in (("generation", "7"), ("storedSha256", "0" * 64), ("storedByteSize", 5),
                         ("verifiedAt", "2000-01-01T00:00:00+00:00")):
        refused(plan["plan"], objects=[dict(readbacks[0], **{field: value}), readbacks[1]], match="readback differs")
    refused(lock_identity=[0, 0], match="execution lock differs")
    with lockpath.open("rb") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        refused(plan["plan"], match="job is executing")
    for name in ("result.json", "status.json"):
        path = root / name
        original = path.read_bytes()
        state = json.loads(original)
        _write_json(path, dict(state, state="running"))
        refused(plan["plan"], match="job may still be executing")
        path.write_bytes(original)
    witness.rename(witness.with_name("other-startup.json"))
    refused(match="pressure-initialization.json witness")
    witness.with_name("other-startup.json").rename(witness)
    witness.rename(witness.with_name("original-pressure.json"))
    witness.symlink_to(witness.with_name("original-pressure.json"))
    refused(match="symlink")
    witness.unlink()
    witness.with_name("original-pressure.json").rename(witness)
    for payload in (b"", b"x" * 65537):
        witness.write_bytes(payload)
        refused(match="startup witness is empty or oversized")
    witness.write_bytes(b'"' + b"x" * 65534 + b'"')
    assert call()["preservedSolver"]["startupWitness"]["byteSize"] == 65536
    witness.write_bytes(raw_witness)
    coefficient = _write(solver / "postProcessing/forceCoeffs/0/coefficient.dat", b"retained original coefficient bytes")
    refused(match="coefficient history")
    coefficient.write_bytes(b"")
    refused(match="current force coefficient generation is empty")
    numbered = _write(coefficient.with_name("coefficient_1.dat"), b"original numbered generation")
    ambiguous = _write(coefficient.with_name("coefficient_01.dat"), b"ambiguous numbered generation")
    refused(match="ambiguous force coefficient generations")
    ambiguous.unlink()
    numbered.unlink()
    coefficient.unlink()
    coefficient.parent.rmdir()
    coefficient.parent.parent.rmdir()
    coefficient.parent.parent.parent.rmdir()
    alias = solver / "external-alias"
    os.link(witness, alias)
    refused(match="shared or redirected preserved source")
    alias.unlink()
    alias.symlink_to(duplicates[0])
    refused(match="symlink")
    alias.unlink()
    if startup_case.exists():
        original_case = startup_case.with_name("retained-original")
        startup_case.rename(original_case)
        startup_case.symlink_to(original_case, target_is_directory=True)
        refused(match="symlink")
        startup_case.unlink()
        original_case.rename(startup_case)
        alias = startup_case / "shared"
        os.link(startup_case / "evidence/openfoam/pressure-initialization.json", alias)
        refused(match="shared or redirected startup case source")
        alias.unlink()
        alias.symlink_to(duplicates[0])
        refused(match="linked or special")
        alias.unlink()
        fifo = startup_case / "fifo"
    else:
        fifo = solver / "fifo"
    os.mkfifo(fifo)
    try:
        with pytest.raises(JobRetentionRefused, match="special file"):
            call()
    finally:
        fifo.unlink()
    if startup_case.exists():
        walk = native.os.walk
        with monkeypatch.context() as bounded:
            def oversized_walk(tree, *args, **kwargs):
                for parent, dirs, names in walk(tree, *args, **kwargs):
                    if Path(parent) == startup_case:
                        names = [*names, *(["outside-the-bound"] * 100_001)]
                    yield parent, dirs, names
            bounded.setattr(native.os, "walk", oversized_walk)
            refused(match="job exceeds bounded filesystem inventory")
    # A local archive belonging to a reported sibling is still forbidden.
    foreign_archive = _write(case / "a0/evidence/engine_evidence.tar.zst", b"reported local archive must stay")
    refused(match="local package")
    foreign_archive.unlink()
    for other in ("a3", "a02"):
        unowned = _write_json(case / other / "evidence/evidence_manifest.json", {})
        refused(match="unowned evidence directory")
        unowned.unlink()
        unowned.parent.rmdir()
        unowned.parent.parent.rmdir()
    plan = call()
    witness.write_bytes(raw_witness.replace(b"initialized", b"interrupted", 1))
    refused(plan["plan"], match="job changed after preflight")
    witness.write_bytes(raw_witness)
    if startup_case.exists():
        local = startup_case / "evidence/engine_evidence.tar.zst"
        original = local.read_bytes()
        plan = call()
        local.write_bytes(original + b"changed")
        refused(plan["plan"], match="job changed after preflight")
        local.write_bytes(original)

    plan = call()
    same_file = native._same_file
    unchanged = _retention_snapshot(root)
    force = next(p for p in duplicates if p.name == "coefficient.dat")
    with monkeypatch.context() as before_removal:
        def change_before_unlink(path, original, expected_links=1):
            same = same_file(path, original, expected_links)
            if path == force:
                witness.write_bytes(raw_witness + b"external change before removal")
            return same
        before_removal.setattr(native, "_same_file", change_before_unlink)
        with pytest.raises(JobRetentionRefused, match="unreported solver changed before signed sibling removal"):
            call(plan["plan"])
    assert all(p.is_file() for p in duplicates)
    assert not (root / "closed_progressive_sibling_files.intent.json").exists()
    witness.write_bytes(raw_witness)
    assert _retention_snapshot(root) == unchanged

    plan = call()
    preserved = deepcopy(plan["preservedSolver"])
    originals = _retention_snapshot(root)
    unlink = Path.unlink
    if mode.endswith("during-reclaim"):
        target = startup_case / "evidence/engine_evidence.tar.zst" if startup_case.exists() else witness
        original_target = target.read_bytes()
        with monkeypatch.context() as changed_during:
            def change_after_unlink(path, *args, **kwargs):
                result = unlink(path, *args, **kwargs)
                if path == force:
                    target.write_bytes(original_target + b"external change during removal")
                return result
            changed_during.setattr(Path, "unlink", change_after_unlink)
            with pytest.raises(JobRetentionRefused, match="retained media or working-file set changed during reclaim"):
                call(plan["plan"])
        assert (root / "closed_progressive_sibling_files.intent.json").is_file()
        assert not (root / "closed_progressive_sibling_files.complete.json").exists()
        assert target.read_bytes() == original_target + b"external change during removal"
        assert all(p.read_bytes() == payload for p, payload in {**protected, **retained}.items())
        return
    with monkeypatch.context() as interrupted:
        def lose_process(path, *args, **kwargs):
            if path == force:
                raise OSError("interrupted after recording startup-only sibling intent")
            return unlink(path, *args, **kwargs)
        interrupted.setattr(Path, "unlink", lose_process)
        with pytest.raises(JobRetentionRefused, match="interrupted after recording"):
            call(plan["plan"])
    intent = root / "closed_progressive_sibling_files.intent.json"
    complete = root / "closed_progressive_sibling_files.complete.json"
    assert intent.is_file() and not complete.exists()
    saved = intent.read_bytes()
    stored = json.loads(saved)
    assert stored["startupOnly"] is True and stored["preservedSolver"] == preserved
    for change in (None, False):
        changed = dict(stored)
        if change is None:
            changed.pop("startupOnly")
        else:
            changed["startupOnly"] = change
        _write_json(intent, changed)
        refused(plan["plan"], match="reclaim intent changed")
    intent.write_bytes(saved)
    done = call(plan["plan"])
    assert done["state"] == "reclaimed" and done["startupOnly"] is True
    assert done["preservedSolver"] == preserved
    assert done["allocation"]["fileAllocatedBytes"] == plan["plannedAllocatedBytes"] > 0
    assert json.loads(complete.read_bytes())["preservedSolver"] == preserved
    assert json.loads(complete.read_bytes())["startupOnly"] is True
    assert call()["replayed"] and call(plan["plan"])["replayed"]
    remaining = _retention_snapshot(root)
    removed = {p.relative_to(root).as_posix() for p in duplicates}
    assert not any(p.exists() for p in duplicates)
    assert set(remaining) == (set(originals) - removed) | {intent.name, complete.name}
    assert {name: remaining[name] for name in originals if name not in removed} == {
        name: value for name, value in originals.items() if name not in removed}
    assert all(p.read_bytes() == payload for p, payload in {**protected, **retained}.items())
    assert witness.read_bytes() == raw_witness
    assert json.loads((root / "result.json").read_bytes()) == result
    saved = complete.read_bytes()
    changed = json.loads(saved)
    changed.pop("startupOnly")
    _write_json(complete, changed)
    refused(plan["plan"], match="completed receipt changed")
    complete.write_bytes(saved)
    witness.write_bytes(raw_witness + b"changed after completion")
    refused(plan["plan"], match="reclaim intent changed")


@pytest.mark.parametrize("mode", ["no-media", "rans-images", "rans-original-images", "urans-images", "urans-all-media", "urans-all-media-typed", "urans-empty", "urans-preserve-next", "urans-preserve-linked", "urans-preserve-standalone", "urans-foreign-method", "urans-foreign-solver", "urans-preserve-startup", "urans-preserve-startup-markers", "urans-preserve-startup-case", "urans-preserve-startup-during-reclaim", "urans-preserve-startup-case-during-reclaim"])
def test_closed_progressive_exact_duplicates_require_whole_job_proof(tmp_path, monkeypatch, mode, closed_standalone_package):
    keep_media = mode != "no-media"
    urans = mode.startswith("urans-")
    standalone = mode == "urans-preserve-standalone"
    mixed_media = mode.startswith("urans-all-media")
    extended_media = mixed_media or mode == "rans-original-images"
    from datetime import datetime, timezone
    import runpy
    peer = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-engine.py"))
    native = (Path(__file__).resolve().parents[1] / "src/airfoilfoam/closed_progressive_retention.py").read_text()

    job = "ddfebc12-aeb9-4d2c-8ef7-794cb27ca0bc"
    settings = get_settings().model_copy(update={"data_dir": tmp_path, "control_plane_token": "fixture-control"})
    root = tmp_path / "jobs" / job
    case = root / "cases" / "foil"
    post = case / "transient_a0"
    archived = b"actual saved field"
    sha = lambda b: hashlib.sha256(b).hexdigest()
    copies = [_write(post / t / "U", archived) for t in ("1", "2")]
    _write(post / "2" / "p", b"last pressure")
    mismatch = _write(post / "1" / "p", b"changed same size")
    force = _write(post / "postProcessing" / "forceCoeffs" / "0" / "coefficient.dat", archived)
    other = _write(post / "postProcessing" / "unknown.dat", b"unique archive-independent record")
    members = [{"path": f"time_directories/{t}/U", "byteSize": len(archived), "sha256": sha(archived)} for t in ("1", "2")]
    members.append({"path": "time_directories/1/p", "byteSize": len(mismatch.read_bytes()), "sha256": sha(b"other")})
    members.append({"path": "openfoam/postProcessing/forceCoeffs/0/coefficient.dat", "byteSize": len(archived), "sha256": sha(archived)})
    members.append({"path": "openfoam/mesh_evidence/log.blockMesh", "byteSize": 3, "sha256": sha(b"log")})
    archive_members = {
        **{f"time_directories/{t}/U": archived for t in ("1", "2")},
        "time_directories/1/p": b"other",
        "openfoam/postProcessing/forceCoeffs/0/coefficient.dat": archived,
        "openfoam/mesh_evidence/log.blockMesh": b"log",
    }
    if extended_media:
        members[2]["byteSize"] = len(archive_members["time_directories/1/p"])
    duplicates = [copies[0], force]
    protected = {}
    if urans:
        for rel, item, deletable in (
            ("log.pimpleFoam", "openfoam/logs/transient_a0/log.pimpleFoam", True),
            ("1/uniform/time", "time_directories/1/uniform/time", False),
            ("1/core.123", "time_directories/1/core.123", False),
            ("1/excluded", "time_directories/1/excluded", False),
            ("processor0/1/U", None, False),
            ("VTK/transient_a0_302766/internal.vtu", None, False),
        ):
            source = _write(post / rel, rel.encode())
            if item:
                if extended_media and item == "time_directories/1/excluded":
                    item = "frames/excluded"
                members.append({"path": item, "byteSize": len(rel), "sha256": sha(rel.encode())})
                archive_members[item] = rel.encode()
            if deletable:
                duplicates.append(source)
            else:
                protected[source] = source.read_bytes()
        link = post / "processor0/1/uniform"
        link.symlink_to("../../1/uniform", target_is_directory=True)
        base_time = _write(case / "3180/uniform/time", b"original case time")
        protected[base_time] = base_time.read_bytes()
        base_link = case / "processor2/3180/uniform"
        base_link.parent.mkdir(parents=True)
        base_link.symlink_to("../../3180/uniform", target_is_directory=True)
    cache_bytes = b"local-only cache data"
    members.append({"path":"openfoam/postProcessing/historical_cache/member.bin","byteSize":len(cache_bytes),
                    "sha256":sha(cache_bytes)})
    archive_members["openfoam/postProcessing/historical_cache/member.bin"] = cache_bytes
    proofs, points = [], []
    retained, archives = {}, {}
    for index in (0, 1):
        base = f"a{index}/evidence"
        directory = f"cases/foil/{base}"
        folder = root / directory
        original = case / f"a{index}/images/pressure.png"
        scaled = folder / "scaled_media/default_v1_zoom2/v8/pressure.png"
        has_images = keep_media and mode != "urans-empty" and (not urans or index == 0)
        pictures = [(original, b"engine image"), (scaled, b"scaled image")]
        if urans or mode == "rans-original-images":
            pictures.append((folder / "scaled_media/default_v1_zoom2/v7/pressure.png", b"previous scale"))
        media = {"instantaneous": {"pressure": f"a{index}/images/pressure.png"} if has_images else {}}
        media_rows = []
        if mixed_media and has_images:
            from airfoilfoam.models import ALL_IMAGE_FIELDS
            pictures = []
            media = {key: {} for key in ("instantaneous", "mean", "video")}
            for field_index, field in enumerate(ALL_IMAGE_FIELDS):
                for key, kind, role, suffix, mime in (
                    ("instantaneous", "image", "instantaneous", ".png", "image/png"),
                    ("mean", "image", "mean", "_mean.png", "image/png"),
                    ("video", "video", "instantaneous", ".mp4", "video/mp4"),
                ):
                    name = field.value + suffix
                    media[key][field.value] = f"a{index}/images/{name}"
                    paths = [case / media[key][field.value], *(
                        folder / f"scaled_media/default_v1_zoom2/{version}/{name}" for version in ("v8", "v7")
                    )]
                    for version, path in enumerate(paths):
                        header = b"\x00\x00\x00\x18ftypmp42" if kind == "video" else b"\x89PNG\r\n\x1a\n"
                        pictures.append((path, header + f"saved {field.value} {role} {version}".encode()))
                    # The registered selection can be original or scaled; both
                    # versions and all original stills/movies must remain local.
                    registered = paths[field_index % 2]
                    media_rows.append({
                        "path": registered.relative_to(root).as_posix(), "field": field.value,
                        **({"kind": kind, "role": role, "mimeType": mime}
                           if key != "instantaneous" or mode.endswith("-typed") else {}),
                        "id": f"00000000-0000-4000-8000-{len(media_rows) + 1:012d}",
                        "legend": {"mode": "track", "vmin": -1.25, "vmax": 2.75,
                                   "policy": "default_v1_zoom2", "version": 8, "status": "ready"},
                    })
        for picture, data in pictures if has_images else ():
            _write(picture, data + str(index).encode())
            retained[picture] = picture.read_bytes()
        solver = case / f"transient_a{index}" if urans else post
        if mode == "urans-foreign-solver" and index == 0:
            solver = case / "transient_a1"
        solver.mkdir(exist_ok=True)
        mf = _write_json(folder / "evidence_manifest.json", {"casePath": str(case), "postPath": str(solver),
                          "methodKey": "openfoam.urans" if urans and mode != "urans-foreign-method" else "openfoam.rans",
                          "unsteady": urans and index == 1,
                          "bundleExcludes": ["frames"] if extended_media else ["frames", "time_directories/1/excluded"],
                          "files": members if not index else [], "media": media})
        mf_sha = sha(mf.read_bytes())
        upload = f"upload-{index}"
        bundle = b"gzip"
        if extended_media:
            from airfoilfoam.evidence_store import create_tar_zst, verify_local_archive_manifest_members
            source = tmp_path / "archive-source" / str(index)
            _write(source / "evidence_manifest.json", mf.read_bytes())
            bundled = {name: data for name, data in archive_members.items()
                       if not name.startswith("frames/")} if not index else {}
            for name, data in bundled.items():
                _write(source / name, data)
            archive = tmp_path / f"authenticated-{index}.tar.zst"
            record = create_tar_zst(source, archive, level=10)
            verified, count = verify_local_archive_manifest_members(archive, expected_manifest=mf.read_bytes())
            assert verified == record and count == len(bundled)
            restored = tmp_path / "archive-restored" / str(index)
            assert extract_verified_evidence_archive(
                archive, restored, compression="zstd", expected_manifest=mf.read_bytes(),
            ) == len(bundled)
            assert (restored / "evidence_manifest.json").read_bytes() == mf.read_bytes()
            assert {p.relative_to(restored).as_posix(): p.read_bytes() for p in restored.rglob("*") if p.is_file()} == {
                "evidence_manifest.json": mf.read_bytes(), **bundled,
            }
            bundle = archive.read_bytes()
        archives[upload] = bundle
        proof = {"directory": directory, "manifestSha256": mf_sha, "manifestByteSize": mf.stat().st_size,
                 "brokeredUploadId": upload, "generation": "18446744073709551614", "receiptHmac": "f" * 64}
        auth = {"jobId": job, "caseSlug": "foil", "evidenceBase": base, "receiptHmac": proof["receiptHmac"],
                "receipt": {"brokeredUploadId": upload, "remote": {"generation": proof["generation"], "manifestSha256": mf_sha, "storedSha256": sha(bundle), "storedByteSize": len(bundle)}}}
        _write_json(folder / "brokered_hub_binding.database.json", {"authorization": auth, "schemaVersion": 1, "state": "hub_progressive_custody"})
        intent = {"authorization": auth, "schemaVersion": 1, "kind": "brokered-local-evidence-reclaim-intent",
                  "paths": [], "plannedPathCount": 0, "plannedBytes": 0}
        _write_json(folder / "brokered_local_reclaim.intent.json", intent)
        _write_json(folder / "brokered_local_reclaim.json", {"authorization": auth, "state": "complete", "schemaVersion": 1, "bytesDeleted": 0, "deletedPaths": [],
                    "intentSha256": sha(json.dumps(intent, sort_keys=True, separators=(",", ":")).encode())})
        artifacts = [{"path": f"{base}/evidence_manifest.json", "kind": "manifest", "sha256": mf_sha, "byte_size": mf.stat().st_size},
                     {"path": f"{base}/engine_evidence.tar.zst", "kind": "engine_bundle", "sha256": sha(bundle), "byte_size": len(bundle)}]
        if not index:
            artifacts.append({"path": f"{base}/{members[0]['path']}", "kind": "time_directory", "sha256": sha(archived), "byte_size": len(archived)})
            artifacts.append({"path": f"{base}/openfoam/mesh_evidence/log.blockMesh", "kind": "mesh_evidence", "sha256": sha(b"log"), "byte_size": 3})
        catalog = sorted(f"{'mesh' if a['kind'] == 'mesh_evidence' else a['kind']}\tjobs/{job}/cases/foil/{a['path']}\t{a['byte_size']}\t{a['sha256']}" for a in artifacts)
        proof["catalogSha256"] = sha("\n".join(catalog).encode())
        points.append({"case_slug": "foil", "evidence_artifacts": artifacts})
        if keep_media:
            if urans:
                proof["regime"] = "urans"
            registered = original if urans or mode == "rans-original-images" else scaled
            proof["keepMedia"] = media_rows if mixed_media else [{"path": registered.relative_to(root).as_posix(), "sha256": sha(retained[registered]),
                                   "byteSize": len(retained[registered]), "field": "pressure"}] if has_images else []
            for row in media_rows:
                data = retained[root / row["path"]]
                row.update(sha256=sha(data), byteSize=len(data), evidenceSha256=mf_sha,
                           engineUrl=f"/jobs/{job}/files/{row['path']}")
            points[-1]["images"] = {"pressure": "/jobs/" + job + "/files/" + original.relative_to(root).as_posix()} if has_images else {}
            if mixed_media:
                points[-1].update({result_key: {field: f"/jobs/{job}/files/cases/foil/{name}"
                                               for field, name in media.get(manifest_key, {}).items()}
                                  for manifest_key, result_key in (("instantaneous", "images"), ("mean", "mean_images"), ("video", "video"))})
        proofs.append(proof)
    _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
    status = _write_json(root / "status.json", {"job_id": job, "state": "completed"})
    lockpath = _write(root / ".execute.lock", b"")
    scope = {"keepMedia": keep_media, "nonce": "test-session", "id": job, "helper": sha(native.encode()), "jobsInode": peer["inode"](root.parent),
             "jobInode": peer["inode"](root), "lockInode": peer["inode"](lockpath)}
    readbacks = [dict(brokeredUploadId=p["brokeredUploadId"], generation=p["generation"], storedSha256=sha(archives[p["brokeredUploadId"]]),
                      storedByteSize=len(archives[p["brokeredUploadId"]]), verifiedAt=datetime.now(timezone.utc).isoformat()) for p in proofs]
    preserve_directory = "cases/foil/transient_a2" if mode in {"urans-preserve-next", "urans-preserve-linked", "urans-preserve-standalone"} else None
    child_id = "adf10a20-1b23-463c-8027-000000000041"
    linked_owner = child_id + "/foil_a12" if mode == "urans-preserve-linked" else None
    control_token = "isolated-sweeper-native-control-0123456789" if standalone else "fixture-control"
    if standalone:
        # Container/mount discovery is a host boundary; native HMAC, custody,
        # locking, deletion, durable receipts and replay remain real here.
        import airfoilfoam.config as config
        settings = settings.model_copy(update={"control_plane_token": "api-only-private-fixture-control-0123456789"})
        operator, package, _, _ = closed_standalone_package
        identity = {key: scope[key] for key in ("jobsInode", "jobInode", "lockInode")}
        runtime = package["standaloneRuntime"]
        witness_hashes = runtime["witnessHashes"]
        sweeper_probe = {**identity, "dataDir": "/data/airfoilfoam", "pythonPackages": "d" * 64,
                         "moduleHashes": runtime["moduleHashes"], "python": runtime["python"]}
        witnesses = {name: {**identity, "dataDir": "/data/airfoilfoam", "pythonPackages": "c" * 64,
                            "witnessRevision": _CLOSED_JOB_WITNESS_REVISION, "engineHashes": witness_hashes,
                            "absentModules": ["force_coefficient_files"]} for name in ("worker", "gateway")}
        binding = {"sources": runtime, "sourceRevision": package["revision"], "deployedRevision": "b" * 40,
                   "containers": {name: {"id": name} for name in ("worker", "api", "sweeper", "node-api")},
                   "deployLockInode": [1, 2], "probes": {**witnesses, "sweeper": sweeper_probe}}
        scope.update(standaloneSibling=True, standaloneRuntime=binding, sourceHelper=operator["validate_sources"](package),
                     standaloneRuntimeSha256=peer["fingerprint"](binding))
        scope["helper"] = peer["fingerprint"]({"sourceHelper": scope["sourceHelper"], "standaloneSibling": True,
                                                "standaloneRuntimeSha256": scope["standaloneRuntimeSha256"]})

        def installed_sweeper(selected, selected_job):
            assert selected == runtime and selected_job == job
            return sweeper_probe

        monkeypatch.setitem(peer["standalone_binding"].__globals__, "standalone_probe", installed_sweeper)
        monkeypatch.setattr(config, "get_settings", lambda: settings)
        monkeypatch.setenv("ENGINE_CONTROL_PLANE_TOKEN", " \t" + control_token + "\n")

    def request(proof_list=proofs, plan=None, objects=readbacks, mode=None, token=control_token, peer_scope=None,
                preserve=preserve_directory, continuation=linked_owner, source=native, packet_override=None):
        mode = mode or ("reclaim" if plan else "proof")
        linked = continuation if preserve is not None else None
        ctx = {**scope, "mode": mode, "plan": plan, "preserveSolver": preserve, "linkedContinuation": linked, **(peer_scope or {})}
        body = json.dumps({"keepMedia":keep_media,"preserveSolver":preserve,"linkedContinuation":linked,"id": job, "step": 2 if plan else 1, "helper": scope["helper"], "mode": mode,
                           "expectedPlan": plan, "manifests": proof_list, "readbacks": objects if plan else []})
        packet = {"body": body, "mac": peer["signature"](token, "request", ctx["nonce"], body)}
        packet.update(packet_override or {})
        if standalone:
            import sys
            from contextlib import redirect_stdout
            from types import SimpleNamespace

            boot = {"scope": ctx, "packet": packet, "native": source, "nativeSha": sha(source.encode()),
                    "standaloneRuntime": runtime}
            output = io.StringIO()
            alarms = []

            def alarm(seconds):
                assert seconds == 0 or 0 < seconds <= 14 * 60
                alarms.append(seconds)
                return 0

            with monkeypatch.context() as invocation, redirect_stdout(output):
                invocation.setattr(sys, "stdin", SimpleNamespace(buffer=io.BytesIO(json.dumps(boot).encode())))
                invocation.setattr(peer["signal"], "signal", lambda *_: None)
                invocation.setattr(peer["signal"], "alarm", alarm)
                peer["main"]()
            assert len(alarms) == 2 and alarms[0] > 0 and alarms[1] == 0
            rendered = output.getvalue()
            assert control_token not in rendered and token not in rendered
            assert settings.control_plane_token not in rendered
            answer = json.loads(rendered)
            if "refused" in answer:
                raise JobRetentionRefused(answer["refused"])
        else:
            answer = peer["run_engine"](ctx, packet, source, settings)
        assert answer["mac"] == peer["signature"](token, "response", ctx["nonce"], answer["body"])
        return json.loads(answer["body"])["result"]

    def refused(*args, **kwargs):
        with pytest.raises(JobRetentionRefused) as caught:
            request(*args, **kwargs)
        return str(caught.value)

    if mode.startswith("urans-preserve-startup"):
        _assert_startup_only_sibling_retention(root, proofs, readbacks, duplicates, protected, retained, lockpath,
                                             monkeypatch, mode)
        return

    if preserve_directory:
        next_solver = root / preserve_directory
        coefficient = _write(next_solver / "postProcessing/forceCoeffs/0/coefficient.dat", b"0.1 0.2 0.015 0.001\n")
        original_bytes = coefficient.read_bytes()
        unique = _write(next_solver / "1/U", b"unreported flow field")
        mesh = root / "meshes/recipe/constant/polyMesh"
        faces = _write(mesh / "faces", b"original shared mesh")
        (next_solver / "constant").mkdir()
        (next_solver / "constant/polyMesh").symlink_to(mesh, target_is_directory=True)
        if linked_owner:
            child = root.parent / child_id
            child_case = child / "cases/foil_a12"
            (child_case / "transient_a2/1").mkdir(parents=True)
            clone = child_case / "transient_a2/1/U"
            os.link(unique, clone)
            mesh_clones = []
            for location in ("constant", "transient_a2/constant"):
                copy = child_case / location / "polyMesh/faces"
                copy.parent.mkdir(parents=True)
                os.link(faces,copy)
                mesh_clones.append(copy)
            _write_json(child / "status.json", {"job_id":child_id,"state":"failed"})
            _write_json(child / "result.json", {"job_id":child_id,"state":"failed"})
            child_lock = _write(child / ".execute.lock",b"")
            assert "shared or redirected" in refused(continuation=None) or "retained mesh changed" in refused(continuation=None)
            with pytest.raises(ValueError, match="continuation scope differs"):
                request(peer_scope={"linkedContinuation":child_id+"/another_case"})
            with child_lock.open("rb") as held:
                fcntl.flock(held,fcntl.LOCK_EX)
                assert "active writer" in refused()
            _write_json(child / "status.json", {"job_id":child_id,"state":"running"})
            assert "no exact terminal" in refused()
            _write_json(child / "status.json", {"job_id":child_id,"state":"failed"})
            foreign = child / "other"
            os.link(unique,foreign)
            assert "retained reconstructed time" in refused() or "every other hardlink" in refused()
            foreign.unlink()
            clone.rename(clone.with_name("undeclared"))
            _write(clone,unique.read_bytes())
            assert "does not account for every other hardlink" in refused()
            clone.unlink()
            clone.with_name("undeclared").rename(clone)
            os.link(faces, foreign)
            assert "does not account for every other hardlink" in refused()
            foreign.unlink()
        if standalone:
            with pytest.raises(ValueError, match="named sibling preservation scope"):
                request(preserve=None)
            for change in ({"helper": "0" * 64}, {"standaloneRuntimeSha256": "0" * 64},
                           {"standaloneSibling": False}):
                with pytest.raises(ValueError, match="binding differs|profiles cannot be mixed"):
                    request(peer_scope=change)
            for token_value in ("", "short-private-fixture-token"):
                with monkeypatch.context() as missing_token:
                    missing_token.setenv("ENGINE_CONTROL_PLANE_TOKEN", token_value)
                    with pytest.raises(ValueError, match="authentication is not configured") as refused_token:
                        request()
                    assert not token_value or token_value not in str(refused_token.value)
            with pytest.raises(ValueError, match="native source differs from the signed candidate"):
                request(source=native + "\nraise AssertionError('a source overlay must never execute')\n")
            for packet_change in ({"body": "private-substituted-request-body"}, {"mac": "0" * 64}):
                with pytest.raises(ValueError, match="authentication refused"):
                    request(packet_override=packet_change)
        else:
            assert "unarchived case state" in refused(preserve=None)
        assert "next sibling" in refused(preserve="cases/foil/transient_a3")
        with pytest.raises(ValueError, match="scope differs"):
            request(peer_scope={"preserveSolver": None})
        plan = request()
        assert "startupOnly" not in plan
        assert "startupWitness" not in plan["preservedSolver"] and "startupCase" not in plan["preservedSolver"]
        assert plan["preservedSolver"]["sample"] == {"path": coefficient.relative_to(root).as_posix(),
                                                      "sha256": sha(original_bytes), "byteSize": len(original_bytes)}
        assert {p.relative_to(root).as_posix() for p in duplicates} == set(plan["workingPaths"])
        assert plan["preservedSolver"]["files"] == 2
        if linked_owner:
            link_proof=plan["preservedSolver"]["linkedContinuation"]
            assert (link_proof["jobId"],link_proof["caseSlug"],link_proof["sharedFiles"],link_proof["otherLinks"])==(child_id,"foil_a12",2,3)
            assert not any(path.startswith("cases/foil/transient_a2/") for path in plan["workingPaths"])

        assert plan["preservedSolver"]["sharedMeshInventories"][0]["name"] == mesh.relative_to(root).as_posix()
        # A signed sibling operation still needs exhaustive custody and fresh,
        # generation-pinned readbacks before it may touch any working copy.
        before_refusals = _retention_snapshot(root)
        refused(proof_list=proofs[:1])
        refused(proof_list=[proofs[0], {**proofs[1], "catalogSha256": "0" * 64}])
        refused(plan=plan["plan"], objects=readbacks[:1])
        for field, value in (("generation", "7"), ("storedSha256", "0" * 64),
                             ("storedByteSize", 5), ("verifiedAt", "2000-01-01T00:00:00+00:00")):
            refused(plan=plan["plan"], objects=[{**readbacks[0], field: value}, readbacks[1]])
        with pytest.raises(ValueError, match="authentication refused"):
            request(token="different-control-plane")
        # Preserve the old inode so the fixture can resume the original proof.
        saved_lock = lockpath.with_name("saved-execution-lock")
        lockpath.rename(saved_lock)
        _write(lockpath, b"")
        try:
            with pytest.raises(ValueError, match="execution locks differ"):
                request(plan=plan["plan"])
        finally:
            lockpath.unlink()
            saved_lock.rename(lockpath)
        with lockpath.open("rb") as held:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            assert "worker holds" in refused()
            refused(plan=plan["plan"])
        assert _retention_snapshot(root) == before_refusals
        faces.write_bytes(b"changed shared mesh")
        refused(plan=plan["plan"])
        faces.write_bytes(b"original shared mesh")
        coefficient.write_bytes(b"changed original")
        refused(plan=plan["plan"])
        assert all(p.exists() for p in duplicates)
        coefficient.write_bytes(original_bytes)
        escape = next_solver / "foreign"
        escape.symlink_to(copies[0])
        assert "symlink" in refused()
        escape.unlink()
        unowned = _write(next_solver / "evidence/evidence_manifest.json", b"unowned manifest")
        assert "unowned evidence" in refused()
        unowned.unlink()
        unowned.parent.rmdir()
        plan = request()
        with monkeypatch.context() as interrupted:
            normal_unlink = Path.unlink
            def lose_process(path, *args, **kwargs):
                if path == force:
                    raise OSError("lost worker after recording the sibling intent")
                return normal_unlink(path, *args, **kwargs)
            interrupted.setattr(Path, "unlink", lose_process)
            refused(plan=plan["plan"])
        assert coefficient.read_bytes() == original_bytes and unique.is_file() and force.is_file()
        assert (root / "closed_progressive_sibling_files.intent.json").is_file()
        assert not (root / "closed_progressive_sibling_files.complete.json").exists()
        intent_path = root / "closed_progressive_sibling_files.intent.json"
        original_intent = intent_path.read_bytes()
        altered_intent = json.loads(original_intent)
        altered_intent["files"][0][1] = "0" * 64
        _write_json(intent_path, altered_intent)
        after_interruption = _retention_snapshot(root)
        assert "reclaim intent changed" in refused(plan=plan["plan"])
        assert _retention_snapshot(root) == after_interruption
        intent_path.write_bytes(original_intent)
        done = request(plan=plan["plan"])
        assert done["preservedSolver"] == plan["preservedSolver"] and done["allocation"]["fileAllocatedBytes"] > 0
        assert request()["replayed"] and not any(p.exists() for p in duplicates)
        assert coefficient.read_bytes() == original_bytes and unique.read_bytes() == b"unreported flow field"
        complete_path = root / "closed_progressive_sibling_files.complete.json"
        original_complete = complete_path.read_bytes()
        _write_json(complete_path, {**json.loads(original_complete), "plan": "0" * 64})
        before_replay = _retention_snapshot(root)
        assert "completed receipt changed" in refused()
        assert "completed receipt changed" in refused(plan=plan["plan"])
        assert _retention_snapshot(root) == before_replay
        complete_path.write_bytes(original_complete)
        assert request(plan=plan["plan"])["replayed"]
        assert all(path.read_bytes() == data for path, data in {**protected, **retained}.items())
        if linked_owner:
            assert clone.read_bytes()==unique.read_bytes() and clone.samefile(unique) and unique.stat().st_nlink==2
            assert all(p.samefile(faces) and p.read_bytes()==b"original shared mesh" for p in mesh_clones)
            assert faces.stat().st_nlink==3

        assert not (root / "closed_progressive_duplicate_files.complete.json").exists()
        if standalone:
            assert request(mode="verify")["replayed"]
            assert all(p.read_bytes() == data for p, data in {**protected, **retained}.items())
            assert coefficient.read_bytes() == original_bytes and unique.read_bytes() == b"unreported flow field"
            return
        assert "unarchived case state" in refused(preserve=None)
        # A later real source for this third point must still enter the ordinary full-job workflow.
        folder = case / "a2/evidence"
        member = {"path": "openfoam/postProcessing/forceCoeffs/0/coefficient.dat", "byteSize": len(original_bytes), "sha256": sha(original_bytes)}
        mf = _write_json(folder / "evidence_manifest.json", {"casePath": str(case), "postPath": str(next_solver),
                         "methodKey": "openfoam.urans", "unsteady": True, "files": [member], "media": {"instantaneous": {}}})
        new_sha, new_size = sha(mf.read_bytes()), mf.stat().st_size
        arts = [{"path": "a2/evidence/evidence_manifest.json", "kind": "manifest", "sha256": new_sha, "byte_size": new_size},
                {"path": "a2/evidence/engine_evidence.tar.zst", "kind": "engine_bundle", "sha256": sha(b"gzip"), "byte_size": 4}]
        catalog = sorted(f"{a['kind']}\tjobs/{job}/cases/foil/{a['path']}\t{a['byte_size']}\t{a['sha256']}" for a in arts)
        third = {**proofs[1], "directory": "cases/foil/a2/evidence", "manifestSha256": new_sha, "manifestByteSize": new_size,
                 "brokeredUploadId": "third-upload", "keepMedia": [], "catalogSha256": sha("\n".join(catalog).encode())}
        authorization = json.loads((case / "a1/evidence/brokered_hub_binding.database.json").read_bytes())["authorization"]
        authorization["evidenceBase"] = "a2/evidence"
        authorization["receipt"]["brokeredUploadId"] = third["brokeredUploadId"]
        authorization["receipt"]["remote"]["manifestSha256"] = new_sha
        _write_json(folder / "brokered_hub_binding.database.json", {"schemaVersion": 1, "state": "hub_progressive_custody", "authorization": authorization})
        intent = {"schemaVersion": 1, "kind": "brokered-local-evidence-reclaim-intent", "authorization": authorization,
                  "paths": [], "plannedPathCount": 0, "plannedBytes": 0}
        _write_json(folder / "brokered_local_reclaim.intent.json", intent)
        _write_json(folder / "brokered_local_reclaim.json", {"schemaVersion": 1, "state": "complete", "authorization": authorization,
                    "bytesDeleted": 0, "deletedPaths": [], "intentSha256": sha(json.dumps(intent, sort_keys=True, separators=(",", ":")).encode())})
        points.append({"case_slug": "foil", "images": {}, "evidence_artifacts": arts})
        _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
        full = request(proof_list=[*proofs, third], preserve=None)
        assert full["workingPaths"] == [coefficient.relative_to(root).as_posix()]
        refused(proof_list=[*proofs,third], plan=full["plan"], preserve=None, objects=readbacks)
        assert coefficient.is_file()
        complete = request(proof_list=[*proofs,third], plan=full["plan"], preserve=None,
                           objects=[*readbacks, {**readbacks[1], "brokeredUploadId": third["brokeredUploadId"]}])
        assert complete["state"] == "reclaimed" and not coefficient.exists() and unique.is_file()
        assert (root / "closed_progressive_sibling_files.complete.json").is_file()
        return
    # Pin the original working files before any interruption or removal. Only
    # replays of a completed ordinary cleanup include their separate digest.
    working_rows = [[p.relative_to(root).as_posix(), sha(p.read_bytes()), p.stat().st_size]
                    for p in sorted(duplicates)]
    working_sha = sha(json.dumps(working_rows, separators=(",", ":")).encode())

    def assert_completed_replays(plan, measured):
        assert "workingFilesSha256" not in plan
        expected = {**plan, "replayed": True, "workingFilesSha256": working_sha}
        replay = request()
        assert replay.pop("allocation")["fileAllocatedBytes"] == measured["fileAllocatedBytes"]
        assert replay == expected
        retry = request(plan=plan["plan"])
        assert retry.pop("allocation")["fileAllocatedBytes"] == measured["fileAllocatedBytes"]
        assert retry == {**expected, "state": "reclaimed"}

    if mode == "urans-empty":
        plan = request()
        assert plan["mediaFiles"] == [] and set(plan["workingPaths"]) == {p.relative_to(root).as_posix() for p in duplicates}
        unexpected = _write(case / "a0/images/unregistered.png", b"unique unregistered image")
        refused(plan=plan["plan"])
        assert all(p.is_file() for p in duplicates)
        unexpected.unlink()
        points[1].pop("images")
        _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
        assert "no instantaneous image inventory" in refused(plan=plan["plan"])
        points[1]["images"] = {}
        _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
        done = request(plan=plan["plan"])
        assert done["state"] == "reclaimed" and not any(p.exists() for p in duplicates)
        assert_completed_replays(plan, done["allocation"])
        assert all(p.read_bytes() == data for p, data in protected.items())
        return
    if mode in {"urans-foreign-method", "urans-foreign-solver"}:
        assert "does not own this transient solver" in refused()
        assert all(path.exists() for path in duplicates)
        return
    with pytest.raises(ValueError, match="authentication refused"):
        request(token="wrong")
    with pytest.raises(ValueError, match="execution locks differ"):
        request(peer_scope={"lockInode": [0, 0]})
    with pytest.raises(ValueError, match="authorized plan"):
        request(mode="proof", plan="0" * 64)
    if keep_media:
        with pytest.raises(ValueError, match="explicitly named"):
            request(peer_scope={"keepMedia":False})
        bad = [{**proofs[0], "keepMedia": [{**proofs[0]["keepMedia"][0], "path":
                proofs[0]["keepMedia"][0]["path"].rsplit("/", 1)[0] + "/unowned.png"}, *proofs[0]["keepMedia"][1:]]}, proofs[1]]
        assert "owner" in refused(bad)
        symlink = next(iter(retained)).parent / "other.png"
        symlink.symlink_to(next(iter(retained)))
        assert "symlink" in refused() or "unaccounted" in refused()
        symlink.unlink()
        # The previously supported, job-owned polyMesh link is never unlinked.
        mesh = root / "meshes/recipe/constant/polyMesh"
        mesh.mkdir(parents=True)
        (case / "constant").mkdir()
        (case / "constant/polyMesh").symlink_to(mesh, target_is_directory=True)
    if urans:
        link.unlink()
        link.symlink_to("../../2", target_is_directory=True)
        assert "symlink" in refused()
        link.unlink()
        link.symlink_to("../../1/uniform", target_is_directory=True)
        foreign_vtk = post / "VTK/transient_a1_302766"
        foreign_vtk.mkdir()
        assert "unarchived case state" in refused()
        foreign_vtk.rmdir()
        base_link.unlink()
        base_link.symlink_to(post / "1/uniform", target_is_directory=True)
        assert "symlink" in refused()
        base_link.unlink()
        base_link.symlink_to("../../3180/uniform", target_is_directory=True)
        intruder = _write(case / "a0/evidence/scaled_media/default_v1_zoom2/v7/unknown.png", b"foreign image")
        assert "unknown scaled-media field" in refused()
        intruder.unlink()
        points[1].pop("images")
        _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
        assert "no instantaneous image inventory" in refused()
        points[1]["images"] = {}
        _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
    local_archive = _write(case / "a0/evidence/engine_evidence.tar.zst", b"the sole native archive")
    refused()
    assert local_archive.read_bytes()==b"the sole native archive" and copies[0].exists()
    local_archive.unlink()
    cache_only = _write(post / "postProcessing/historical_cache/member.bin", cache_bytes)
    assert "cache, raw, forensic or unsupported" in refused()
    assert cache_only.read_bytes()==cache_bytes and copies[0].exists()
    cache_only.unlink()
    refused(proofs[:1])
    refused([proofs[0], {**proofs[1], "catalogSha256": "0" * 64}])
    stored_result = json.loads((root / "result.json").read_bytes())
    missing_frame = {"path": "a0/evidence/frames/frame.png", "kind": "frame_image", "sha256": sha(b"png"), "byte_size": 3}
    stored_result["polars"][0]["points"][0]["evidence_artifacts"].append(missing_frame)
    _write_json(root / "result.json", stored_result)
    refused()
    assert copies[0].exists()
    all_artifacts = stored_result["polars"][0]["points"][0]["evidence_artifacts"]
    lines = sorted(f"{'mesh' if a['kind'] == 'mesh_evidence' else a['kind']}\tjobs/{job}/cases/foil/{a['path']}\t{a['byte_size']}\t{a['sha256']}" for a in all_artifacts)
    declared_frame = refused([{**proofs[0], "catalogSha256": sha("\n".join(lines).encode())}, proofs[1]])
    assert "outside authenticated bundle" in declared_frame
    assert declared_frame.startswith("registered-frame-protection-gap:")
    assert json.loads(declared_frame.split("; ", 1)[1]) == {
        "version": 1, "artifacts": 1, "byteSize": 3,
        "kinds": {"frame_image": 1}, "reasons": {"missing-from-manifest": 1},
    }
    _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
    plan = request()
    assert plan["state"] == "planned" and plan["files"] == len(duplicates)
    assert plan["bytes"] == sum(p.stat().st_size for p in duplicates)
    assert all(p.is_file() for p in copies)
    # Compute the old fingerprint independently, including its original absent
    # kind/role/MIME keys. Adding support must not rewrite historical receipts.
    media_rows = [{"path": p.relative_to(root).as_posix(), "sha256": sha(data), "byteSize": len(data)}
                  for p, data in sorted(retained.items())]
    fingerprint = [proofs, working_rows, media_rows] if keep_media else [proofs, working_rows]
    assert plan["plan"] == sha(json.dumps(fingerprint, sort_keys=True, separators=(",", ":")).encode())
    if keep_media and not mixed_media:
        assert all(set(row) == {"path", "sha256", "byteSize", "field"} for p in proofs for row in p["keepMedia"])
    protected_bytes = {p: p.read_bytes() for p in root.rglob("*") if p.is_file() and not p.is_symlink()
                       and p not in duplicates and p != lockpath}
    signed_proofs = json.dumps(proofs, sort_keys=True)
    http_before = {}
    if extended_media:
        from airfoilfoam.api import main as api_main
        monkeypatch.setattr(api_main, "get_settings", lambda: settings)
        client = TestClient(api_main.create_app())
        before_reads = _retention_snapshot(root)
        for path, data in retained.items():
            url = f"/jobs/{job}/files/{path.relative_to(root).as_posix()}"
            response = client.get(url)
            mime = "video/mp4" if path.suffix == ".mp4" else "image/png"
            assert response.status_code == 200 and response.content == data
            assert response.headers["content-type"] == mime
            assert int(response.headers["content-length"]) == len(data)
            http_before[url] = (response.content, mime)
        assert _retention_snapshot(root) == before_reads
        for row in proofs[0]["keepMedia"]:
            url = f"/jobs/{job}/files/{row['path']}"
            assert (len(http_before[url][0]), sha(http_before[url][0])) == (row["byteSize"], row["sha256"])
    if mixed_media:
        assert len(proofs[0]["keepMedia"]) == 24 and len(retained) == 72
        assert len(points[0]["images"]) == len(points[0]["mean_images"]) == len(points[0]["video"]) == 8
        assert plan["mediaFiles"] == media_rows

        def untouched_refusal(proof_list=proofs, **kwargs):
            before = _retention_snapshot(root)
            detail = refused(proof_list, plan=plan["plan"], **kwargs)
            assert _retention_snapshot(root) == before
            assert all(p.is_file() for p in duplicates)
            return detail

        mean = next(i for i, row in enumerate(proofs[0]["keepMedia"]) if row.get("role") == "mean")
        video = next(i for i, row in enumerate(proofs[0]["keepMedia"]) if row.get("kind") == "video")
        for target, key, value, message in (
            (mean, "kind", "video", "unknown or incomplete"),
            (mean, "role", "instantaneous", "registered media roles differ"),
            (mean, "mimeType", "video/mp4", "unknown or incomplete"),
            (video, "role", "mean", "unknown or incomplete"),
            (video, "mimeType", "image/png", "unknown or incomplete"),
            (video, "kind", "unknown", "unknown or incomplete"),
            (video, "currentImage", {"id": "another-attempt"}, "not the exact current attempt"),
            (video, "byteSize", True, "invalid retained media content identity"),
            (video, "byteSize", 0, "invalid retained media content identity"),
            (video, "byteSize", proofs[0]["keepMedia"][video]["byteSize"] + 1, "retained media bytes"),
            (video, "sha256", "0" * 64, "retained media bytes"),
            (mean, "path", proofs[0]["keepMedia"][video]["path"], "different or duplicate owner"),
        ):
            bad = json.loads(json.dumps(proofs))
            bad[0]["keepMedia"][target][key] = value
            assert message in untouched_refusal(bad), (target, key)
        for key in ("kind", "role", "mimeType"):
            bad = json.loads(json.dumps(proofs))
            del bad[0]["keepMedia"][mean][key]
            assert "unknown or incomplete" in untouched_refusal(bad)
        for target in (mean, video):
            bad = json.loads(json.dumps(proofs))
            for key in ("kind", "role", "mimeType"):
                del bad[0]["keepMedia"][target][key]
            assert "registered media roles differ" in untouched_refusal(bad)
        bad = json.loads(json.dumps(proofs))
        bad[0]["keepMedia"][-1] = dict(bad[0]["keepMedia"][0])
        assert "duplicate owner" in untouched_refusal(bad)
        bad = json.loads(json.dumps(proofs))
        bad[0]["keepMedia"].pop(video)
        assert "registered image fields differ" in untouched_refusal(bad)
        bad = json.loads(json.dumps(proofs))
        bad[0]["keepMedia"][video]["id"] = "00000000-0000-4000-8000-000000000099"
        assert "job changed after preflight" in untouched_refusal(bad)
        for key in ("mode", "vmin", "vmax", "version", "policy", "status"):
            bad = json.loads(json.dumps(proofs))
            bad[0]["keepMedia"][mean]["legend"][key] = "changed"
            assert "job changed after preflight" in untouched_refusal(bad)
        for key in ("mean_images", "video"):
            saved = points[0].pop(key)
            _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
            assert "registered image fields differ" in untouched_refusal()
            points[0][key] = saved
        _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
        for path in (case / "a0/images/velocity_magnitude_mean.png",
                     case / "a0/images/velocity_magnitude.mp4",
                     case / "a0/evidence/scaled_media/default_v1_zoom2/v8/velocity_magnitude.mp4",
                     case / "a0/evidence/scaled_media/default_v1_zoom2/v7/velocity_magnitude_mean.png"):
            data = retained[path]
            for replacement in (None, b"", b"X" + data[1:]):
                if replacement is None:
                    path.unlink()
                else:
                    path.write_bytes(replacement)
                untouched_refusal()
                path.write_bytes(data)
        alias = case / "a0/images/unregistered-hardlink.mp4"
        os.link(case / "a0/images/velocity_magnitude.mp4", alias)
        assert "not a distinct regular file" in untouched_refusal()
        alias.unlink()
        for name in ("unregistered.mp4", "pressure_mean.mp4", "velocity_magnitude_mean.png"):
            extra = _write(case / "a1/images" / name, b"unregistered saved media")
            assert "unaccounted local media" in untouched_refusal()
            extra.unlink()
            extra.parent.rmdir()
        for key, value in (("storedSha256", "0" * 64), ("storedByteSize", readbacks[0]["storedByteSize"] + 1),
                           ("verifiedAt", "2000-01-01T00:00:00+00:00")):
            assert "fresh complete object readback differs" in untouched_refusal(objects=[{**readbacks[0], key: value}, readbacks[1]])
        manifest_path = case / "a0/evidence/evidence_manifest.json"
        manifest_bytes = manifest_path.read_bytes()
        manifest_path.write_bytes(manifest_bytes + b" ")
        assert "manifest size differs" in untouched_refusal()
        manifest_path.write_bytes(manifest_bytes)
        if mode == "urans-all-media":
            # Sparse allocation reaches the existing byte cap without reading
            # or allocating a 128 MiB media fixture.
            large = root / proofs[0]["keepMedia"][video]["path"]
            with large.open("wb") as stream:
                stream.truncate(128 * 1024**2 + 1)
            assert "bounded byte budget" in refused(plan=plan["plan"])
            assert all(p.is_file() for p in duplicates)
            large.write_bytes(retained[large])
            extra_versions = []
            for version in range(9, 28):
                for row in proofs[0]["keepMedia"]:
                    extra_versions.append(_write(case / f"a0/evidence/scaled_media/default_v1_zoom2/v{version}" / Path(row["path"]).name))
            assert "media inventory exceeds the bounded job proof" in untouched_refusal()
            for extra in extra_versions:
                extra.unlink()
            for directory in {p.parent for p in extra_versions}:
                directory.rmdir()
            # Registered rows are bounded independently of physical variants.
            too_many, too_many_points = [], []
            for index in range(11):
                too_many.append(json.loads(json.dumps(proofs[0]).replace("a0/", f"a{index}/")))
                too_many_points.append(json.loads(json.dumps(points[0]).replace("a0/", f"a{index}/")))
            _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": too_many_points}]})
            assert "registered media inventory exceeds the bounded job proof" in refused(too_many)
            assert all(p.is_file() for p in duplicates)
            _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
        # Restore the original serialization too, not just equivalent maps.
        _write(root / "result.json", protected_bytes[root / "result.json"])
    if keep_media:
        assert {f["path"] for f in plan["mediaFiles"]} == {p.relative_to(root).as_posix() for p in retained}
        assert set(plan["workingPaths"]) == {p.relative_to(root).as_posix() for p in duplicates}
        assert plan["plannedAllocatedBytes"] == sum(p.stat().st_blocks * 512 for p in duplicates)
        image = next(iter(retained))
        image.write_bytes(b"changed original image")
        refused(plan=plan["plan"])
        image.write_bytes(retained[image])
        assert copies[0].is_file()
    refused(plan=plan["plan"], objects=readbacks[:1])
    refused(plan=plan["plan"], objects=[readbacks[0], {**readbacks[1], "generation": "8"}])
    assert copies[0].is_file()
    for rel in ("cases/foil/a1/evidence/incomplete_evidence_quarantine.receipt.json",
                "cases/foil/a1/images/unregistered.png", "cases/foil/a2/evidence/evidence_manifest.json"):
        blocker = _write(root / rel, b"must retain")
        refused(plan=plan["plan"])
        assert blocker.is_file() and copies[0].is_file()
        blocker.unlink()
        if urans and rel.endswith("a1/images/unregistered.png"):
            blocker.parent.rmdir()
        if rel.endswith("a2/evidence/evidence_manifest.json"):
            blocker.parent.rmdir()
    _write_json(status, {"job_id": job, "state": "running"})
    refused(plan=plan["plan"])
    assert copies[0].exists()
    _write_json(status, {"job_id": job, "state": "completed"})
    with (root / ".execute.lock").open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        assert "worker holds" in refused()
        refused(plan=plan["plan"])
        assert copies[0].exists()
    refused(plan="0" * 64)
    assert copies[0].exists()
    with monkeypatch.context() as interrupted:
        unlink = Path.unlink
        def fail_at_force(path, *args, **kwargs):
            if path == force:
                raise OSError("interrupted after first verified duplicate")
            return unlink(path, *args, **kwargs)
        interrupted.setattr(Path, "unlink", fail_at_force)
        refused(plan=plan["plan"])
    assert not copies[0].exists() and force.is_file() and request() == plan
    done = request(plan=plan["plan"])
    measured = done.pop("allocation")
    assert done == {**plan, "state": "reclaimed"}
    assert measured["fileAllocatedBytes"] > 0
    assert measured["netAttributedAllocatedBytes"] == (measured["fileAllocatedBytes"] -
            measured["receiptAllocatedBytes"] - measured["directoryAllocatedDelta"])
    assert not copies[0].exists() and copies[1].read_bytes() == archived
    assert other.is_file() and mismatch.is_file() and (root / "result.json").is_file()
    assert all(p.read_bytes() == data for p, data in protected_bytes.items())
    receipt_file = root / "closed_progressive_duplicate_files.complete.json"
    receipt_bytes = receipt_file.read_bytes()
    expected_receipt = {"job_id": job, "plan": plan["plan"], "bytes": plan["bytes"], "files": plan["files"]}
    assert json.loads(receipt_bytes) == expected_receipt
    assert json.loads((root / "closed_progressive_duplicate_files.intent.json").read_bytes())["files"] == working_rows
    assert_completed_replays(plan, measured)
    assert receipt_file.read_bytes() == receipt_bytes
    assert json.dumps(proofs, sort_keys=True) == signed_proofs
    if extended_media:
        before_reads = _retention_snapshot(root)
        for url, (data, mime) in http_before.items():
            response = client.get(url)
            assert response.status_code == 200 and response.content == data, url
            assert response.headers["content-type"] == mime
            assert int(response.headers["content-length"]) == len(data)
            assert sha(response.content) == sha(data)
        # Reading any original/mean/movie/old-scale URL must only read stored
        # bytes; it must not render or repair evidence while the user opens it.
        assert _retention_snapshot(root) == before_reads
        assert all((tmp_path / f"authenticated-{index}.tar.zst").read_bytes() == archives[f"upload-{index}"]
                   for index in (0, 1))
    if keep_media:
        assert all(p.read_bytes()==data for p,data in retained.items())
        assert (case / "constant/polyMesh").is_symlink()
    if urans:
        assert not (post / "log.pimpleFoam").exists()
        assert all(p.read_bytes() == data for p, data in protected.items())
        assert link.is_symlink() and (link / "time").read_bytes() == b"1/uniform/time"
        assert base_link.is_symlink() and (base_link / "time").read_bytes() == b"original case time"
    _write(copies[0], archived)
    refused(plan=plan["plan"])
    assert copies[0].is_file()


_CLOSED_JOB_ENGINE_MODULES = (
    "retention", "evidence_store", "evidence_runtime", "config", "jobs", "tasks", "force_coefficient_files",
)
_CLOSED_JOB_WITNESS_REVISION = "0539952782d6f631a5e19961ae31bac03ca5d017"
_CLOSED_JOB_STANDALONE_MODULES = (
    "processor_file_restore", "working_file_restore", "config", "force_coefficient_files",
    "automatic_retention", "closed_progressive_retention", "working_file_recovery", "evidence_runtime",
    "retention", "processor_file_probe", "evidence_store", "processor_file_inventory",
    "processor_file_recovery", "__init__",
)


@pytest.fixture
def closed_standalone_package(monkeypatch, request):
    import runpy

    repo = Path(__file__).resolve().parents[1]
    operator = runpy.run_path(str(repo / "scripts/deploy/hz-closed-job-maintenance.py"))
    revision = "f" * 40
    reads = []

    def git_source(argv):
        # Sealed exports need no Git metadata or subprocess to exercise the CLI.
        assert argv[:3] == ["git", "-C", str(repo)]
        if argv[3:] == ["rev-parse", "HEAD"]:
            return revision.encode()
        assert len(argv) == 5 and argv[3] == "show"
        ref, path = argv[4].split(":", 1)
        assert ref in (revision, operator["RUNTIME_BASE"], _CLOSED_JOB_WITNESS_REVISION)
        reads.append((ref, path))
        data = (repo / path).read_bytes()
        return data if ref == revision else b"legacy source\n" + data

    monkeypatch.setitem(operator["source_package"].__globals__, "command", git_source)
    options = {"standalone_sibling": True}
    if getattr(request, "param", False):
        options["terminal_ranks"] = True
    return operator, operator["source_package"](repo, **options), reads, revision


def test_closed_standalone_package_pins_two_complete_independent_source_profiles(closed_standalone_package):
    operator, package, reads, revision = closed_standalone_package
    repo = Path(__file__).resolve().parents[1]
    runtime = package["standaloneRuntime"]
    assert operator["WITNESS_REVISION"] == runtime["witnessRevision"] == _CLOSED_JOB_WITNESS_REVISION
    assert tuple(operator["WITNESS_MODULES"]) == _CLOSED_JOB_ENGINE_MODULES[:-1]
    assert set(operator["STANDALONE_MODULES"]) == set(_CLOSED_JOB_STANDALONE_MODULES)
    assert runtime["python"] == "/opt/airfoilfoam-retention/bin/python"
    assert runtime["moduleHashes"] == {
        name: hashlib.sha256((repo / f"src/airfoilfoam/{name}.py").read_bytes()).hexdigest()
        for name in _CLOSED_JOB_STANDALONE_MODULES
    }
    assert runtime["witnessHashes"] == {
        name: hashlib.sha256(b"legacy source\n" + (repo / f"src/airfoilfoam/{name}.py").read_bytes()).hexdigest()
        for name in _CLOSED_JOB_ENGINE_MODULES[:-1]
    }
    assert "force_coefficient_files" not in runtime["witnessHashes"]
    assert {path for ref, path in reads if ref == _CLOSED_JOB_WITNESS_REVISION} == {
        f"src/airfoilfoam/{name}.py" for name in _CLOSED_JOB_ENGINE_MODULES[:-1]
    }
    assert set(runtime["buildHashes"]) == {"docker/Dockerfile.node", "docker/requirements.lock"}
    for path, digest in runtime["buildHashes"].items():
        assert digest == hashlib.sha256((repo / path).read_bytes()).hexdigest()
        assert (revision, path) in reads
    fingerprint = operator["validate_sources"](package)
    # These imported ownership guards must come from the current candidate,
    # never the legacy Node profile, including when a helper did not exist then.
    for path in operator["NODE_CANDIDATE_FILES"]:
        assert package["nodeHashes"][path] == [hashlib.sha256((repo / path).read_bytes()).hexdigest()]
        assert (revision, path) in reads and (operator["RUNTIME_BASE"], path) not in reads
        changed = {**package["nodeHashes"], path: ["0" * 64]}
        assert operator["validate_sources"]({**package, "nodeHashes": changed}) != fingerprint
        partial = {key: value for key, value in package["nodeHashes"].items() if key != path}
        with pytest.raises(ValueError, match="incomplete runtime dependency identity"):
            operator["validate_sources"]({**package, "nodeHashes": partial})
    assert fingerprint != operator["validate_sources"]({k: v for k, v in package.items() if k != "standaloneRuntime"})
    for group in ("witnessHashes", "moduleHashes", "buildHashes", "dependencyVersions"):
        for name in runtime[group]:
            changed = {**runtime, group: {**runtime[group], name: "0" * 64 if group != "dependencyVersions" else "999.0"}}
            assert operator["validate_sources"]({**package, "standaloneRuntime": changed}) != fingerprint
            partial = {**runtime, group: {k: v for k, v in runtime[group].items() if k != name}}
            with pytest.raises(ValueError, match="incomplete standalone runtime identity"):
                operator["validate_sources"]({**package, "standaloneRuntime": partial})
    for changed in (
        {**runtime, "witnessRevision": "0" * 40},
        {**runtime, "python": "/usr/bin/python3"},
        {**runtime, "witnessHashes": {**runtime["witnessHashes"], "force_coefficient_files": "a" * 64}},
        {**runtime, "moduleHashes": {**runtime["moduleHashes"], "tasks": "b" * 64}},
    ):
        with pytest.raises(ValueError, match="incomplete standalone runtime identity"):
            operator["validate_sources"]({**package, "standaloneRuntime": changed})


@pytest.fixture
def closed_standalone_installed_runtime(closed_standalone_package, tmp_path, monkeypatch):
    import importlib.metadata
    import importlib.util
    import runpy
    import sys
    from types import ModuleType, SimpleNamespace

    _, package, _, _ = closed_standalone_package
    repo = Path(__file__).resolve().parents[1]
    peer = runpy.run_path(str(repo / "scripts/deploy/hz-closed-job-engine.py"))
    probe = peer["standalone_probe"]
    runtime = package["standaloneRuntime"]
    source_root = tmp_path / "app/src/airfoilfoam"
    files = {name: _write(source_root / (name + ".py"), (repo / f"src/airfoilfoam/{name}.py").read_bytes())
             for name in _CLOSED_JOB_STANDALONE_MODULES}
    job = "00000000-0000-4000-8000-000000000057"
    job_dir = tmp_path / "volume/jobs" / job
    lock = _write(job_dir / ".execute.lock", b"")
    _write(job_dir / "cases/foil/transient_a2/1/U", b"unique unreported field")
    python = _write(tmp_path / "retention/bin/python", b"isolated interpreter identity")

    class Volume:
        def __str__(self):
            return "/data/airfoilfoam"

        def __truediv__(self, value):
            return tmp_path / "volume" / value

    settings = SimpleNamespace(data_dir=Volume(), job_dir=lambda _: job_dir)
    origins, loaded = {}, {}
    for name in _CLOSED_JOB_STANDALONE_MODULES:
        fullname = "airfoilfoam" if name == "__init__" else "airfoilfoam." + name
        module = ModuleType(fullname)
        module.__file__ = str(files[name])
        if name == "__init__":
            module.__path__ = [str(source_root)]
        if name == "config":
            module.get_settings = lambda: settings
        origins[fullname] = str(files[name])
        loaded[name] = module
        monkeypatch.setitem(sys.modules, fullname, module)
    distributions = {name: SimpleNamespace(version=version, record="wheel RECORD " + name)
                     for name, version in runtime["dependencyVersions"].items()}

    def distribution(name):
        dist = distributions[name]
        return SimpleNamespace(version=dist.version, read_text=lambda filename: dist.record if filename == "RECORD" else None)

    def runtime_path(value):
        if value == "/app/src/airfoilfoam":
            return source_root
        if value == "/opt/airfoilfoam-retention/bin/python":
            return python
        return Path(value)

    monkeypatch.setitem(probe.__globals__, "Path", runtime_path)
    monkeypatch.setattr(importlib.util, "find_spec", lambda name: SimpleNamespace(origin=origins.get(name)))
    monkeypatch.setattr(importlib.metadata, "distribution", distribution)
    monkeypatch.setattr(sys, "executable", "/opt/airfoilfoam-retention/bin/python")
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setenv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver")
    monkeypatch.setenv("AIRFOILFOAM_EVIDENCE_BUCKET", "")
    monkeypatch.setenv("ENGINE_CONTROL_PLANE_TOKEN", " \tprivate-fixture-sweeper-token-0123456789\n")
    return SimpleNamespace(peer=peer, runtime=runtime, job=job, root=job_dir, lock=lock, files=files,
                           origins=origins, loaded=loaded, distributions=distributions, settings=settings, python=python)


@pytest.mark.parametrize("name,fault", [
    (None, None),
    *((name, fault) for name in _CLOSED_JOB_STANDALONE_MODULES for fault in ("changed", "missing")),
    ("force_coefficient_files", "origin"),
    ("closed_progressive_retention", "loaded"),
    (None, "extra"),
    (None, "interpreter"),
    (None, "dependency-version"),
    (None, "missing-record"),
    (None, "wrong-role"),
    (None, "bucket"),
    (None, "data-dir"),
    (None, "lock-symlink"),
])
def test_closed_standalone_installed_probe_refuses_partial_changed_or_mixed_runtime(
    closed_standalone_installed_runtime, monkeypatch, capsys, name, fault
):
    import sys

    fixture = closed_standalone_installed_runtime
    probe = fixture.peer["standalone_probe"]
    before = _retention_snapshot(fixture.root)
    if fault == "changed":
        fixture.files[name].write_bytes(b"old or substituted module")
    elif fault == "missing":
        fixture.files[name].unlink()
    elif fault == "origin":
        fixture.origins["airfoilfoam." + name] = "/immutable-worker/airfoilfoam/force_coefficient_files.py"
    elif fault == "loaded":
        fixture.loaded[name].__file__ = "/immutable-worker/airfoilfoam/closed_progressive_retention.py"
    elif fault == "extra":
        _write(fixture.files["config"].with_name("tasks.py"), b"foreign worker runtime")
    elif fault == "interpreter":
        monkeypatch.setattr(sys, "executable", "/usr/bin/python3")
    elif fault in ("dependency-version", "missing-record"):
        dist = fixture.distributions["pydantic"]
        if fault == "dependency-version":
            dist.version = "0.0.0"
        else:
            dist.record = None
    elif fault == "wrong-role":
        monkeypatch.setenv("AIRFOILFOAM_DEPLOYMENT_ROLE", "worker")
    elif fault == "bucket":
        monkeypatch.setenv("AIRFOILFOAM_EVIDENCE_BUCKET", "unrelated-bucket")
    elif fault == "data-dir":
        fixture.settings.data_dir = fixture.root.parent.parent
    elif fault == "lock-symlink":
        fixture.lock.rename(fixture.lock.with_name("saved-lock"))
        fixture.lock.symlink_to("saved-lock")
        before = _retention_snapshot(fixture.root)
    if fault:
        with pytest.raises(ValueError, match="standalone"):
            probe(fixture.runtime, fixture.job)
    else:
        result = probe(fixture.runtime, fixture.job)
        assert result["python"] == "/opt/airfoilfoam-retention/bin/python"
        assert result["dataDir"] == "/data/airfoilfoam" and result["moduleHashes"] == fixture.runtime["moduleHashes"]
        assert result["lockInode"] == fixture.peer["inode"](fixture.lock)
        assert len(result["pythonPackages"]) == 64
    assert _retention_snapshot(fixture.root) == before
    output = capsys.readouterr()
    assert not output.out and not output.err


@pytest.mark.parametrize("change", ["wheel-record", "python-binary"])
def test_closed_standalone_helper_rechecks_installed_dependency_fingerprint(
    closed_standalone_installed_runtime, change
):
    fixture = closed_standalone_installed_runtime
    peer, runtime = fixture.peer, fixture.runtime
    observed = peer["standalone_probe"](runtime, fixture.job)
    identity = {key: observed[key] for key in ("jobsInode", "jobInode", "lockInode")}
    witness = {**identity, "dataDir": "/data/airfoilfoam", "witnessRevision": _CLOSED_JOB_WITNESS_REVISION,
               "engineHashes": runtime["witnessHashes"], "absentModules": ["force_coefficient_files"]}
    binding = {"sources": runtime, "sourceRevision": "a" * 40, "deployedRevision": "b" * 40,
               "containers": {name: {} for name in ("worker", "api", "sweeper", "node-api")},
               "deployLockInode": [1, 2], "probes": {"worker": dict(witness), "gateway": dict(witness), "sweeper": observed}}
    scope = {"id": fixture.job, **identity, "standaloneSibling": True, "mode": "proof", "plan": None,
             "keepMedia": True, "preserveSolver": "cases/foil/transient_a2", "standaloneRuntime": binding, "sourceHelper": "c" * 64,
             "standaloneRuntimeSha256": peer["fingerprint"](binding)}
    scope["helper"] = peer["fingerprint"]({"sourceHelper": scope["sourceHelper"], "standaloneSibling": True,
                                            "standaloneRuntimeSha256": scope["standaloneRuntimeSha256"]})
    assert peer["standalone_binding"](scope) == binding
    if change == "wheel-record":
        fixture.distributions["zstandard"].record += " substituted installed wheel"
    else:
        fixture.python.write_bytes(b"substituted interpreter bytes")
    before = _retention_snapshot(fixture.root)
    with pytest.raises(ValueError, match="runtime changed since its pinned probe"):
        peer["standalone_binding"](scope)
    assert _retention_snapshot(fixture.root) == before


@pytest.mark.parametrize("fault", ["extra-probe-payload", "mixed-bootstrap", "mixed-engine-hashes", "oversized"])
def test_closed_standalone_protocol_refusals_are_isolated_and_never_echo_secrets(tmp_path, fault):
    import subprocess
    import sys

    repo = Path(__file__).resolve().parents[1]
    source = (repo / "scripts/deploy/hz-closed-job-engine.py").read_text()
    private = "private-protocol-fixture-token-0123456789"
    if fault == "extra-probe-payload":
        boot = {"probeOnly": True, "id": "00000000-0000-4000-8000-000000000057", "standaloneRuntime": {},
                "packet": {"body": "signed-private-payload", "mac": private}}
    else:
        boot = {"scope": {"standaloneSibling": True}, "packet": {"body": "signed-private-payload", "mac": private}}
        if fault == "mixed-engine-hashes":
            boot.update(standaloneRuntime={}, engineHashes={})
    raw = b"x" * (2 * 1024**2 + 1) if fault == "oversized" else json.dumps(boot).encode()
    result = subprocess.run([sys.executable, "-IB", "-c", source], input=raw, capture_output=True,
                            cwd=tmp_path, env={"ENGINE_CONTROL_PLANE_TOKEN": private}, timeout=15)
    assert result.returncode == 1 and not result.stdout
    assert b"Maintenance engine refused:" in result.stderr
    assert private.encode() not in result.stderr and b"signed-private-payload" not in result.stderr
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("standalone_target,standalone_package", [(False, True), (True, False)])
def test_closed_host_refuses_mixed_gateway_and_standalone_profiles(
    closed_standalone_package, standalone_target, standalone_package
):
    operator, package, _, _ = closed_standalone_package
    target = {"mode": "proof", "id": "00000000-0000-4000-8000-000000000057", "plan": None,
              "keepMedia": True, "preserveSolver": "cases/foil/transient_a2"}
    if standalone_target:
        target["standaloneSibling"] = True
    if not standalone_package:
        package = {k: v for k, v in package.items() if k != "standaloneRuntime"}
    with pytest.raises(ValueError, match="runtime profiles cannot be mixed"):
        operator["host_job"]({**package, "target": target})


@pytest.mark.parametrize("service,fault", [
    (None, None),
    *((service, fault) for service in ("worker", "api", "sweeper")
      for fault in ("jobsInode", "jobInode", "lockInode", "refused")),
])
def test_closed_standalone_probes_three_mounts_without_executing_legacy_sources(
    closed_standalone_package, monkeypatch, service, fault
):
    operator, package, _, _ = closed_standalone_package
    probes = operator["standalone_probes"]
    runtime = package["standaloneRuntime"]
    pinned = {name: name + "-container" for name in ("worker", "api", "sweeper")}
    job = "00000000-0000-4000-8000-000000000057"
    identity = {"jobsInode": [11, 12], "jobInode": [11, 13], "lockInode": [11, 14]}
    calls = []

    def command(argv, data=None, timeout=30):
        calls.append(argv)
        selected = next(name for name, container in pinned.items() if container in argv)
        request = json.loads(data)
        assert argv[:3] == ["docker", "exec", "-i"]
        assert not any(arg.startswith("-e") for arg in argv[3:-1])
        if selected == "sweeper":
            assert argv[4:] == ["/opt/airfoilfoam-retention/bin/python", "-IB", "-c", package["sources"]["engine"]]
            assert request == {"probeOnly": True, "id": job, "standaloneRuntime": runtime}
        else:
            assert argv[4:] == ["python", "-IB", "-c", operator["WORKER_PROBE"]]
            assert request == {"id": job, "engineHashes": runtime["witnessHashes"],
                               "witnessRevision": _CLOSED_JOB_WITNESS_REVISION}
            assert "native" not in request and "packet" not in request
        result = {**identity, "pythonPackages": hashlib.sha256(selected.encode()).hexdigest()}
        if selected == service:
            result[fault] = "fixture refuses changed runtime" if fault == "refused" else [99, 99]
        return operator["encoded"](result)

    monkeypatch.setitem(probes.__globals__, "command", command)
    if fault:
        with pytest.raises(ValueError, match="execution paths differ|fixture refuses changed runtime"):
            probes(package, pinned, job)
    else:
        observed = probes(package, pinned, job)
        assert set(observed) == {"worker", "gateway", "sweeper"}
        assert all(all(row[key] == value for key, value in identity.items()) for row in observed.values())
        assert len({row["pythonPackages"] for row in observed.values()}) == 3
    assert len(calls) == 3


@pytest.mark.parametrize("module_name,fault", [
    (None, None),
    *((name, fault) for name in _CLOSED_JOB_ENGINE_MODULES[:-1] for fault in ("missing", "no-origin", "changed")),
    ("force_coefficient_files", "unexpected"),
    (None, "wrong-revision"),
    (None, "partial"),
])
def test_closed_legacy_witness_probe_requires_exact_old_sources_and_no_parser(tmp_path, monkeypatch, module_name, fault):
    import importlib.util
    import runpy
    import sys
    from types import SimpleNamespace
    import airfoilfoam.config as config

    operator = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-maintenance.py"))
    files = {name: _write(tmp_path / (name + ".py"), b"raise AssertionError('legacy source must never execute')\n" + name.encode())
             for name in _CLOSED_JOB_ENGINE_MODULES[:-1]}
    hashes = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in files.items()}
    if fault == "changed":
        files[module_name].write_bytes(b"a different installed generation")
    if fault == "partial":
        hashes.pop("tasks")
    calls = []
    settings_calls = []

    def find_spec(fullname):
        name = fullname.removeprefix("airfoilfoam.")
        calls.append(name)
        if name == "force_coefficient_files":
            return SimpleNamespace(origin="unexpected-parser") if fault == "unexpected" else None
        assert name in files
        if name == module_name and fault == "missing":
            return None
        return SimpleNamespace(origin=None if name == module_name and fault == "no-origin" else str(files[name]))

    class WitnessesVerified(Exception):
        pass

    def settings():
        settings_calls.append(True)
        # Do not inspect real mounts, credentials or installed wheel records.
        raise WitnessesVerified

    request = {"id": "00000000-0000-4000-8000-000000000057", "engineHashes": hashes,
               "witnessRevision": "0" * 40 if fault == "wrong-revision" else _CLOSED_JOB_WITNESS_REVISION}
    monkeypatch.setattr(importlib.util, "find_spec", find_spec)
    monkeypatch.setattr(config, "get_settings", settings)
    monkeypatch.setattr(sys, "stdin", io.StringIO(operator["encoded"](request).decode()))
    if fault is None:
        with pytest.raises(WitnessesVerified):
            exec(operator["WORKER_PROBE"], {})
        assert calls == ["force_coefficient_files", *sorted(_CLOSED_JOB_ENGINE_MODULES[:-1])]
        assert settings_calls == [True]
    else:
        with pytest.raises(SystemExit) as refused:
            exec(operator["WORKER_PROBE"], {})
        assert "legacy witness" in str(refused.value) or "worker retention" in str(refused.value)
        assert settings_calls == []


@pytest.mark.parametrize("mode", ["proof", "verify"])
@pytest.mark.parametrize("terminal_ranks", [False, True])
def test_closed_standalone_sibling_cli_requires_an_explicit_named_scope(monkeypatch, capsys, mode, terminal_ranks):
    import runpy
    import sys

    repo = Path(__file__).resolve().parents[1]
    operator = runpy.run_path(str(repo / "scripts/deploy/hz-closed-job-maintenance.py"))
    main = operator["main"]
    job = "00000000-0000-4000-8000-000000000057"
    preserved = "cases/foil/transient_a2"
    dispatched = []

    def remote(package, target):
        dispatched.append(target)
        return {"status": "refused", "job": job, "reason": "isolated CLI boundary"}

    def source_package(selected_repo, standalone_sibling=False, terminal_ranks=False):
        assert selected_repo == repo and standalone_sibling is True
        assert terminal_ranks == ("--terminal-ranks" in sys.argv)
        return {}

    monkeypatch.setitem(main.__globals__, "source_package", source_package)
    monkeypatch.setitem(main.__globals__, "run_remote", remote)
    argv = ["hz-closed-job-maintenance.py", mode, job]
    if mode == "verify":
        argv.append("a" * 64)
    if terminal_ranks:
        argv.append("--terminal-ranks")
    monkeypatch.setattr(sys, "argv", [*argv, "--standalone-sibling", "--keep-media", "--preserve-solver", preserved])
    assert main() == 1
    assert len(dispatched) == 1
    target = dispatched[0]
    assert target["id"] == job and target["mode"] == mode
    assert target["standaloneSibling"] is True and target["keepMedia"] is True
    assert target["preserveSolver"] == preserved
    assert (target.get("terminalRanks") is True) == terminal_ranks
    assert terminal_ranks or "terminalRanks" not in target
    output = capsys.readouterr()
    assert json.loads(output.out)["reason"] == "isolated CLI boundary"
    assert not output.err


@pytest.mark.parametrize("options", [
    [],
    ["--keep-media"],
    ["--preserve-solver", "cases/foil/transient_a2"],
    ["--keep-media", "--preserve-solver", "cases/foil/transient_a2", "--historical-raw"],
])
def test_closed_standalone_sibling_cli_refuses_incomplete_or_historical_scope(monkeypatch, options):
    import runpy
    import sys

    operator = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-maintenance.py"))
    main = operator["main"]
    monkeypatch.setitem(main.__globals__, "source_package", lambda *a, **k: {})

    def unexpected_remote(*_):
        pytest.fail("an invalid standalone scope reached the remote operator")

    monkeypatch.setitem(main.__globals__, "run_remote", unexpected_remote)
    monkeypatch.setattr(sys, "argv", ["hz-closed-job-maintenance.py", "proof",
                                    "00000000-0000-4000-8000-000000000057", "--standalone-sibling", *options])
    with pytest.raises(ValueError):
        main()


@pytest.mark.parametrize("mode", ["proof", "verify"])
def test_closed_post_close_rank_cli_dispatches_only_the_named_ordinary_scope(monkeypatch, capsys, mode):
    import runpy
    import sys

    repo = Path(__file__).resolve().parents[1]
    operator = runpy.run_path(str(repo / "scripts/deploy/hz-closed-job-maintenance.py"))
    main = operator["main"]
    job = "00000000-0000-4000-8000-000000000057"
    ordinary_plan = "a" * 64
    dispatched = []

    def source_package(selected_repo, standalone_sibling=False, terminal_ranks=False, post_close_ranks=False):
        assert selected_repo == repo and standalone_sibling is True
        assert terminal_ranks is False and post_close_ranks is True
        return {"postCloseRanks": True}

    def remote(package, target):
        assert package["postCloseRanks"] is True
        dispatched.append(target)
        return {"status": "refused", "job": job, "reason": "isolated CLI boundary"}

    monkeypatch.setitem(main.__globals__, "source_package", source_package)
    monkeypatch.setitem(main.__globals__, "run_remote", remote)
    argv = ["hz-closed-job-maintenance.py", mode, job]
    if mode == "verify":
        argv.append("b" * 64)
    argv.extend(["--post-close-ranks", "--keep-media", "--ordinary-plan", ordinary_plan])
    monkeypatch.setattr(sys, "argv", argv)
    assert main() == 1
    target = dispatched[0]
    assert target["postCloseRanks"] is True and target["ordinaryPlan"] == ordinary_plan
    assert target["keepMedia"] is True and "standaloneSibling" not in target
    assert "terminalRanks" not in target and "preserveSolver" not in target and "linkedContinuation" not in target
    assert json.loads(capsys.readouterr().out)["reason"] == "isolated CLI boundary"


@pytest.mark.parametrize("extra", [
    ["--standalone-sibling"],
    ["--terminal-ranks"],
    ["--preserve-solver", "cases/foil/transient_a2"],
    ["--linked-continuation", "00000000-0000-4000-8000-000000000058/foil_a12"],
    ["--historical-raw"],
])
def test_closed_post_close_rank_cli_refuses_prior_or_sibling_scope_flags(monkeypatch, extra):
    import runpy
    import sys

    operator = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-maintenance.py"))
    main = operator["main"]
    monkeypatch.setitem(main.__globals__, "source_package", lambda *a, **k: pytest.fail("invalid post-close scope reached source packaging"))
    monkeypatch.setitem(main.__globals__, "run_remote", lambda *a, **k: pytest.fail("invalid post-close scope reached remote IO"))
    monkeypatch.setattr(sys, "argv", ["hz-closed-job-maintenance.py", "proof",
                                    "00000000-0000-4000-8000-000000000057", "--post-close-ranks",
                                    "--keep-media", "--ordinary-plan", "a" * 64, *extra])
    with pytest.raises(ValueError):
        main()


@pytest.mark.parametrize("mode", ["batch", "run-inventory"])
@pytest.mark.parametrize("flag", ["--standalone-sibling", "--terminal-ranks"])
def test_closed_standalone_sibling_cli_is_unavailable_to_inventory_modes(monkeypatch, capsys, mode, flag):
    import runpy
    import sys

    operator = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-maintenance.py"))
    main = operator["main"]
    monkeypatch.setitem(main.__globals__, "source_package", lambda *a, **k: pytest.fail("inventory scope was admitted"))
    args = ["hz-closed-job-maintenance.py", mode, "inventory.jsonl", flag]
    if mode == "run-inventory":
        args += ["--sha256", "a" * 64, "--state", "state", "--runtime-proof", "proof.json"]
    monkeypatch.setattr(sys, "argv", args)
    with pytest.raises(SystemExit) as refused:
        main()
    assert refused.value.code == 2
    assert flag in capsys.readouterr().err


@pytest.mark.parametrize("field", [None, "standaloneSibling", "standaloneRuntime", "standaloneRuntimeSha256"])
def test_closed_inventory_cannot_reuse_a_standalone_package_or_receipt(closed_standalone_package, tmp_path, field):
    operator, package, _, _ = closed_standalone_package
    proof = {} if field is None else {field: True if field == "standaloneSibling" else {}}
    if field is not None:
        package = {key: value for key, value in package.items() if key != "standaloneRuntime"}
    with pytest.raises(ValueError, match="standalone sibling proofs cannot authorize an inventory"):
        operator["run_inventory"](package, tmp_path / "absent.jsonl", "a" * 64, tmp_path / "state", False, proof)
    assert not list(tmp_path.iterdir())


def _closed_standalone_proof(operator, package):
    identity = {"jobsInode": [1, 2], "jobInode": [1, 3], "lockInode": [1, 4]}
    runtime = package["standaloneRuntime"]
    witnesses = {name: {**identity, "dataDir": "/data/airfoilfoam", "witnessRevision": _CLOSED_JOB_WITNESS_REVISION,
                        "engineHashes": runtime["witnessHashes"], "absentModules": ["force_coefficient_files"],
                        "pythonPackages": str(index) * 64} for index, name in enumerate(("worker", "gateway"), 1)}
    probes = {**witnesses, "sweeper": {**identity, "dataDir": "/data/airfoilfoam", "moduleHashes": runtime["moduleHashes"],
                                       "python": runtime["python"], "pythonPackages": "3" * 64}}
    binding = {"sources": runtime, "sourceRevision": package["revision"], "deployedRevision": "b" * 40,
               "containers": {name: {"id": name, "image": name + "-image", "startedAt": "fixture-start"}
                              for name in ("worker", "api", "sweeper", "node-api")},
               "deployLockInode": [1, 5], "probes": probes}
    digest = operator["digest"](operator["encoded"](binding))
    helper_binding = {"sourceHelper": operator["validate_sources"](package),
                      "standaloneSibling": True, "standaloneRuntimeSha256": digest}
    if package.get("terminalRanks") is True:
        helper_binding.update(terminalRanks=True, terminalRanksNativeSha256=package["hashes"]["terminalRanksNative"])
    helper = operator["digest"](operator["encoded"](helper_binding))
    preserved = {"directory": "cases/foil/transient_a2"}
    proof = {"job": "00000000-0000-4000-8000-000000000057", "status": "proved", "databaseReadOnly": True,
            "settled": False, "standaloneSibling": True, "standaloneRuntime": binding, "standaloneRuntimeSha256": digest,
            "nativePackages": {name: probe["pythonPackages"] for name, probe in probes.items()},
            "dependenciesSha256": "d" * 64, "nodePackagesSha256": "e" * 64, "helperSha256": helper,
            "preserveSolver": preserved["directory"], "scientificSha256": "f" * 64, "mediaSha256": "c" * 64,
            "plan": {"plan": "a" * 64, "files": 1, "bytes": 17, "preservedSolver": preserved},
            "readbacks": [{"brokeredUploadId": "fixture-upload", "generation": "18446744073709551614",
                           "storedSha256": "b" * 64, "storedByteSize": 17}],
            "points": [{"resultId": "stable-fixture-evidence-id"}], "containers": binding["containers"],
            "deployLockInode": binding["deployLockInode"], **identity}
    if package.get("terminalRanks") is True:
        proof.update(terminalRanks=True, plan={**proof["plan"], "plan": "9" * 64, "remainingFiles": 1})
    return proof


@pytest.fixture
def closed_standalone_host(closed_standalone_package, tmp_path, monkeypatch):
    import runpy
    from copy import deepcopy
    from types import SimpleNamespace

    operator, package, _, _ = closed_standalone_package
    host = operator["host_job"]
    terminal_ranks = package.get("terminalRanks") is True
    peer = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-engine.py"))
    original = _closed_standalone_proof(operator, package)
    topology = original["containers"]
    lock = _write(tmp_path / "deploy.lock", b"")
    marker = _write_json(tmp_path / "deployment-source.json", {"sourceRevision": "b" * 40})
    state = SimpleNamespace(probe_reads=0, drift_after_native=None, native_calls=[])
    token = "private-host-routing-fixture-token-0123456789"

    def command(argv, data=None, timeout=30):
        assert token not in repr(argv) and (data is None or token.encode() not in data)
        if "sha256sum" in argv:
            assert argv[4] == topology["node-api"]["id"]
            return "".join(f"{sha}  {path}\n" for path, sha in package["mediaReaderHashes"].items()).encode()
        assert argv[:3] == ["docker", "exec", "-i"]
        request = json.loads(data)
        service = next(name for name, row in topology.items() if row["id"] == argv[3])
        if service in ("worker", "api"):
            assert argv[4:] == ["python", "-IB", "-c", operator["WORKER_PROBE"]]
            assert set(request) == {"id", "engineHashes", "witnessRevision"}
            assert request["witnessRevision"] == _CLOSED_JOB_WITNESS_REVISION
            assert set(request["engineHashes"]) == set(_CLOSED_JOB_ENGINE_MODULES[:-1])
            return operator["encoded"](original["standaloneRuntime"]["probes"]["worker" if service == "worker" else "gateway"])
        assert service == "sweeper"
        assert argv[4:] == ["/opt/airfoilfoam-retention/bin/python", "-IB", "-c", package["sources"]["engine"]]
        if request.get("probeOnly"):
            state.probe_reads += 1
            observed = deepcopy(original["standaloneRuntime"]["probes"]["sweeper"])
            if state.drift_after_native is not None and len(state.native_calls) >= state.drift_after_native:
                observed["pythonPackages"] = "0" * 64
            return operator["encoded"](observed)
        state.native_calls.append(request)
        assert 0 < timeout <= 15 * 60 + 30
        scope, packet = request["scope"], request["packet"]
        assert scope["standaloneSibling"] is True and request["standaloneRuntime"] == package["standaloneRuntime"]
        assert "engineHashes" not in request
        assert packet["mac"] == peer["signature"](token, "request", scope["nonce"], packet["body"])
        req = json.loads(packet["body"])
        step = req["step"]
        result = original["plan"]
        if terminal_ranks:
            assert scope["terminalRanks"] is True
            assert scope["terminalRanksNativeSha256"] == package["hashes"]["terminalRanksNative"]
            assert request["terminalRanksNative"] == package["sources"]["terminalRanksNative"]
            assert request["terminalRanksNativeSha"] == scope["terminalRanksNativeSha256"]
            assert req["keepMedia"] is True and req["preserveSolver"] == original["preserveSolver"]
            if step == 1:
                assert "terminalRanks" not in req and "expectedPlan" not in req and req["readbacks"] == []
                result = {**result, "plan": "a" * 64, "replayed": True}
            else:
                assert req["terminalRanks"] is True
                if step == 2:
                    assert "expectedPlan" not in req and req["readbacks"] == []
                else:
                    assert step == 3 and scope["mode"] == "reclaim"
                    assert req["expectedPlan"] == scope["plan"] == original["plan"]["plan"]
                    assert req["readbacks"] == original["readbacks"]
                    result = {**result, "remainingFiles": 0}
        else:
            assert "terminalRanks" not in scope and "terminalRanksNative" not in request
        body = json.dumps({"id": scope["id"], "step": step, "result": result})
        return operator["encoded"]({"body": body, "mac": peer["signature"](token, "response", scope["nonce"], body)})

    class Process:
        def __init__(self, argv, **kwargs):
            assert topology["sweeper"]["id"] in argv and "node" in argv
            self.writes, self.step, self.returncode = [], 0, None
            self.stdin = SimpleNamespace(write=lambda raw: self.writes.append(json.loads(raw)), flush=lambda: None, close=lambda: None)
            self.stdout = SimpleNamespace(readline=self.read)

        def read(self, limit):
            scope = self.writes[0]["scope"]
            if self.step:
                answer = self.writes[-1]
                assert answer["mac"] == peer["signature"](token, "response", scope["nonce"], answer["body"])
            calls = (2 if terminal_ranks else 1) + (scope["mode"] == "reclaim")
            if self.step < calls:
                self.step += 1
                req = {"id": scope["id"], "helper": scope["helper"], "mode": scope["mode"], "step": self.step}
                if terminal_ranks:
                    req.update(keepMedia=True, preserveSolver=original["preserveSolver"],
                               readbacks=original["readbacks"] if self.step == 3 else [])
                    if self.step > 1:
                        req["terminalRanks"] = True
                    if self.step == 3:
                        req["expectedPlan"] = scope["plan"]
                else:
                    req["expectedPlan"] = scope["plan"] if self.step == 2 else None
                body = json.dumps(req)
                value = {"type": "engine", "step": self.step,
                         "packet": {"body": body, "mac": peer["signature"](token, "request", scope["nonce"], body)}}
            else:
                value = {key: deepcopy(original[key]) for key in ("plan", "readbacks", "points", "scientificSha256",
                         "mediaSha256", "preserveSolver", "dependenciesSha256", "nodePackagesSha256")}
                value.update(status={"proof": "proved", "verify": "verified", "reclaim": "settled"}[scope["mode"]],
                             databaseReadOnly=scope["mode"] != "reclaim", settled=scope["mode"] == "reclaim")
                if terminal_ranks:
                    value["terminalRanks"] = True
                    if scope["mode"] != "proof":
                        value["plan"]["remainingFiles"] = 0
                if scope["mode"] == "verify":
                    value["plan"]["replayed"] = True
                value = {"type": "result", "value": value}
            return operator["encoded"](value) + b"\n"

        def wait(self, timeout):
            self.returncode = 0
            return 0

        def poll(self):
            return self.returncode

        def terminate(self):
            self.returncode = -15

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

    def path(value):
        assert value == "/opt/airfoils-pro/app/.deployment-source.json"
        return marker

    monkeypatch.setitem(host.__globals__, "DEPLOY_LOCK", str(lock))
    monkeypatch.setitem(host.__globals__, "Path", path)
    monkeypatch.setitem(host.__globals__, "containers", lambda include: deepcopy(topology))
    monkeypatch.setitem(host.__globals__, "command", command)
    monkeypatch.setattr(operator["subprocess"], "Popen", Process)

    def target(mode, proof=None):
        result = {"id": original["job"], "mode": mode, "plan": None if mode == "proof" else original["plan"]["plan"],
                  "standaloneSibling": True, "keepMedia": True, "preserveSolver": original["preserveSolver"]}
        if terminal_ranks:
            result["terminalRanks"] = True
        if proof is not None:
            result.update(standaloneRuntime=proof["standaloneRuntime"], standaloneRuntimeSha256=proof["standaloneRuntimeSha256"],
                          nativePackages=proof["nativePackages"], dependencies=proof["dependenciesSha256"],
                          nodePackages=proof["nodePackagesSha256"], media=proof["mediaSha256"], science=proof["scientificSha256"],
                          proof={"helper": proof["helperSha256"], "containers": proof["containers"],
                                 **{key: proof[key] for key in ("lockInode", "jobInode", "jobsInode", "deployLockInode")}})
        return result

    state.package, state.host, state.target = package, host, target
    return state


@pytest.mark.parametrize("closed_standalone_package", [False, True], indirect=True)
@pytest.mark.parametrize("mode", ["proof", "reclaim", "verify"])
def test_closed_standalone_host_routes_only_to_sweeper_and_reprobes_each_boundary(closed_standalone_host, mode):
    state = closed_standalone_host
    proof = state.host({**state.package, "target": state.target("proof")})
    state.native_calls.clear()
    state.probe_reads = 0
    result = state.host({**state.package, "target": state.target(mode, proof)})
    assert result["status"] == {"proof": "proved", "reclaim": "settled", "verify": "verified"}[mode]
    assert result["standaloneRuntime"] == proof["standaloneRuntime"]
    assert result["standaloneRuntimeSha256"] == proof["standaloneRuntimeSha256"]
    assert result["helperSha256"] == proof["helperSha256"]
    ranks = state.package.get("terminalRanks") is True
    assert (result.get("terminalRanks") is True) == ranks
    assert ranks or "terminalRanks" not in result
    expected_calls = (2 if ranks else 1) + (mode == "reclaim")
    assert len(state.native_calls) == expected_calls
    assert state.probe_reads >= expected_calls + 2


@pytest.mark.parametrize("closed_standalone_package", [False, True], indirect=True)
@pytest.mark.parametrize("fault", ["before-apply", "before-receipt", "proof-lock", "proof-helper", "python-dependencies"])
def test_closed_standalone_host_refuses_changed_runtime_or_substituted_proof(closed_standalone_host, fault):
    state = closed_standalone_host
    proof = state.host({**state.package, "target": state.target("proof")})
    target = state.target("reclaim", proof)
    state.native_calls.clear()
    state.probe_reads = 0
    preview_calls = 2 if state.package.get("terminalRanks") is True else 1
    if fault == "before-apply":
        state.drift_after_native = preview_calls
    elif fault == "before-receipt":
        state.drift_after_native = preview_calls + 1
    elif fault == "proof-lock":
        target["proof"]["lockInode"] = [99, 99]
    elif fault == "proof-helper":
        target["proof"]["helper"] = "0" * 64
    else:
        target["nativePackages"] = {**target["nativePackages"], "sweeper": "0" * 64}
    with pytest.raises(ValueError, match="runtime|lock changed|dependency fingerprint changed"):
        state.host({**state.package, "target": target})
    assert len(state.native_calls) == {"before-apply": preview_calls, "before-receipt": preview_calls + 1}.get(fault, 0)


@pytest.mark.parametrize("closed_standalone_package", [False, True], indirect=True)
@pytest.mark.parametrize("fault", [None, "mode", "witnessHashes", "moduleHashes", "buildHashes", "dependencyVersions",
                                   "binding-digest", "native-packages", "node-packages", "default-mode", "rank-scope"])
def test_closed_standalone_reclaim_cli_pins_receipt_and_refuses_substitution(
    closed_standalone_package, tmp_path, monkeypatch, capsys, fault
):
    from copy import deepcopy
    import sys

    operator, package, _, _ = closed_standalone_package
    terminal_ranks = package.get("terminalRanks") is True
    main = operator["main"]
    proof = deepcopy(_closed_standalone_proof(operator, package))
    if fault == "mode":
        proof.pop("standaloneSibling")
    elif fault in ("witnessHashes", "moduleHashes", "buildHashes", "dependencyVersions"):
        values = proof["standaloneRuntime"]["sources"][fault]
        values[next(iter(values))] = "999.0" if fault == "dependencyVersions" else "0" * 64
        proof["standaloneRuntimeSha256"] = operator["digest"](operator["encoded"](proof["standaloneRuntime"]))
    elif fault == "binding-digest":
        proof["standaloneRuntimeSha256"] = "0" * 64
    elif fault == "native-packages":
        proof["nativePackages"].pop("sweeper")
    elif fault == "node-packages":
        proof["nodePackagesSha256"] = "invalid"
    elif fault == "rank-scope":
        if terminal_ranks:
            proof.pop("terminalRanks")
        else:
            proof["terminalRanks"] = True
    receipt = _write_json(tmp_path / "proof.json", proof)
    calls = []

    def remote(selected_package, target):
        assert fault is None, "a substituted proof reached the remote operator"
        assert selected_package == package
        assert target["standaloneSibling"] is True
        assert target["standaloneRuntime"] == proof["standaloneRuntime"]
        assert target["standaloneRuntimeSha256"] == proof["standaloneRuntimeSha256"]
        assert target["nativePackages"] == proof["nativePackages"]
        assert target["dependencies"] == proof["dependenciesSha256"] and target["nodePackages"] == proof["nodePackagesSha256"]
        assert (target.get("terminalRanks") is True) == terminal_ranks
        assert terminal_ranks or "terminalRanks" not in target
        calls.append(target)
        plan = {**proof["plan"], **({"remainingFiles": 0} if terminal_ranks else {})}
        if target["mode"] == "reclaim":
            assert target["proof"]["helper"] == proof["helperSha256"]
            assert target["proof"]["lockInode"] == proof["lockInode"]
            return {**deepcopy(proof), "plan": plan, "status": "settled", "settled": True, "databaseReadOnly": False}
        assert target["mode"] == "verify" and target["plan"] == proof["plan"]["plan"]
        assert target["science"] == proof["scientificSha256"] and target["media"] == proof["mediaSha256"]
        return {**deepcopy(proof), "plan": {**plan, "replayed": True}, "status": "verified"}

    def source_package(selected_repo, standalone_sibling=False, terminal_ranks=False):
        assert selected_repo == Path(__file__).resolve().parents[1]
        assert standalone_sibling == (fault != "default-mode")
        assert terminal_ranks == ("--terminal-ranks" in sys.argv)
        return package

    monkeypatch.setitem(main.__globals__, "source_package", source_package)
    monkeypatch.setitem(main.__globals__, "run_remote", remote)
    args = ["hz-closed-job-maintenance.py", "reclaim", proof["job"], proof["plan"]["plan"], "--keep-media",
            "--preserve-solver", proof["preserveSolver"], "--proof-receipt", str(receipt)]
    if fault != "default-mode":
        args.append("--standalone-sibling")
    if terminal_ranks:
        args.append("--terminal-ranks")
    monkeypatch.setattr(sys, "argv", args)
    if fault:
        with pytest.raises(ValueError):
            main()
        assert not calls
    else:
        assert main() == 0 and len(calls) == 2
    output = capsys.readouterr()
    if not fault:
        assert json.loads(output.out)["after"]["status"] == "verified"


@pytest.mark.parametrize("closed_standalone_package", [False, True], indirect=True)
@pytest.mark.parametrize("status,fault", [
    *(("settled", fault) for fault in (None, "mode", "runtime", "nativePackages", "dependenciesSha256", "nodePackagesSha256",
                                       "mediaSha256", "points", "readbacks", "preservedSolver")),
    *(("already-settled", fault) for fault in (None, "mode", "runtime", "nativePackages", "dependenciesSha256", "nodePackagesSha256",
                                               "mediaSha256", "preservedSolver")),
])
def test_closed_standalone_confirmation_preserves_all_original_proof_bindings(closed_standalone_package, status, fault):
    from copy import deepcopy

    operator, package, _, _ = closed_standalone_package
    proof = _closed_standalone_proof(operator, package)
    target = {"id": proof["job"], "mode": "reclaim", "plan": proof["plan"]["plan"], "keepMedia": True,
              "preserveSolver": proof["preserveSolver"], "standaloneSibling": True,
              "standaloneRuntime": proof["standaloneRuntime"], "standaloneRuntimeSha256": proof["standaloneRuntimeSha256"],
              "nativePackages": proof["nativePackages"], "dependencies": proof["dependenciesSha256"],
              "nodePackages": proof["nodePackagesSha256"]}
    effect = {**proof, "status": "settled", "settled": True, "databaseReadOnly": False}
    if package.get("terminalRanks") is True:
        target["terminalRanks"] = True
        effect["plan"] = {**effect["plan"], "remainingFiles": 0}
    if status == "already-settled":
        effect = {key: value for key, value in effect.items() if key not in
                  ("scientificSha256", "mediaSha256", "plan", "readbacks", "points", "settled")}
        effect.update(status=status, record={"planSha256": proof["plan"]["plan"], "scientificSha256": proof["scientificSha256"],
                                            "mediaSha256": proof["mediaSha256"], "preservedSolver": proof["plan"]["preservedSolver"]})
    after = deepcopy({**proof, "status": "verified", "plan": {**proof["plan"], "replayed": True}})
    if package.get("terminalRanks") is True:
        after["plan"]["remainingFiles"] = 0
    if fault == "mode":
        after.pop("standaloneSibling")
    elif fault == "runtime":
        after["standaloneRuntime"]["probes"]["sweeper"]["lockInode"] = [99, 99]
        after["standaloneRuntimeSha256"] = operator["digest"](operator["encoded"](after["standaloneRuntime"]))
    elif fault == "nativePackages":
        after["nativePackages"]["sweeper"] = "0" * 64
    elif fault in ("dependenciesSha256", "nodePackagesSha256", "mediaSha256"):
        after[fault] = "0" * 64
    elif fault == "points":
        after["points"][0]["resultId"] = "another-evidence-generation"
    elif fault == "readbacks":
        after["readbacks"][0]["generation"] = "1"
    elif fault == "preservedSolver":
        after["plan"]["preservedSolver"]["directory"] = "cases/foil/transient_a3"

    def verify(check):
        for key in ("standaloneSibling", "standaloneRuntime", "standaloneRuntimeSha256", "nativePackages", "dependencies", "nodePackages"):
            assert check[key] == target[key]
        assert check["mode"] == "verify" and check["science"] == proof["scientificSha256"]
        assert check["media"] == proof["mediaSha256"] and check["preserveSolver"] == proof["preserveSolver"]
        assert (check.get("terminalRanks") is True) == (package.get("terminalRanks") is True)
        return after

    if fault:
        with pytest.raises(ValueError):
            operator["confirm_reclaim"](package, target, effect, verify)
    else:
        assert operator["confirm_reclaim"](package, target, effect, verify) == after


@pytest.mark.parametrize("fault", ["standalone", "keep-media", "preserve-solver", "historical", "linked",
                                  "relative-path", "unnamed-job", "missing-proof-receipt"])
def test_closed_terminal_rank_cli_refuses_incomplete_scope_before_dispatch(
    closed_standalone_package, monkeypatch, fault
):
    import sys

    operator, _, _, _ = closed_standalone_package
    main = operator["main"]
    job = "all" if fault == "unnamed-job" else "00000000-0000-4000-8000-000000000057"
    mode = "reclaim" if fault == "missing-proof-receipt" else "proof"
    args = ["hz-closed-job-maintenance.py", mode, job]
    if mode == "reclaim":
        args.append("9" * 64)
    args.append("--terminal-ranks")
    if fault != "standalone":
        args.append("--standalone-sibling")
    if fault != "keep-media":
        args.append("--keep-media")
    if fault != "preserve-solver":
        args.extend(["--preserve-solver", "cases/../transient_a2" if fault == "relative-path" else "cases/foil/transient_a2"])
    if fault == "historical":
        args.append("--historical-raw")
    if fault == "linked":
        args.extend(["--linked-continuation", "00000000-0000-4000-8000-000000000058/foil_a12"])
    monkeypatch.setitem(main.__globals__, "source_package", lambda *a, **k: {})
    monkeypatch.setitem(main.__globals__, "run_remote", lambda *a, **k: pytest.fail("invalid rank scope reached remote IO"))
    monkeypatch.setattr(sys, "argv", args)
    with pytest.raises(ValueError):
        main()


@pytest.mark.parametrize("closed_standalone_package", [False, True], indirect=True)
def test_closed_terminal_rank_package_authenticates_the_additional_native_source(closed_standalone_package):
    from copy import deepcopy

    operator, package, reads, revision = closed_standalone_package
    rank = package.get("terminalRanks") is True
    path = "scripts/deploy/hz_terminal_rank_scratch.py"
    assert ("terminalRanks" in package) == rank
    assert ("terminalRanksNative" in package["sources"]) == rank
    assert ("terminalRanksNative" in package["hashes"]) == rank
    assert ((revision, path) in reads) == rank
    original = operator["validate_sources"](package)
    changed = deepcopy(package)
    if rank:
        assert package["hashes"]["terminalRanksNative"] == hashlib.sha256(
            (Path(__file__).resolve().parents[1] / path).read_bytes()).hexdigest()
        changed["sources"]["terminalRanksNative"] += "\n# another candidate\n"
        with pytest.raises(ValueError, match="helper files differ"):
            operator["validate_sources"](changed)
        changed["hashes"]["terminalRanksNative"] = operator["digest"](changed["sources"]["terminalRanksNative"].encode())
        assert operator["validate_sources"](changed) != original
        changed.pop("terminalRanks")
    else:
        changed["terminalRanks"] = True
    with pytest.raises(ValueError, match="helper files differ"):
        operator["validate_sources"](changed)


@pytest.mark.parametrize("closed_standalone_package", [True], indirect=True)
@pytest.mark.parametrize("fault", [None, "ordinary-confirmation", "changed-plan", "remaining-files", "missing-replay", "changed-owner"])
def test_closed_terminal_rank_confirmation_keeps_exact_plan_completion_and_original_owner(closed_standalone_package, fault):
    from copy import deepcopy

    operator, package, _, _ = closed_standalone_package
    proof = _closed_standalone_proof(operator, package)
    owner = {"baseUrl": "https://terminal-fixture.invalid", "solverId": "fixture-solver", "promiseId": "fixture-promise",
             "executionId": proof["job"], "assignmentSignature": "a" * 64, "localEnvelopeSha256": "b" * 64,
             "stoppedReportSignature": "c" * 64, "receivedSequence": 1,
             "promiseState": "cancelled", "jobState": "failed", "engineState": "failed"}
    proof.update(registeredTerminalPromise=owner, registeredTerminalPromiseSha256=operator["digest"](operator["encoded"](owner)))
    target = {"id": proof["job"], "mode": "reclaim", "plan": proof["plan"]["plan"], "keepMedia": True,
              "preserveSolver": proof["preserveSolver"], "standaloneSibling": True, "terminalRanks": True,
              "standaloneRuntime": proof["standaloneRuntime"], "standaloneRuntimeSha256": proof["standaloneRuntimeSha256"],
              "nativePackages": proof["nativePackages"], "dependencies": proof["dependenciesSha256"],
              "nodePackages": proof["nodePackagesSha256"]}
    effect = {**proof, "status": "settled", "settled": True, "databaseReadOnly": False,
              "plan": {**proof["plan"], "remainingFiles": 0}}
    after = deepcopy({**proof, "status": "verified", "plan": {**proof["plan"], "remainingFiles": 0, "replayed": True}})
    if fault == "ordinary-confirmation":
        after.pop("terminalRanks")
    elif fault == "changed-plan":
        after["plan"]["plan"] = "0" * 64
    elif fault == "remaining-files":
        after["plan"]["remainingFiles"] = 1
    elif fault == "missing-replay":
        after["plan"]["replayed"] = False
    elif fault == "changed-owner":
        after["registeredTerminalPromise"]["localEnvelopeSha256"] = "d" * 64
        after["registeredTerminalPromiseSha256"] = operator["digest"](operator["encoded"](after["registeredTerminalPromise"]))

    def verify(check):
        assert check["terminalRanks"] is True and check["mode"] == "verify" and check["plan"] == target["plan"]
        assert check["terminalStop"] == proof["registeredTerminalPromiseSha256"]
        return after

    if fault:
        with pytest.raises(ValueError):
            operator["confirm_reclaim"](package, target, effect, verify)
    else:
        assert operator["confirm_reclaim"](package, target, effect, verify) == after


@pytest.fixture
def closed_terminal_rank_engine(terminal_rank_pilot, closed_standalone_package, monkeypatch):
    """Use the existing real rejected-attempt archives behind the signed CLI peer.

    Only installed-runtime discovery and object transport are fixtures. The
    unchanged ordinary helper, rank helper, HMAC, locks and receipts are real.
    """
    from contextlib import redirect_stdout
    from copy import deepcopy
    import runpy
    import sys
    from types import SimpleNamespace
    import airfoilfoam.config as config

    pilot = terminal_rank_pilot
    operator, ordinary_package, _, _ = closed_standalone_package
    repo = Path(__file__).resolve().parents[1]
    package = operator["source_package"](repo, standalone_sibling=True, terminal_ranks=True)
    peer = runpy.run_path(str(repo / "scripts/deploy/hz-closed-job-engine.py"))
    binding = _closed_standalone_proof(operator, package)["standaloneRuntime"]
    identity = {"jobsInode": peer["inode"](pilot.root.parent), "jobInode": peer["inode"](pilot.root),
                "lockInode": peer["inode"](pilot.root / ".execute.lock")}
    for probe in binding["probes"].values():
        probe.update(identity)
    runtime_sha = peer["fingerprint"](binding)
    helper_binding = {"sourceHelper": operator["validate_sources"](package), "standaloneSibling": True,
                      "standaloneRuntimeSha256": runtime_sha, "terminalRanks": True,
                      "terminalRanksNativeSha256": package["hashes"]["terminalRanksNative"]}
    scope = {"id": pilot.root.name, "nonce": "isolated-terminal-rank-operation", "keepMedia": True,
             "preserveSolver": pilot.preserve, "standaloneSibling": True, "standaloneRuntime": binding,
             **identity, **helper_binding, "helper": peer["fingerprint"](helper_binding)}
    token = "isolated-rank-sweeper-token-0123456789"
    settings = Settings(_env_file=None, data_dir=pilot.root.parent.parent,
                        control_plane_token="synthetic-test-only-isolated-rank-api-token-0123456789")
    monkeypatch.setattr(config, "get_settings", lambda: settings)
    monkeypatch.setenv("ENGINE_CONTROL_PLANE_TOKEN", token)

    def installed_runtime(runtime, job):
        assert runtime == package["standaloneRuntime"] and job == pilot.root.name
        return deepcopy(binding["probes"]["sweeper"])

    monkeypatch.setitem(peer["standalone_binding"].__globals__, "standalone_probe", installed_runtime)
    state = SimpleNamespace(pilot=pilot, peer=peer, package=package, scope=scope, settings=settings,
                            operator=operator, ordinary_package=ordinary_package, locked_steps=set(), step=None)

    def assert_locked():
        with (pilot.root / ".execute.lock").open("rb") as contender:
            with pytest.raises(BlockingIOError):
                fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)

    signature = peer["signature"]

    def signed_reply(key, kind, nonce, body):
        if kind == "response":
            assert_locked()
            state.locked_steps.add(state.step)
        return signature(key, kind, nonce, body)

    monkeypatch.setitem(peer["run_engine"].__globals__, "signature", signed_reply)

    def call(mode="proof", step=1, plan=None, *, readbacks=None, scope_updates=None, scope_drop=(),
             request_updates=None, request_drop=(), packet_token=token, boot_updates=None):
        ctx = {**deepcopy(scope), "mode": mode, "plan": plan, **(scope_updates or {})}
        for key in scope_drop:
            ctx.pop(key, None)
        request = {"id": ctx["id"], "step": step, "helper": ctx["helper"], "mode": ctx["mode"],
                   "keepMedia": True, "preserveSolver": pilot.preserve, "manifests": deepcopy(pilot.proofs)}
        if step in (2, 3):
            request["terminalRanks"] = True
        if step == 3:
            request.update(expectedPlan=plan, readbacks=[] if readbacks is None else deepcopy(readbacks))
        request.update(request_updates or {})
        for key in request_drop:
            request.pop(key, None)
        body = json.dumps(request, separators=(",", ":"))
        boot = {"scope": ctx, "packet": {"body": body, "mac": signature(packet_token, "request", ctx["nonce"], body)},
                "native": package["sources"]["native"], "nativeSha": package["hashes"]["native"],
                "standaloneRuntime": package["standaloneRuntime"]}
        if ctx.get("terminalRanks") is True:
            boot.update(terminalRanksNative=package["sources"]["terminalRanksNative"],
                        terminalRanksNativeSha=package["hashes"]["terminalRanksNative"])
        boot.update(boot_updates or {})
        output = io.StringIO()
        state.step = step
        try:
            with monkeypatch.context() as invocation, redirect_stdout(output):
                invocation.setattr(sys, "stdin", SimpleNamespace(buffer=io.BytesIO(json.dumps(boot).encode())))
                invocation.setattr(peer["signal"], "signal", lambda *_: None)
                invocation.setattr(peer["signal"], "alarm", lambda *_: 0)
                peer["main"]()
        finally:
            state.step = None
            assert all(secret not in output.getvalue() for secret in (token, settings.control_plane_token, packet_token))
        answer = json.loads(output.getvalue())
        if "refused" in answer:
            raise JobRetentionRefused(answer["refused"])
        assert answer["mac"] == signature(token, "response", ctx["nonce"], answer["body"])
        result = json.loads(answer["body"])
        assert result["id"] == ctx["id"] and result["step"] == step
        return result["result"]

    state.call, state.assert_locked = call, assert_locked
    return state


@pytest.fixture
def closed_post_close_rank_engine(terminal_rank_pilot, closed_standalone_package, monkeypatch):
    """Run the signed post-close native peer against a fully reported ordinary job."""
    from contextlib import redirect_stdout
    from copy import deepcopy
    import runpy
    import sys
    from types import SimpleNamespace
    import airfoilfoam.config as config

    pilot = terminal_rank_pilot
    operator, ordinary_package, _, _ = closed_standalone_package
    repo = Path(__file__).resolve().parents[1]
    package = operator["source_package"](repo, standalone_sibling=True, post_close_ranks=True)
    peer = runpy.run_path(str(repo / "scripts/deploy/hz-closed-job-engine.py"))
    binding = _closed_standalone_proof(operator, package)["standaloneRuntime"]
    identity = {"jobsInode": peer["inode"](pilot.root.parent), "jobInode": peer["inode"](pilot.root),
                "lockInode": peer["inode"](pilot.root / ".execute.lock")}
    for probe in binding["probes"].values():
        probe.update(identity)
    runtime_sha = peer["fingerprint"](binding)
    helper_binding = {"sourceHelper": operator["validate_sources"](package), "standaloneSibling": True,
                      "standaloneRuntimeSha256": runtime_sha, "postCloseRanks": True,
                      "ordinaryPlan": pilot.ordinary_plan,
                      "terminalRanksNativeSha256": package["hashes"]["terminalRanksNative"]}
    scope = {"id": pilot.root.name, "nonce": "isolated-post-close-rank-operation", "keepMedia": True,
             "postCloseRanks": True, "ordinaryPlan": pilot.ordinary_plan,
             "standaloneRuntime": binding, "terminalRanksNativeSha256": package["hashes"]["terminalRanksNative"],
             **identity, "sourceHelper": helper_binding["sourceHelper"], "standaloneRuntimeSha256": runtime_sha,
             "helper": peer["fingerprint"](helper_binding)}
    token = "isolated-post-close-rank-sweeper-token-0123456789"
    settings = Settings(_env_file=None, data_dir=pilot.root.parent.parent,
                        control_plane_token="isolated-post-close-api-token-0123456789")
    monkeypatch.setattr(config, "get_settings", lambda: settings)
    monkeypatch.setenv("ENGINE_CONTROL_PLANE_TOKEN", token)

    def installed_runtime(runtime, job):
        assert runtime == package["standaloneRuntime"] and job == pilot.root.name
        return deepcopy(binding["probes"]["sweeper"])

    monkeypatch.setitem(peer["standalone_binding"].__globals__, "standalone_probe", installed_runtime)
    state = SimpleNamespace(pilot=pilot, peer=peer, package=package, scope=scope, settings=settings,
                            operator=operator, ordinary_package=ordinary_package, locked_steps=set(),
                            requests=[], step=None)

    def assert_locked():
        with (pilot.root / ".execute.lock").open("rb") as contender:
            with pytest.raises(BlockingIOError):
                fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)

    signature = peer["signature"]

    def signed_reply(key, kind, nonce, body):
        if kind == "response":
            assert_locked()
            state.locked_steps.add(state.step)
        return signature(key, kind, nonce, body)

    monkeypatch.setitem(peer["run_engine"].__globals__, "signature", signed_reply)

    def call(mode="proof", step=1, plan=None, *, readbacks=None, scope_updates=None, scope_drop=(),
             request_updates=None, request_drop=(), packet_token=token, boot_updates=None):
        ctx = {**deepcopy(scope), "mode": mode, "plan": plan, **(scope_updates or {})}
        for key in scope_drop:
            ctx.pop(key, None)
        request = {"id": ctx["id"], "step": step, "helper": ctx["helper"], "mode": ctx["mode"],
                   "keepMedia": True, "manifests": deepcopy(pilot.proofs)}
        if step > 1:
            request.update(postCloseRanks=True, ordinaryPlan=pilot.ordinary_plan)
        if step == 3:
            request.update(expectedPlan=plan, readbacks=[] if readbacks is None else deepcopy(readbacks))
        request.update(request_updates or {})
        for key in request_drop:
            request.pop(key, None)
        state.requests.append(deepcopy(request))
        body = json.dumps(request, separators=(",", ":"))
        boot = {"scope": ctx, "packet": {"body": body, "mac": signature(packet_token, "request", ctx["nonce"], body)},
                "native": package["sources"]["native"], "nativeSha": package["hashes"]["native"],
                "terminalRanksNative": package["sources"]["terminalRanksNative"],
                "terminalRanksNativeSha": package["hashes"]["terminalRanksNative"],
                "standaloneRuntime": package["standaloneRuntime"]}
        boot.update(boot_updates or {})
        output = io.StringIO()
        state.step = step
        try:
            with monkeypatch.context() as invocation, redirect_stdout(output):
                invocation.setattr(sys, "stdin", SimpleNamespace(buffer=io.BytesIO(json.dumps(boot).encode())))
                invocation.setattr(peer["signal"], "signal", lambda *_: None)
                invocation.setattr(peer["signal"], "alarm", lambda *_: 0)
                peer["main"]()
        finally:
            state.step = None
            assert all(secret not in output.getvalue() for secret in (token, settings.control_plane_token, packet_token))
        answer = json.loads(output.getvalue())
        if "refused" in answer:
            raise JobRetentionRefused(answer["refused"])
        assert answer["mac"] == signature(token, "response", ctx["nonce"], answer["body"])
        result = json.loads(answer["body"])
        assert result["id"] == ctx["id"] and result["step"] == step
        return result["result"]

    state.call, state.assert_locked = call, assert_locked
    return state


@pytest.fixture
def closed_rank_node_backend(monkeypatch):
    """The operator's real Node backend, signed native peer and streamed reader.

    Only installed-runtime discovery and the local HTTP object transport are
    fixtures. No owner, file digest, restore result or native method is supplied
    by the Node driver.
    """
    from contextlib import contextmanager, redirect_stdout
    from copy import deepcopy
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import select
    import subprocess
    import sys
    import threading
    from types import SimpleNamespace

    repo = Path(__file__).resolve().parents[1]
    node = shutil.which("node")
    assert node, "The signed Node adapter acceptance path requires Node"
    objects, gets = {}, []

    class Objects(BaseHTTPRequestHandler):
        def do_GET(self):
            gets.append(self.path)
            payload = objects[self.path]
            self.send_response(200)
            self.send_header("Content-Type", "application/zstd")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *_):
            pass

    driver = r'''
import { createInterface } from "node:readline";
const { createNativeBackend } = await import(process.argv[1]);
const lines = createInterface({input:process.stdin,crlfDelay:Infinity});
const frames = lines[Symbol.asyncIterator]();
const next = async () => {
  const frame = await frames.next();
  if (frame.done || Buffer.byteLength(frame.value) > 2 * 1024 ** 2) throw Error("fixture frame ended");
  return JSON.parse(frame.value);
};
const send = value => process.stdout.write(JSON.stringify(value) + "\n");
const boot = await next();
const backend = createNativeBackend(boot.scope,boot.token,next,send,boot.runtime);
try {
  for (;;) {
    const command = await next();
    if (command.op === "stop") break;
    try {
      let value;
      if (command.op === "ordinary") {
        value = await backend.reclaimClosedProgressiveFiles(boot.scope.id,boot.manifests);
      } else if (command.op === "rank") {
        const method = boot.scope.postCloseRanks ? "reclaimClosedPostCloseRankScratch" : "reclaimClosedTerminalRankScratch";
        value = await backend[method](boot.scope.id,boot.manifests,command.plan,command.readbacks);
      } else if (command.op === "restore") {
        const signal = AbortSignal.timeout(20000);
        const response = await fetch(command.url,{redirect:"error",signal});
        try {
          value = await backend.restoreArchive(boot.scope.id,command.manifest,command.archive,response.body,signal);
        } finally {
          await response.body.cancel().catch(() => undefined);
        }
      } else throw Error("unknown fixture action");
      send({type:"reply",value});
    } catch (error) {
      send({type:"refused",reason:String(error.message)});
    }
  }
} finally { lines.close(); process.stdin.destroy(); }
'''

    @contextmanager
    def session(state, mode="proof", plan=None):
        scope = {**deepcopy(state.scope), "mode": mode, "plan": plan}
        token = os.environ["ENGINE_CONTROL_PLANE_TOKEN"]
        with subprocess.Popen([node, "--input-type=module", "-e", driver,
                               (repo / "scripts/deploy/hz-closed-job-node.mjs").as_uri()],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              env={"PATH": os.environ.get("PATH", "")}, cwd=repo, bufsize=0) as proc:
            def send(value):
                proc.stdin.write(json.dumps(value).encode() + b"\n")
                proc.stdin.flush()

            send({"scope": scope, "token": token, "manifests": state.pilot.proofs,
                  "runtime": {"python": sys.executable, "sourceRoot": str(repo / "src"),
                              "volume": str(state.pilot.root.parent.parent)}})

            def call(op, **kwargs):
                send({"op": op, **kwargs})
                while True:
                    assert select.select([proc.stdout], [], [], 25)[0], "Node adapter response timed out"
                    line = proc.stdout.readline(2 * 1024**2 + 1)
                    assert line.endswith(b"\n") and len(line) <= 2 * 1024**2
                    assert token.encode() not in line
                    frame = json.loads(line)
                    if frame["type"] != "engine":
                        if frame["type"] == "refused":
                            raise JobRetentionRefused(frame["reason"])
                        assert frame["type"] == "reply"
                        return frame["value"]
                    packet = frame["packet"]
                    request = json.loads(packet["body"])
                    assert request["step"] == frame["step"]
                    if hasattr(state, "requests"):
                        state.requests.append(deepcopy(request))
                    boot = {"scope": scope, "packet": packet,
                            "native": state.package["sources"]["native"], "nativeSha": state.package["hashes"]["native"],
                            "terminalRanksNative": state.package["sources"]["terminalRanksNative"],
                            "terminalRanksNativeSha": state.package["hashes"]["terminalRanksNative"],
                            "standaloneRuntime": state.package["standaloneRuntime"]}
                    output = io.StringIO()
                    state.step = frame["step"]
                    try:
                        with monkeypatch.context() as invocation, redirect_stdout(output):
                            invocation.setattr(sys, "stdin", SimpleNamespace(buffer=io.BytesIO(json.dumps(boot).encode())))
                            invocation.setattr(state.peer["signal"], "signal", lambda *_: None)
                            invocation.setattr(state.peer["signal"], "alarm", lambda *_: 0)
                            state.peer["main"]()
                        answer = json.loads(output.getvalue())
                    except (ValueError, JobRetentionRefused) as exc:
                        answer = {"refused": str(exc)[:350]}
                    finally:
                        state.step = None
                    assert token not in json.dumps(answer)
                    send(answer)

            try:
                yield call
            finally:
                if proc.poll() is None:
                    send({"op": "stop"})
                proc.stdin.close()
                try:
                    code = proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=10)
                    raise AssertionError("Node adapter did not release its native child")
                errors = proc.stderr.read()
                assert token.encode() not in errors
                assert code == 0, errors.decode(errors="replace")[:500]

    server = ThreadingHTTPServer(("127.0.0.1", 0), Objects)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield SimpleNamespace(session=session, objects=objects, gets=gets,
                              base=f"http://127.0.0.1:{server.server_port}")
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.mark.parametrize("terminal_rank_pilot", [{"post_close": True}], indirect=True)
def test_closed_post_close_rank_signed_protocol_replays_ordinary_then_reclaims_exact_scope(
    closed_post_close_rank_engine,
):
    state = closed_post_close_rank_engine
    pilot = state.pilot
    before = _inventory_snapshot(pilot.root)
    ordinary_markers = {name: (pilot.root / name).read_bytes() for name in
                        ("closed_progressive_duplicate_files.intent.json",
                         "closed_progressive_duplicate_files.complete.json")}
    ordinary = state.call()
    assert ordinary["replayed"] is True and ordinary["state"] == "planned"
    assert ordinary["nativeOwner"] == {
        key: [str(info.st_dev), str(info.st_ino)] for key, path in
        (("jobs", pilot.root.parent), ("job", pilot.root), ("lock", pilot.root / ".execute.lock"))
        for info in (path.lstat(),)
    }
    original_rows = json.loads(ordinary_markers["closed_progressive_duplicate_files.intent.json"])["files"]
    assert ordinary["workingFilesSha256"] == hashlib.sha256(
        json.dumps(original_rows, separators=(",", ":")).encode()
    ).hexdigest()
    assert _inventory_snapshot(pilot.root) == before
    assert state.requests[-1]["step"] == 1 and all(key not in state.requests[-1]
                                                     for key in ("postCloseRanks", "ordinaryPlan", "expectedPlan", "readbacks"))
    preview = state.call(step=2)
    assert preview["ordinaryPlanSha256"] == pilot.ordinary_plan
    assert "preservedSolver" not in preview
    assert preview["state"] == "planned" and preview["replayed"] is False
    assert state.requests[-1]["postCloseRanks"] is True and state.requests[-1]["ordinaryPlan"] == pilot.ordinary_plan
    assert "expectedPlan" not in state.requests[-1] and "readbacks" not in state.requests[-1]
    rank = preview["plan"]
    assert state.call("reclaim", 1, rank)["plan"] == ordinary["plan"]
    assert state.call("reclaim", 2, rank) == preview
    result = state.call("reclaim", 3, rank, readbacks=pilot.readbacks())
    assert result["plan"] == rank and result["state"] == "reclaimed" and result["remainingFiles"] == 0
    assert result["ordinaryPlanSha256"] == pilot.ordinary_plan and "preservedSolver" not in result
    assert all((pilot.root / name).read_bytes() == raw for name, raw in ordinary_markers.items())
    assert not any((pilot.root / name).exists() for name in pilot.selected)
    assert _inventory_snapshot(pilot.root) != before
    assert state.call("verify", 1, rank)["plan"] == ordinary["plan"]
    verified = state.call("verify", 2, rank)
    assert verified["plan"] == rank and verified["replayed"] is True and verified["remainingFiles"] == 0
    assert state.locked_steps == {1, 2, 3}


def _closed_rank_archive_remote(entry):
    proof, pointer, _, count, _ = entry
    return {"bucket": pointer.bucket, "objectKey": pointer.object_key, "generation": str(pointer.generation),
            "storedSha256": pointer.stored_sha256, "storedByteSize": pointer.stored_size,
            "tarSha256": pointer.tar_sha256, "tarByteSize": pointer.tar_size, "crc32c": pointer.crc32c,
            "zstdLevel": pointer.zstd_level, "bundledFileCount": count,
            "manifestSha256": proof["manifestSha256"], "manifestByteSize": proof["manifestByteSize"]}


def _closed_rank_node_restores(state, transport, call):
    from datetime import datetime, timezone
    from airfoilfoam.evidence_store import manifest_bundle_member_set_sha256

    reads = []
    for entry in state.pilot.archives:
        proof, _, raw, _, path = entry
        remote = _closed_rank_archive_remote(entry)
        url = "/" + proof["brokeredUploadId"]
        transport.objects[url] = path.read_bytes()
        result = call("restore", manifest=proof, archive=remote, url=transport.base + url)
        manifest = json.loads(raw)
        bundled = [m for m in manifest["files"] if m["path"].split("/", 1)[0] not in manifest.get("bundleExcludes", [])]
        sample = min(bundled, key=lambda member: (member["byteSize"], member["path"]))
        count, digest = manifest_bundle_member_set_sha256(raw)
        assert result == {"manifestSha256": proof["manifestSha256"], "memberSetSha256": digest,
                          "memberCount": count, "sample": sample}
        reads.append({"brokeredUploadId": proof["brokeredUploadId"], "generation": remote["generation"],
                      "storedSha256": remote["storedSha256"], "storedByteSize": remote["storedByteSize"],
                      "verifiedAt": datetime.now(timezone.utc).isoformat(), "restored": result})
    return reads


@pytest.mark.parametrize("terminal_rank_pilot", [{}, {"post_close": True}], indirect=True,
                         ids=["completed-sibling", "ordinary-native-restore"])
def test_closed_rank_signed_node_adapter_replays_streams_and_reclaims_only_scratch(
    terminal_rank_pilot, closed_rank_node_backend, request,
):
    from copy import deepcopy
    import stat

    pilot = terminal_rank_pilot
    state = request.getfixturevalue("closed_post_close_rank_engine" if pilot.post_close else "closed_terminal_rank_engine")
    transport = closed_rank_node_backend
    before = _inventory_snapshot(pilot.root)
    objects = deepcopy(pilot.client.objects)
    with transport.session(state) as call:
        ordinary = call("ordinary")
        assert ordinary["replayed"] is True and ordinary["plan"] == pilot.ordinary_plan
        assert ordinary["nativeOwner"] == {
            key: [str(info.st_dev), str(info.st_ino)] for key, path in
            (("jobs", pilot.root.parent), ("job", pilot.root), ("lock", pilot.root / ".execute.lock"))
            for info in (path.lstat(),)
        }
        if pilot.post_close:
            intent = json.loads((pilot.root / "closed_progressive_duplicate_files.intent.json").read_bytes())
            assert ordinary["workingFilesSha256"] == hashlib.sha256(
                json.dumps(intent["files"], separators=(",", ":")).encode()).hexdigest()
            proof_reads = _closed_rank_node_restores(state, transport, call)
        preview = call("rank")
        assert preview["workingPaths"] == sorted(pilot.selected)
        assert preview["files"] == preview["remainingFiles"] == len(pilot.selected)
    assert _inventory_snapshot(pilot.root) == before
    rank = preview["plan"]
    with transport.session(state, "reclaim", rank) as call:
        replay = call("ordinary")
        # Free-space observations are live counters, outside the immutable plan.
        assert {k: v for k, v in replay.items() if k != "allocation"} == {
            k: v for k, v in ordinary.items() if k != "allocation"}
        reads = _closed_rank_node_restores(state, transport, call) if pilot.post_close else pilot.readbacks()
        if pilot.post_close:
            assert [{k: v for k, v in row.items() if k != "verifiedAt"} for row in reads] == [
                {k: v for k, v in row.items() if k != "verifiedAt"} for row in proof_reads]
        assert call("rank") == preview
        assert _inventory_snapshot(pilot.root) == before
        result = call("rank", plan=rank, readbacks=reads)
        assert result["state"] == "reclaimed" and result["remainingFiles"] == 0
    after = _inventory_snapshot(pilot.root)
    assert set(before) - set(after) == set(pilot.selected)
    markers = (pilot.module._POST_INTENT, pilot.module._POST_DONE, pilot.module._POST_JOURNAL) if pilot.post_close else (
        pilot.module._INTENT, pilot.module._DONE, pilot.module._JOURNAL)
    assert set(after) - set(before) == set(markers)
    changed_directories = {".", *(str(Path(name).parent) for name in pilot.selected)}
    for name in set(before) & set(after):
        original, original_bytes = before[name]
        current, current_bytes = after[name]
        assert current_bytes == original_bytes, name
        if stat.S_ISDIR(original[2]) and name in changed_directories:
            assert current[:6] == original[:6], name
        else:
            assert current == original, name
    with transport.session(state, "verify", rank) as call:
        replay = call("ordinary")
        assert {k: v for k, v in replay.items() if k != "allocation"} == {
            k: v for k, v in ordinary.items() if k != "allocation"}
        if pilot.post_close:
            _closed_rank_node_restores(state, transport, call)
        verified = call("rank")
        assert verified["replayed"] is True and verified["remainingFiles"] == 0
    assert _inventory_snapshot(pilot.root) == after
    assert pilot.client.objects == objects
    assert transport.gets == (["/" + proof["brokeredUploadId"] for proof in pilot.proofs] * 3
                              if pilot.post_close else [])
    assert state.locked_steps == {1, 2, 3}


@pytest.mark.parametrize("terminal_rank_pilot", [{"post_close": True}], indirect=True)
@pytest.mark.parametrize("fault", ["lock-owner", "generation", "manifest", "member-count", "truncated",
                                   "trailing-bytes", "sample-member", "last-member"])
def test_closed_post_close_rank_node_restore_refuses_changed_identity_or_incomplete_archive(
    closed_post_close_rank_engine, closed_rank_node_backend, tmp_path, fault,
):
    from copy import deepcopy
    import google_crc32c
    from airfoilfoam.evidence_store import create_tar_zst

    state, transport = closed_post_close_rank_engine, closed_rank_node_backend
    entry = state.pilot.archives[0]
    proof, _, raw, _, path = entry
    remote = _closed_rank_archive_remote(entry)
    original_objects = deepcopy(state.pilot.client.objects)
    payload = path.read_bytes()
    if fault in ("sample-member", "last-member"):
        restored = tmp_path / "tampered-archive-payload"
        extract_verified_evidence_archive(path, restored, compression="zstd", expected_manifest=raw)
        members = json.loads(raw)["files"]
        member = min(members, key=lambda item: (item["byteSize"], item["path"])) if fault == "sample-member" else members[-1]
        target = restored / member["path"]
        original = target.read_bytes()
        target.write_bytes(bytes([original[0] ^ 1]) + original[1:])
        packed = create_tar_zst(restored, tmp_path / "tampered-archive.tar.zst", level=10)
        payload = packed.path.read_bytes()
        checksum = google_crc32c.Checksum(payload)
        # Authenticate the outer envelope so only actual manifest-member checks
        # can detect this corrupt sample/non-sample near the end of the archive.
        remote.update(storedSha256=packed.stored_sha256, storedByteSize=packed.stored_size,
                      tarSha256=packed.tar_sha256, tarByteSize=packed.tar_size,
                      crc32c=base64.b64encode(checksum.digest()).decode())
    elif fault == "generation":
        remote["generation"] = str(int(remote["generation"]) + 1)
    elif fault == "member-count":
        remote["bundledFileCount"] += 1
    elif fault == "truncated":
        payload = payload[:-19]
    elif fault == "trailing-bytes":
        payload += b"unauthenticated trailing bytes"
    url = "/" + proof["brokeredUploadId"]
    transport.objects[url] = payload
    with transport.session(state) as call:
        call("ordinary")
        if fault == "lock-owner":
            lock = state.pilot.root / ".execute.lock"
            lock.rename(lock.with_name("saved-lock"))
            _write(lock, b"different witnessed owner")
        elif fault == "manifest":
            manifest = state.pilot.root / proof["directory"] / "evidence_manifest.json"
            manifest.write_bytes(raw + b"\n")
        before = _inventory_snapshot(state.pilot.root)
        with pytest.raises(JobRetentionRefused):
            call("restore", manifest=proof, archive=remote, url=transport.base + url)
        assert _inventory_snapshot(state.pilot.root) == before
    assert state.pilot.client.objects == original_objects
    assert not (state.pilot.root / state.pilot.module._POST_INTENT).exists()


@pytest.mark.parametrize("terminal_rank_pilot", [{"post_close": True}], indirect=True)
@pytest.mark.parametrize("fault", ["ordinary-intent", "ordinary-complete", "manifest", "scientific-catalog"])
def test_closed_post_close_rank_node_replay_preserves_changed_completion_or_science(
    closed_post_close_rank_engine, closed_rank_node_backend, fault,
):
    state = closed_post_close_rank_engine
    root = state.pilot.root
    if fault == "manifest":
        path = root / state.pilot.proofs[-1]["directory"] / "evidence_manifest.json"
        path.write_bytes(path.read_bytes() + b"\n")
    else:
        filename = {"ordinary-intent": "closed_progressive_duplicate_files.intent.json",
                    "ordinary-complete": "closed_progressive_duplicate_files.complete.json",
                    "scientific-catalog": "result.json"}[fault]
        path = root / filename
        data = json.loads(path.read_bytes())
        if fault == "ordinary-intent":
            data["files"][-1][1] = "0" * 64
        elif fault == "ordinary-complete":
            data["bytes"] += 1
        else:
            data["polars"][0]["attempts"][-1]["evidence_artifacts"][0]["sha256"] = "0" * 64
        path.write_text(json.dumps(data))
    before = _inventory_snapshot(root)
    with closed_rank_node_backend.session(state) as call:
        with pytest.raises(JobRetentionRefused):
            call("ordinary")
    assert _inventory_snapshot(root) == before
    assert not (root / state.pilot.module._POST_INTENT).exists()


@pytest.mark.parametrize("terminal_rank_pilot", [{"post_close": True}], indirect=True)
@pytest.mark.parametrize("owner", ["jobs", "job", "lock"])
def test_closed_post_close_rank_native_revalidates_each_witness_before_signing(
    closed_post_close_rank_engine, monkeypatch, owner,
):
    import airfoilfoam.closed_progressive_retention as native

    state = closed_post_close_rank_engine
    original = native.reclaim_closed_progressive_files
    path = {"jobs": state.pilot.root.parent, "job": state.pilot.root,
            "lock": state.pilot.root / ".execute.lock"}[owner]

    def replace_after_replay(*args, **kwargs):
        result = original(*args, **kwargs)
        path.rename(path.with_name(path.name + ".observed-original"))
        if owner == "lock":
            path.write_bytes(b"new lock inode")
        else:
            path.mkdir()
        return result

    monkeypatch.setattr(native, "reclaim_closed_progressive_files", replace_after_replay)
    with pytest.raises(ValueError, match="native filesystem owner changed"):
        state.call()
    assert state.locked_steps == set(), "A changed owner must never receive a signed replay"


@pytest.mark.parametrize("terminal_rank_pilot", [{"post_close": True}], indirect=True)
@pytest.mark.parametrize("fault", ["crossed-token", "ordinary-helper", "runtime-signature", "native-source",
                                    "native-digest", "lock-inode", "prior-sibling", "ordinary-plan-request",
                                    "terminal-request"])
def test_closed_post_close_rank_engine_refuses_tampered_or_prior_sibling_scope(
    closed_post_close_rank_engine, fault,
):
    state = closed_post_close_rank_engine
    kwargs = {}
    if fault == "crossed-token":
        kwargs["packet_token"] = state.settings.control_plane_token
    elif fault == "ordinary-helper":
        binding = {key: state.scope[key] for key in ("sourceHelper", "standaloneRuntimeSha256")}
        kwargs["scope_updates"] = {"helper": state.peer["fingerprint"](binding)}
    elif fault == "runtime-signature":
        kwargs["scope_updates"] = {"standaloneRuntimeSha256": "0" * 64}
    elif fault == "native-source":
        kwargs["boot_updates"] = {"terminalRanksNative": state.package["sources"]["terminalRanksNative"] + "\n"}
    elif fault == "native-digest":
        kwargs["boot_updates"] = {"terminalRanksNativeSha": "0" * 64}
    elif fault == "lock-inode":
        kwargs["scope_updates"] = {"lockInode": [99, 99]}
    elif fault == "prior-sibling":
        kwargs["scope_updates"] = {"preserveSolver": "cases/foil/transient_a2"}
    elif fault == "ordinary-plan-request":
        kwargs["step"] = 2
        kwargs["request_updates"] = {"postCloseRanks": True, "ordinaryPlan": "0" * 64}
    else:
        kwargs["step"] = 2
        kwargs["request_updates"] = {"terminalRanks": True}
    before = _inventory_snapshot(state.pilot.root)
    with pytest.raises((ValueError, JobRetentionRefused)):
        state.call(**kwargs)
    assert _inventory_snapshot(state.pilot.root) == before


@pytest.mark.parametrize("terminal_rank_pilot", [{"post_close": True}], indirect=True)
@pytest.mark.parametrize("fault", ["changed-plan", "empty-readback", "partial-readback", "stale-readback"])
def test_closed_post_close_rank_apply_requires_exact_rank_and_fresh_original_readbacks(
    closed_post_close_rank_engine, fault,
):
    from datetime import datetime, timedelta, timezone

    state = closed_post_close_rank_engine
    state.call()
    preview = state.call(step=2)
    rank = preview["plan"]
    restored = state.pilot.readbacks()
    if fault == "changed-plan":
        rank = "0" * 64
    elif fault == "empty-readback":
        restored = []
    elif fault == "partial-readback":
        restored = restored[:1]
    else:
        restored[-1]["verifiedAt"] = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
    before = _inventory_snapshot(state.pilot.root)
    with pytest.raises((ValueError, JobRetentionRefused)):
        state.call("reclaim", 3, rank, readbacks=restored)
    assert _inventory_snapshot(state.pilot.root) == before


def test_closed_terminal_rank_signed_proof_reclaim_and_verification_preserve_exact_scope(closed_terminal_rank_engine):
    from copy import deepcopy

    state = closed_terminal_rank_engine
    pilot = state.pilot
    before = _inventory_snapshot(pilot.root)
    objects = deepcopy(pilot.client.objects)
    transfers = pilot.client.upload_attempts, pilot.client.downloads
    ordinary = state.call()
    assert ordinary["replayed"] is True and ordinary["state"] == "planned"
    preview = state.call(step=2)
    assert preview["plan"] != ordinary["plan"]
    assert preview["state"] == "planned" and preview["replayed"] is False
    assert preview["remainingFiles"] == preview["files"] == len(pilot.selected)
    assert preview["workingPaths"] == sorted(pilot.selected)
    assert preview["preservedSolver"] == {"directory": pilot.preserve}
    assert state.call(step=2, request_updates={"readbacks": []}) == preview
    assert _inventory_snapshot(pilot.root) == before
    assert (pilot.client.upload_attempts, pilot.client.downloads) == transfers

    # Reclaim repeats both read-only stages, then applies only the rank digest.
    rank = preview["plan"]
    assert state.call("reclaim", 1, rank)["plan"] == ordinary["plan"]
    assert state.call("reclaim", 2, rank) == preview
    restored = pilot.readbacks()
    assert len(restored) == len(pilot.proofs)
    result = state.call("reclaim", 3, rank, readbacks=restored)
    assert result["plan"] == rank and result["state"] == "reclaimed" and result["remainingFiles"] == 0
    assert result["preservedSolver"] == preview["preservedSolver"]
    _assert_terminal_rank_effect(pilot, before, pilot.selected)
    after = _inventory_snapshot(pilot.root)
    assert state.call("verify", 1, rank)["plan"] == ordinary["plan"]
    verified = state.call("verify", 2, rank)
    assert verified["plan"] == rank and verified["replayed"] is True and verified["remainingFiles"] == 0
    assert _inventory_snapshot(pilot.root) == after
    assert pilot.client.objects == objects
    assert state.locked_steps == {1, 2, 3}
    # Retrying the pinned removal also needs an exhaustive fresh object read.
    replay = state.call("reclaim", 3, rank, readbacks=pilot.readbacks())
    assert replay["plan"] == rank and replay["replayed"] is True and replay["remainingFiles"] == 0
    assert _inventory_snapshot(pilot.root) == after


@pytest.mark.parametrize("fault", ["crossed-token", "ordinary-helper", "runtime-signature", "native-source",
                                  "native-digest", "lock-inode", "lock-path", "ordinary-profile"])
def test_closed_terminal_rank_engine_refuses_crossed_identity_before_any_write(closed_terminal_rank_engine, fault):
    state = closed_terminal_rank_engine
    kwargs = {}
    if fault == "crossed-token":
        kwargs["packet_token"] = state.settings.control_plane_token
    elif fault == "ordinary-helper":
        binding = {key: state.scope[key] for key in ("sourceHelper", "standaloneSibling", "standaloneRuntimeSha256")}
        kwargs["scope_updates"] = {"helper": state.peer["fingerprint"](binding)}
    elif fault == "runtime-signature":
        kwargs["scope_updates"] = {"standaloneRuntimeSha256": "0" * 64}
    elif fault == "native-source":
        kwargs["boot_updates"] = {"terminalRanksNative": state.package["sources"]["terminalRanksNative"] + "\n"}
    elif fault == "native-digest":
        kwargs["boot_updates"] = {"terminalRanksNativeSha": "0" * 64}
    elif fault == "lock-inode":
        kwargs["scope_updates"] = {"lockInode": [99, 99]}
    elif fault == "lock-path":
        replacement = _write(state.pilot.root.parent / "replacement.lock", b"substituted lock")
        os.replace(replacement, state.pilot.root / ".execute.lock")
    else:
        binding = {"sourceHelper": state.operator["validate_sources"](state.ordinary_package),
                   "standaloneSibling": True, "standaloneRuntimeSha256": state.scope["standaloneRuntimeSha256"]}
        kwargs.update(scope_drop=("terminalRanks", "terminalRanksNativeSha256"),
                      scope_updates={**binding, "helper": state.peer["fingerprint"](binding)},
                      request_updates={"terminalRanks": True})
    before = _inventory_snapshot(state.pilot.root)
    with pytest.raises((ValueError, JobRetentionRefused)):
        state.call(**kwargs)
    assert _inventory_snapshot(state.pilot.root) == before


def test_closed_terminal_rank_engine_rejects_invalid_signed_steps(closed_terminal_rank_engine):
    state = closed_terminal_rank_engine
    preview = state.call(step=2)
    rank = preview["plan"]
    invalid = [
        {"step": step} for step in (0, 4, True, "2")
    ] + [
        {"request_updates": {"terminalRanks": True}},
        {"request_updates": {"expectedPlan": None}},
        {"step": 2, "request_updates": {"expectedPlan": None}},
        {"step": 2, "request_drop": ("terminalRanks",)},
        {"step": 2, "request_updates": {"terminalRanks": False}},
        {"step": 1, "request_updates": {"readbacks": state.pilot.readbacks()}},
        {"step": 2, "request_updates": {"readbacks": state.pilot.readbacks()}},
        {"step": 3, "plan": rank},
        {"mode": "verify", "step": 3, "plan": rank},
        {"mode": "reclaim", "step": 3, "plan": rank, "request_updates": {"expectedPlan": "0" * 64}},
        {"mode": "reclaim", "step": 3, "plan": rank, "request_drop": ("terminalRanks",)},
        {"mode": "reclaim", "step": 3, "plan": rank, "request_drop": ("expectedPlan",)},
    ]
    before = _inventory_snapshot(state.pilot.root)
    for request in invalid:
        with pytest.raises((ValueError, JobRetentionRefused)):
            state.call(**request)
        assert _inventory_snapshot(state.pilot.root) == before, request


@pytest.mark.parametrize("fault", ["ordinary-plan", "changed-plan", "empty-readback", "partial-readback", "stale-readback"])
def test_closed_terminal_rank_apply_requires_exact_rank_digest_and_fresh_exhaustive_readback(closed_terminal_rank_engine, fault):
    from datetime import datetime, timedelta, timezone

    state = closed_terminal_rank_engine
    ordinary = state.call()
    rank = state.call(step=2)["plan"]
    restored = state.pilot.readbacks()
    if fault == "ordinary-plan":
        rank = ordinary["plan"]
    elif fault == "changed-plan":
        rank = "0" * 64
    elif fault == "empty-readback":
        restored = []
    elif fault == "partial-readback":
        restored = restored[:1]
    else:
        restored[-1]["verifiedAt"] = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
    before = _inventory_snapshot(state.pilot.root)
    with pytest.raises((ValueError, JobRetentionRefused)):
        state.call("reclaim", 3, rank, readbacks=restored)
    assert _inventory_snapshot(state.pilot.root) == before


@pytest.mark.parametrize("fault", ["missing-complete", "missing-intent", "changed-complete"])
def test_closed_terminal_rank_proof_requires_intact_original_sibling_completion(closed_terminal_rank_engine, fault):
    state = closed_terminal_rank_engine
    path = state.pilot.root / ("closed_progressive_sibling_files.intent.json" if fault == "missing-intent"
                               else "closed_progressive_sibling_files.complete.json")
    if fault == "changed-complete":
        record = json.loads(path.read_bytes())
        record["plan"] = "0" * 64
        _write_json(path, record)
    else:
        path.unlink()
    before = _inventory_snapshot(state.pilot.root)
    for step in (1, 2):
        with pytest.raises((ValueError, JobRetentionRefused)):
            state.call(step=step)
        assert _inventory_snapshot(state.pilot.root) == before


@pytest.mark.parametrize("fault", ["before-apply", "missing-receipt", "changed-receipt"])
def test_closed_terminal_rank_verification_requires_exact_completed_rank_receipt(closed_terminal_rank_engine, fault):
    state = closed_terminal_rank_engine
    rank = state.call(step=2)["plan"]
    if fault != "before-apply":
        state.call("reclaim", 3, rank, readbacks=state.pilot.readbacks())
        done = state.pilot.root / state.pilot.module._DONE
        if fault == "missing-receipt":
            done.unlink()
        else:
            record = json.loads(done.read_bytes())
            record["plan"] = "0" * 64
            _write_json(done, record)
    before = _inventory_snapshot(state.pilot.root)
    with pytest.raises((OSError, ValueError, JobRetentionRefused)):
        state.call("verify", 2, rank)
    assert _inventory_snapshot(state.pilot.root) == before


def test_closed_maintenance_pins_every_engine_module_to_the_current_candidate(monkeypatch):
    import runpy

    repo = Path(__file__).resolve().parents[1]
    operator = runpy.run_path(str(repo / "scripts/deploy/hz-closed-job-maintenance.py"))
    source_package = operator["source_package"]
    revision = "f" * 40
    reads = []

    def git_source(argv):
        # Model Git's immutable reads so this also runs in sealed exports without .git.
        assert argv[:3] == ["git", "-C", str(repo)]
        if argv[3:] == ["rev-parse", "HEAD"]:
            return revision.encode()
        assert len(argv) == 5 and argv[3] == "show"
        ref, path = argv[4].split(":", 1)
        assert ref in (revision, operator["RUNTIME_BASE"])
        reads.append((ref, path))
        data = (repo / path).read_bytes()
        return data if ref == revision else b"legacy source\n" + data

    monkeypatch.setitem(source_package.__globals__, "command", git_source)
    package = source_package(repo)
    assert tuple(operator["ENGINE_MODULES"]) == _CLOSED_JOB_ENGINE_MODULES
    paths = {name: f"src/airfoilfoam/{name}.py" for name in _CLOSED_JOB_ENGINE_MODULES}
    assert package["revision"] == revision
    assert package["engineHashes"] == {
        name: hashlib.sha256((repo / path).read_bytes()).hexdigest() for name, path in paths.items()
    }
    assert {(ref, path) for ref, path in reads if path in paths.values()} == {
        (revision, path) for path in paths.values()
    }
    fingerprint = operator["validate_sources"](package)
    for name in _CLOSED_JOB_ENGINE_MODULES:
        legacy = hashlib.sha256(b"legacy source\n" + (repo / paths[name]).read_bytes()).hexdigest()
        assert operator["validate_sources"]({
            **package, "engineHashes": {**package["engineHashes"], name: legacy},
        }) != fingerprint
        incomplete = {key: value for key, value in package["engineHashes"].items() if key != name}
        with pytest.raises(ValueError, match="incomplete runtime dependency identity"):
            operator["validate_sources"]({**package, "engineHashes": incomplete})
    with pytest.raises(ValueError, match="incomplete runtime dependency identity"):
        operator["validate_sources"]({
            **package, "engineHashes": {**package["engineHashes"], "unexpected": "a" * 64},
        })


@pytest.mark.parametrize("module_name,fault", [
    (None, None),
    *((name, fault) for name in _CLOSED_JOB_ENGINE_MODULES for fault in ("missing", "no-origin", "changed")),
])
def test_closed_worker_probe_requires_every_exact_installed_engine_module(tmp_path, monkeypatch, module_name, fault):
    import importlib.util
    import runpy
    import sys
    from types import SimpleNamespace

    import airfoilfoam.config as config

    operator = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-maintenance.py"))
    files = {name: _write(tmp_path / (name + ".py"), ("current " + name).encode()) for name in _CLOSED_JOB_ENGINE_MODULES}
    hashes = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in files.items()}
    if fault == "changed":
        files[module_name].write_bytes(b"old or modified installed source")
    real_find_spec = importlib.util.find_spec
    looked_up = []
    settings_calls = []

    def installed_module(fullname):
        name = fullname.removeprefix("airfoilfoam.")
        if name not in files:
            return real_find_spec(fullname)
        looked_up.append(name)
        if name == module_name and fault == "missing":
            return None
        return SimpleNamespace(origin=None if name == module_name and fault == "no-origin" else str(files[name]))

    class ModulesVerified(Exception):
        pass

    def runtime_settings():
        settings_calls.append(True)
        # Stop at the next boundary; never inspect a real worker job or installed wheels.
        raise ModulesVerified

    monkeypatch.setattr(importlib.util, "find_spec", installed_module)
    monkeypatch.setattr(config, "get_settings", runtime_settings)
    monkeypatch.setattr(sys, "stdin", io.StringIO(operator["encoded"]({"engineHashes": hashes}).decode()))
    if fault is None:
        with pytest.raises(ModulesVerified):
            exec(operator["WORKER_PROBE"], {})
        assert looked_up == sorted(_CLOSED_JOB_ENGINE_MODULES)
        assert settings_calls == [True]
    else:
        with pytest.raises(SystemExit) as refused:
            exec(operator["WORKER_PROBE"], {})
        reason = "source mismatch" if fault == "changed" else "module missing"
        assert str(refused.value) == f"worker retention {reason}: {module_name}"
        assert settings_calls == []


def test_completed_sibling_replay_binds_both_the_original_stop_and_all_continuation_links():
    import runpy
    operator = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-maintenance.py"))
    solver, promise, job, child = [f"00000000-0000-4000-8000-{n:012d}" for n in range(1, 5)]
    witness = {"solverId":solver, "promiseId":promise, "baseUrl":"https://hub.example/api/sync/v1",
               "executionId":job, "assignmentSignature":"a"*64, "localEnvelopeSha256":"b"*64,
               "stoppedReportSignature":"c"*64, "receivedSequence":1024, "promiseState":"cancelled",
               "jobState":"cancelled", "engineState":"cancelled"}
    # canonicalAnalysisJson on the original fixed-shape witness.
    fingerprint = "c29a034fcacc42a7e6e4f17d31746d88463fe44527b29c5a3e4fb7716df60423"
    preserved = {"directory":"cases/c1/transient_a2","linkedContinuation":{"jobId":child,"caseSlug":"c1_a12",
                 "sharedFiles":2,"otherLinks":3,"pathSetSha256":"f"*64}}
    target = {"job":job,"id":job,"plan":"1"*64,"preserveSolver":preserved["directory"],
              "linkedContinuation":child+"/c1_a12","keepMedia":True}
    original = {"registeredTerminalPromise":witness,"preservedSolver":preserved,"scientificSha256":"d"*64,"mediaSha256":"e"*64}
    assert operator["terminal_stop_digest"](original) == fingerprint
    effect = {"status":"already-settled","record":original}
    def restored(check):
        assert check["terminalStop"] == fingerprint and check["linkedContinuation"] == target["linkedContinuation"]
        return {"status":"verified","databaseReadOnly":True,"plan":{"preservedSolver":preserved,"replayed":True},
                "scientificSha256":"d"*64,"mediaSha256":"e"*64,"readbacks":[{}],"points":[{}],
                "registeredTerminalPromise":dict(witness),"registeredTerminalPromiseSha256":fingerprint}
    assert operator["confirm_reclaim"]({},target,effect,restored)["status"] == "verified"
    with pytest.raises(ValueError,match="fingerprint"):
        operator["confirm_reclaim"]({},target,effect,lambda check: {**restored(check),
                                    "registeredTerminalPromise":{**witness,"receivedSequence":1023}})
    with pytest.raises(ValueError,match="unreported working source"):
        operator["confirm_reclaim"]({},target,effect,lambda check: {**restored(check),
                                    "plan":{"preservedSolver":{"directory":preserved["directory"]},"replayed":True}})


def test_closed_storage_inventory_resumes_one_pinned_job_and_preserves_refusals(tmp_path, monkeypatch):
    import runpy
    operator = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-maintenance.py"))
    run = operator["run_inventory"]
    ids = [f"00000000-0000-4000-8000-{n:012d}" for n in range(3)]
    inventory = tmp_path / "private.jsonl"
    inventory.write_text("".join(json.dumps({"id": i, "plan": "a"*64})+"\n" for i in ids))
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    state = tmp_path / "state"
    applied = set()
    calls = []
    scientific = "d"*64
    baseline={"job":ids[0],"status":"verified","databaseReadOnly":True,"helperSha256":"c"*64,
              "plan":{"replayed":True,"plan":"a"*64}, "readbacks":[{}],"dependenciesSha256":"e"*64,"nodePackagesSha256":"f"*64,"nativePackages":{"worker":"1"*64,"gateway":"2"*64},"scientificSha256":scientific,
              "containers":{s:{"image":"old"} for s in ("api","worker","sweeper")}}
    def remote(_, target):
        job, mode = target["id"], target["mode"]
        calls.append((job, mode))
        if job==ids[2] and mode=="verify" and target.get("images",{}).get("api")=="old":
            return {"status":"runtime-changed","observedImages":{s:"new" for s in baseline["containers"]}}
        if job == ids[1]:
            return {"job":job, "status":"refused","reason":"held worker execution lock"}
        allocation={"fileAllocatedBytes":8192,"netAttributedAllocatedBytes":4096}
        if mode=="reclaim" and job in applied:
            return {"status":"already-settled","record":{"scientificSha256":scientific,"allocation":allocation}}
        if mode=="reclaim":
            applied.add(job)
            if job==ids[0]:
                raise RuntimeError("response lost after commit")
        return {"job":job,"status":"settled" if mode=="reclaim" else "verified", "scientificSha256":scientific,
                "settled":mode=="reclaim","databaseReadOnly":mode=="verify","dependenciesSha256":"e"*64,"nodePackagesSha256":"f"*64,"nativePackages":{"worker":"1"*64,"gateway":"2"*64},
                "containers":{s:{"image":"new"} for s in baseline["containers"]},"plan":{"plan":"a"*64,"files":2,"bytes":5000,
                "replayed":mode=="verify"}, "allocation":allocation, "points":[{"attemptId":job}],
                "readbacks":[{"brokeredUploadId":job,"generation":"1","storedSha256":"b"*64,"storedByteSize":120}]}
    monkeypatch.setitem(run.__globals__, "run_remote", remote)
    monkeypatch.setitem(run.__globals__, "validate_sources", lambda _: "c"*64)
    with pytest.raises(RuntimeError, match="lost"):
        run({"revision":"test"},inventory,digest,state,True,baseline)
    assert run({"revision":"test"},inventory,digest,state,True,baseline)==0
    summary=json.loads((state/"status.json").read_bytes())
    assert (summary["verified"], summary["deferred"], summary["fileAllocatedBytes"], summary["netAttributedAllocatedBytes"])==(2,1,16384,8192)
    assert sum(mode=="verify" for _,mode in calls)==4
    assert sum(mode=="reclaim" and job==ids[2] for job,mode in calls)==1
    assert len(list((state/"receipts").glob("*.json")))==3
    count=len(calls)
    assert run({"revision":"test"},inventory,digest,state,True,baseline)==0 and len(calls)==count
    with pytest.raises(ValueError, match="same pinned helper"):
        run({"revision":"different"},inventory,digest,state,True,baseline)



def test_keep_media_pins_the_read_only_api_mount_without_changing_the_original_service_set(monkeypatch):
    import runpy
    module = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-maintenance.py"))
    lookup = module["containers"]
    reads = []
    writable_api = False

    def inspect(argv):
        service = argv[-1].removeprefix("hz-solver2-").removesuffix("-1")
        reads.append(service)
        rw = "false" if service == "node-api" and not writable_api else "true"
        return f"{'a'*64}|image|true|start|hz-solver2|{service}|volume|hz-solver2_results|{rw}".encode()

    monkeypatch.setitem(lookup.__globals__, "command", inspect)
    assert set(lookup()) == {"sweeper", "api", "worker"}
    assert set(lookup(True)) == {"sweeper", "api", "worker", "node-api"}
    writable_api = True
    with pytest.raises(ValueError, match="node-api container/volume"):
        lookup(True)


def test_media_queue_uses_the_same_lane_and_recovers_a_real_persisted_effect(tmp_path, monkeypatch):
    import runpy
    operator = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-media-queue.py"))
    process = operator["process"]
    job, result, attempt, img = (f"00000000-0000-4000-8000-{n:012d}" for n in range(4))
    path = "cases/point/evidence/scaled_media/p.png"
    readback = {"brokeredUploadId": "source", "generation": "1", "storedSha256": "a"*64, "storedByteSize": 123}
    plan = {"plan": "b"*64, "files": 1, "bytes": 9, "plannedAllocatedBytes": 4096,
            "workingPaths": ["cases/old/p"], "mediaFiles": [{"path": path}, {"path": "cases/point/images/p.png"}]}
    row = {"id": job, "expectedPointCount": 1, "media": [{"id": img, "attempt": attempt, "result": result, "field": "p",
           "path": f"jobs/{job}/{path}", "sha": "c"*64, "bytes": 20, "hubAttempt": attempt,
           "hubResult": result, "manifest": "d"*64}],
           "objects": [{"upload": "source", "generation": "1", "sha": "a"*64, "bytes": 123}]}
    receipt = {
        "job": job, "helperRevision": "source", "helperSha256": "helper", "dependenciesSha256": "dependencies",
        "nodePackagesSha256": "node", "nativePackages": {"worker": "worker", "gateway": "api"}, "jobsInode": [3, 4],
        "deployLockInode": [5, 6], "lockInode": [7, 8], "jobInode": [9, 10], "containers": {"api": "frozen"},
        "deployedRevision": "release", "readbacks": [readback], "points": [{"attemptId": attempt, "resultId": result,
                                                      "canonicalAttemptId": attempt, "canonicalResultId": result}],
        "scientificSha256": "science", "mediaSha256": "images", "plan": plan,
        "keptMediaRows": [{"id": img, "resultId": result, "attemptId": attempt, "field": "p",
                           "path": path, "sha256": "c"*64, "byteSize": 20, "evidenceSha256": "d"*64}],
    }
    with pytest.raises(ValueError, match="canonical point owners"):
        operator["match_roster"](row, dict(receipt, databaseReadOnly=True, status="proved", settled=False,
                                 points=[{**receipt["points"][0], "canonicalResultId": job}]))
    calls = []

    def invoke(_, mode, jid, expected=None, proof=None):
        assert jid == job
        calls.append(mode)
        if mode == "proof":
            return dict(receipt, databaseReadOnly=True, status="proved", settled=False)
        assert expected == plan["plan"]
        if mode == "reclaim":
            assert json.loads(proof.read_bytes())["plan"] == plan
            assert operator["read"](tmp_path / "pending" / (job + ".json"))["applying"]
            raise RuntimeError("lost reply after native completion")
        assert mode == "verify"
        return dict(receipt, databaseReadOnly=True, status="verified", plan={**plan, "replayed": True})

    monkeypatch.setitem(process.__globals__, "invoke", invoke)
    lock = tmp_path / "operator.lock"
    with operator["exclusive"](lock, create=True):
        with pytest.raises(BlockingIOError), operator["exclusive"](lock):
            pytest.fail("second operator acquired the active lane")
        with pytest.raises(RuntimeError, match="lost reply"):
            process(row, tmp_path, {}, receipt)
        assert process(row, tmp_path, {}, receipt) == "verified"
        assert process(row, tmp_path, {}, receipt) == "verified"
    assert calls == ["proof", "reclaim", "verify"]
    assert not list((tmp_path / "pending").glob("*.json"))
    missing = tmp_path / "prior"
    missing.mkdir()
    operator["publish"](missing / "status.json", {"phase": "attention"})
    assert not operator["predecessor_complete"]({"state": str(missing)}, [])
    operator["publish"](missing / "status.json", {"phase": "complete", "total": 1, "nextOffset": 1,
                                                   "examined": 1, "verified": 1, "deferred": 0})
    with pytest.raises(ValueError, match="missing predecessor receipts"):
        operator["predecessor_complete"]({"state": str(missing)}, [{"id": job, "plan": plan["plan"]}])


@pytest.mark.parametrize("boundary", ["clear", "original-effect", "original-uncertain", "interrupted-read-only-slot"])
def test_media_queue_runs_original_frozen_inventory_before_the_remaining_media(tmp_path, monkeypatch, boundary):
    import runpy
    module = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-media-queue.py"))
    publish, run = module["publish"], module["run"]
    state, old = tmp_path / "media", tmp_path / "original"
    state.mkdir(mode=0o700)
    old.mkdir()
    (old / "operator.lock").touch()
    lead, other, original, anchor = [f"00000000-0000-4000-8000-{n:012d}" for n in range(4)]
    original_row = {"id": original, "plan": "a"*64}
    previous, selected = tmp_path / "previous.jsonl", tmp_path / "selected.jsonl"
    previous.write_text(json.dumps(original_row)+"\n")
    selected.write_text("\n".join(json.dumps(r) for r in [{"id": lead, "measured": {"plan": "b"*64}}, {"id": other}])+"\n")
    publish(old / "manifest.json", {})
    publish(old / "status.json", {"phase": "checking"})
    proof = tmp_path / "canary.json"
    publish(proof, {"job": anchor})
    if boundary == "original-effect":
        publish(old / "pending" / "work.json", {"effect": {"settled": True}})
    if boundary == "original-uncertain":
        publish(old / "pending" / "work.json", {"startedAt": "before lost response"})
    if boundary == "interrupted-read-only-slot":
        publish(state / "named-slot.json", {"job": lead})
    sha = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
    old_config = {"repository": str(old), "state": str(old), "inventory": str(previous), "sha256": sha(previous),
                  "manifestSha256": sha(old / "manifest.json"), "runtimeProof": str(proof), "runtimeProofSha256": sha(proof)}
    config = {"state": str(state), "previous": old_config, "operator": {}, "runtimeProof": str(proof),
              "runtimeProofSha256": sha(proof), "inventory": str(selected), "sha256": sha(selected), "lead": lead}
    calls = []
    def one(row, s, installation, runtime):
        calls.append(row["id"])
        with pytest.raises(BlockingIOError), module["exclusive"](old / "operator.lock"):
            pytest.fail("media and raw inventory overlapped")
        publish(s / "receipts" / (row["id"]+".json"), {"job": row["id"], "outcome": "verified"})
        return "verified"
    def prior(argv, cwd, check):
        assert argv[1:] == ["run-inventory", str(previous), "--sha256", sha(previous), "--state", str(old),
                            "--runtime-proof", str(proof), "--apply"]
        with module["exclusive"](old / "operator.lock"):
            calls.append(original)
            (old / "pending" / "work.json").unlink(missing_ok=True)
            publish(old / "receipts" / "00000.json", {"index": 0, "target": original_row, "outcome": "verified"})
            publish(old / "status.json", {"phase": "complete", "verified": 1, "deferred": 0, "total": 1,
                                          "nextOffset": 1, "examined": 1})
    monkeypatch.setitem(run.__globals__, "process", one)
    monkeypatch.setitem(run.__globals__, "command", lambda _: ["frozen"])
    monkeypatch.setitem(run.__globals__, "anchor_read", lambda *_: {})
    monkeypatch.setattr(module["subprocess"], "run", prior)
    run(config, "contract")
    assert calls == ([lead, original, other] if boundary == "clear" else [original, lead, other])
    calls.clear()
    run(config, "contract")
    assert not calls and module["read"](state / "status.json")["verified"] == 2


def test_closed_historical_raw_reclaims_only_after_whole_job_proof_and_restores_original_urls(
    tmp_path, monkeypatch
):
    import runpy
    import threading
    from datetime import datetime, timezone
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from urllib.parse import parse_qs, urlsplit
    import google_crc32c
    from airfoilfoam import historical_raw_restore
    from airfoilfoam.api import main as api_main
    from airfoilfoam.closed_progressive_retention import reclaim_closed_progressive_files
    from airfoilfoam.evidence_store import create_tar_zst

    job = "7fd42905-29e4-44cf-b98b-3cd6588a03c3"
    token = "isolated-local-engine"
    settings = get_settings().model_copy(
        update={"data_dir": tmp_path, "control_plane_token": token, "evidence_bucket": None}
    )
    monkeypatch.setattr(api_main, "get_settings", lambda: settings)
    client = TestClient(api_main.create_app())
    root = settings.job_dir(job)
    _write(root / ".execute.lock", b"")
    _write_json(root / "status.json", {"job_id": job, "state": "cancelled"})
    sha = lambda b: hashlib.sha256(b).hexdigest()
    proofs, points, cloud, local = [], [], {}, {}
    for n in (1, 2):
        case = root / "cases" / f"c{n}"
        directory = f"cases/c{n}/a0/evidence"
        folder = root / directory
        members = {
            "openfoam/postProcessing/forceCoeffs.dat": (b"0 0.4 0.03 0\n" * 9000) + bytes([n]),
            "openfoam/postProcessing/forceCoeffs_0.dat": b"older numbered generation" + bytes([n]),
            "openfoam/postProcessing/forceCoeffs_2.dat": b"current numbered generation" + bytes([n]),
            "time_directories/1/U": (b"isolated stored field fixture\n" * 3200) + bytes([n]),
            "openfoam/logs/transient_a0/source.log": b"isolated stored log" + bytes([n]),
        }
        for name, data in members.items():
            _write(folder / name, data)
        mf = _write_json(
            folder / "evidence_manifest.json",
            {
                "casePath": str(case),
                "postPath": str(case / ("transient_a0" if n == 2 else "transient")),
                **({"methodKey": "openfoam.urans", "unsteady": False} if n == 2 else {}),
                "bundleExcludes": ["frames"],
                "files": [
                    {"path": name, "byteSize": len(data), "sha256": sha(data)}
                    for name, data in members.items()
                ],
            },
        )
        archive = folder / "engine_evidence.tar.zst"
        rec = create_tar_zst(folder, archive, level=10)
        body = archive.read_bytes()
        manifest = mf.read_bytes()
        data = {**members, "evidence_manifest.json": manifest, "engine_evidence.tar.zst": body}
        kinds = {
            "evidence_manifest.json": "manifest",
            "engine_evidence.tar.zst": "engine_bundle",
            "openfoam/postProcessing/forceCoeffs.dat": "force_coefficients",
            "openfoam/postProcessing/forceCoeffs_0.dat": "force_coefficients",
            "openfoam/postProcessing/forceCoeffs_2.dat": "force_coefficients",
            "time_directories/1/U": "field_data",
            "openfoam/logs/transient_a0/source.log": "log",
        }
        arts = [
            {"kind": kinds[name], "path": "a0/evidence/" + name, "sha256": sha(buf), "byte_size": len(buf)}
            for name, buf in data.items()
        ]
        point = {"case_slug": case.name, "evidence_artifacts": arts}
        points.append(point)
        sig = sha(json.dumps(point, sort_keys=True).encode())
        receipt = {
            "sim_job_id": job,
            "sequence": n,
            "point_content_signature": sig,
            "report_signature": sha((job + str(n)).encode()),
            "solver_id": job,
            "source_instance_id": "registered-fixture",
            "promise_id": job,
            "assignment_signature": "e" * 64,
            "stop_signature": "f" * 64,
            "stored_sha256": rec.stored_sha256,
            "stored_bytes": rec.stored_size,
            "tar_sha256": rec.tar_sha256,
            "tar_bytes": rec.tar_size,
            "manifest_sha256": sha(manifest),
            "manifest_bytes": len(manifest),
            "manifest_set_sha256": "b" * 64,
            "bundled_file_count": len(members),
            "zstd_level": 10,
            "generation": str(18446744073709551615 - n),
            "bucket": "fixture",
            "object_key": "solver-evidence/v1/sha256/" + sha(body)[:2] + "/" + sha(body) + ".tar.zst",
            "crc32c": base64.b64encode(google_crc32c.value(body).to_bytes(4, "big")).decode(),
            "verified_at": datetime.now(timezone.utc).isoformat(),
        }
        catalog = "\n".join(
            sorted(f"{kinds[k]}\tjobs/{job}/{directory}/{k}\t{len(b)}\t{sha(b)}" for k, b in data.items())
        )
        proofs.append(
            {
                "directory": directory,
                "catalogSha256": sha(catalog.encode()),
                "manifestSha256": sha(manifest),
                "manifestByteSize": len(manifest),
                "generation": receipt["generation"],
                "historicalRaw": receipt,
                **({"regime": "urans"} if n == 2 else {}),
            }
        )
        cloud[sig] = body
        local[sig] = data
    result = {"job_id": job, "state": "cancelled", "polars": [{"points": points}]}
    _write_json(root / "result.json", result)
    core = _write(root / "cases/c1/core.317", b"separate forensic scope")
    work = _write(root / "cases/c1/transient/system/controlDict", b"separate working source")
    vtk_export = _write(root / "cases/c2/transient_a0/VTK/transient_a0_0/internal.vtu", b"working VTK export")
    calls = []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            path = urlsplit(self.path)
            parts = path.path.split("/")
            sig = parts[-2]
            pin = parts[-1]
            q = parse_qs(path.query)
            receipt = next((p for p in proofs if p["historicalRaw"]["point_content_signature"] == sig), None)
            if (
                not receipt
                or pin != receipt["generation"]
                or self.headers.get("Authorization") != "Bearer " + token
                or q["directory"] != [receipt["directory"]]
            ):
                self.send_error(409)
                return
            body = cloud[sig]
            calls.append((sig, pin))
            self.send_response(200)
            self.send_header("Content-Type", "application/zstd")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Gcs-Generation", pin)
            self.send_header("X-Content-Sha256", receipt["historicalRaw"]["stored_sha256"])
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Source)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setattr(historical_raw_restore, "WORKER_GATEWAY", f"http://127.0.0.1:{server.server_port}")

    def read(proof, file="engine_evidence.tar.zst", force=False):
        hdr = (
            {
                "authorization": "Bearer " + token,
                "x-historical-raw-preflight": base64.b64encode(
                    json.dumps(
                        {"version": 1, "directory": proof["directory"], "receipt": proof["historicalRaw"]}
                    ).encode()
                ).decode(),
            }
            if force
            else {}
        )
        return client.get(f"/jobs/{job}/files/{proof['directory']}/{file}", headers=hdr)

    try:
        repo = Path(__file__).resolve().parents[1]
        peer = runpy.run_path(str(repo / "scripts/deploy/hz-closed-job-engine.py"))
        native = (repo / "src/airfoilfoam/closed_progressive_retention.py").read_text()
        scope = {
            "historicalRaw": True,
            "nonce": "historical-read-test",
            "mode": "proof",
            "id": job,
            "helper": sha(native.encode()),
            "jobsInode": peer["inode"](root.parent),
            "jobInode": peer["inode"](root),
            "lockInode": peer["inode"](root / ".execute.lock"),
        }

        def signed_request(expected=None, readbacks=()):
            mode = "proof" if expected is None else "reclaim"
            body = json.dumps(
                {
                    "id": job,
                    "historicalRaw": True,
                    "step": 1 if expected is None else 2,
                    "helper": scope["helper"],
                    "mode": mode,
                    "manifests": proofs,
                    "expectedPlan": expected,
                    "readbacks": list(readbacks),
                }
            )
            packet = {"body": body, "mac": peer["signature"](token, "request", scope["nonce"], body)}
            response = peer["run_engine"]({**scope, "mode": mode, "plan": expected}, packet, native, settings)
            assert response["mac"] == peer["signature"](token, "response", scope["nonce"], response["body"])
            return json.loads(response["body"])["result"]

        plan = signed_request()
        assert plan["files"] == 12 and all(
            not (root / p["directory"] / historical_raw_restore.MARKER).exists() for p in proofs
        )
        readbacks = []
        for p in proofs:
            c = p["historicalRaw"]
            resp = read(p, force=True)
            assert resp.status_code == 200, resp.text
            assert (
                resp.content == cloud[c["point_content_signature"]]
                and resp.headers["x-historical-raw-source"] == "registered-hub"
            )
            sample = plan["historicalSamples"][c["point_content_signature"]]
            assert sample["path"] == "openfoam/postProcessing/forceCoeffs_2.dat"
            member = read(p, sample["path"], force=True)
            assert member.status_code == 200 and member.headers["x-historical-raw-source"] == "registered-hub"
            assert member.headers["x-gcs-generation"] == resp.headers["x-gcs-generation"]
            assert (len(member.content), sha(member.content)) == (sample["byteSize"], sample["sha256"])
            readbacks.append(
                {
                    "historicalPointSignature": c["point_content_signature"],
                    "generation": resp.headers["x-gcs-generation"],
                    "verifiedMember": sample,
                    "storedSha256": sha(resp.content),
                    "storedByteSize": len(resp.content),
                    "verifiedAt": datetime.now(timezone.utc).isoformat(),
                }
            )

        def apply():
            return signed_request(plan["plan"], readbacks)

        # A genuine undeclared point, an unowned folder, or a mismatch in the last source must protect the first.
        points.append({"case_slug": "c2", "evidence_artifacts": []})
        _write_json(root / "result.json", result)
        with pytest.raises(JobRetentionRefused):
            apply()
        points.pop()
        _write_json(root / "result.json", result)
        stray = _write(root / "cases/c2/transient_a9/system/controlDict")
        with pytest.raises(JobRetentionRefused, match="unarchived case state"):
            apply()
        shutil.rmtree(stray.parent.parent)
        unknown = _write(root / "cases/c2/unmatched/evidence/evidence_manifest.json")
        with pytest.raises(JobRetentionRefused):
            apply()
        shutil.rmtree(unknown.parent)
        last = root / proofs[-1]["directory"] / "time_directories/1/U"
        original = last.read_bytes()
        last.write_bytes(b"!" + original[1:])
        with pytest.raises(JobRetentionRefused):
            apply()
        assert all((root / p["directory"] / "engine_evidence.tar.zst").exists() for p in proofs)
        last.write_bytes(original)
        with pytest.raises(JobRetentionRefused):
            reclaim_closed_progressive_files(root, proofs, plan["plan"], readbacks[:-1])
        with pytest.raises(JobRetentionRefused, match="member readback"):
            signed_request(plan["plan"], [*readbacks[:-1], {**readbacks[-1], "verifiedMember": None}])
        real_unlink = Path.unlink
        removed = []

        def fail_after_first_file(path, *args, **kwargs):
            if path in [root / p["directory"] / "engine_evidence.tar.zst" for p in proofs]:
                if removed:
                    raise OSError("fixture interrupted before second archive")
                removed.append(path)
            return real_unlink(path, *args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(Path, "unlink", fail_after_first_file)
            with pytest.raises(JobRetentionRefused, match="interrupted"):
                apply()
        assert (
            removed
            and not removed[0].exists()
            and all((root / p["directory"] / historical_raw_restore.MARKER).is_file() for p in proofs)
        )
        done = apply()
        assert done["state"] == "reclaimed" and done["allocation"]["netAttributedAllocatedBytes"] > 0
        assert (
            apply()["replayed"]
            and core.read_bytes() == b"separate forensic scope"
            and work.read_bytes() == b"separate working source"
            and vtk_export.read_bytes() == b"working VTK export"
        )
        for p in proofs:
            sig = p["historicalRaw"]["point_content_signature"]
            for name in (
                "engine_evidence.tar.zst",
                "openfoam/postProcessing/forceCoeffs.dat",
                "openfoam/postProcessing/forceCoeffs_0.dat",
                "openfoam/postProcessing/forceCoeffs_2.dat",
                "time_directories/1/U",
                "openfoam/logs/transient_a0/source.log",
            ):
                assert not (root / p["directory"] / name).exists()
                response = read(p, name)
                assert response.status_code == 200, response.text
                assert (
                    response.content == local[sig][name]
                    and response.headers["x-gcs-generation"] == p["generation"]
                )
            assert read(p, "openfoam/nonexistent").status_code == 404
            assert (root / p["directory"] / "evidence_manifest.json").read_bytes() == local[sig][
                "evidence_manifest.json"
            ]
        p = proofs[-1]
        sig = p["historicalRaw"]["point_content_signature"]
        cloud[sig] = b"X" + cloud[sig][1:]
        assert read(p).status_code != 200
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def _processor_manifest_bytes(manifest):
    return (json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")


@pytest.fixture
def processor_pilot(tmp_path, monkeypatch):
    """The local operator boundary: a locked, named job and separate private staging.

    The existing retention suite covers native evidence/closed-job preservation.
    This extends that boundary with real packing and native restoration, without
    a service, shared database, solver, cloud connection, or existing fixture edit.
    """
    import importlib.util
    from types import SimpleNamespace

    script = Path(__file__).resolve().parents[1] / "scripts/deploy/hz_processor_times.py"
    spec = importlib.util.spec_from_file_location("processor_pilot_under_test", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    # Capacity checks are deterministic; no host capacity is borrowed as proof.
    monkeypatch.setattr(module.shutil, "disk_usage", lambda _: SimpleNamespace(
        total=128 * 1024**3, free=64 * 1024**3,
    ))
    source = {
        "instanceId": "hz-solver2", "solverId": "10000000-0000-4000-8000-000000000001",
        "engineJobId": "20000000-0000-4000-8000-000000000002",
        "planSha256": hashlib.sha256(b"operator plan").hexdigest(),
        "readbackSha256": hashlib.sha256(b"operator readback").hexdigest(),
        "scientificSha256": hashlib.sha256(b"operator science").hexdigest(),
        "casePath": "cases/hz.archive-7/transient_a12",
    }
    root = tmp_path / "solved" / "jobs" / source["engineJobId"]
    case = root / source["casePath"]
    _write(root / "closed_progressive_duplicate_files.complete.json", b"prior durable receipt\n")
    _write(case.parent / "a12/evidence/evidence_manifest.json", b"canonical evidence untouched\n")
    _write(case / "system/controlDict", b"original run configuration\n")
    _write(case / "constant/polyMesh/points", b"original mesh\n")
    # Two positive old times, a latest time, and independent initial conditions.
    fields = ("rho", "p", "alphat", "omega", "T", "U", "k", "phi", "nut",
              "uniform/time", "uniform/cumulativeContErr",
              "uniform/functionObjects/functionObjectProperties")
    for time in ("0", "0.025", "1e-1", "0.3"):
        for field in ("U", "p"):
            _write(case / time / field, f"reconstructed {time} {field}\n".encode())
        for rank in range(2):
            for index, field in enumerate(fields):
                path = _write(case / f"processor{rank}" / time / field,
                              f"FoamFile\n{{format ascii; object {Path(field).name};}}\n"
                              f"// rank {rank}, time {time}\n".encode())
                os.chmod(path, 0o440 if index % 2 else 0o640)
                stamp = 1_798_000_000_123_456_789 + index + rank
                os.utime(path, ns=(stamp, stamp))
    # Retain a caller-owned lock for the entire prepare/verify test.
    lock_path = _write(root / ".execute.lock", b"existing execution lock\n")
    with lock_path.open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield module, root, source, tmp_path / "private-stage"


def _processor_source_snapshot(root):
    import stat

    snapshot = {}
    for path in [root, *sorted(root.rglob("*"))]:
        info = path.lstat()
        metadata = (info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_gid,
                    info.st_nlink, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
        content = path.read_bytes() if stat.S_ISREG(info.st_mode) else (
            os.readlink(path) if path.is_symlink() else None
        )
        snapshot[path.relative_to(root).as_posix()] = (metadata, content)
    return snapshot


def _independent_processor_manifest(source):
    """A hand-authored wire fixture: no packing implementation supplies validation input."""
    return {
        "schemaVersion": 1, "purpose": "closed-hz-processor-times", "source": dict(source),
        "latestTime": "0.3", "rankCount": 2,
        "files": [
            {"path": f"{source['casePath']}/processor{rank}/0.025/{field}", "byteSize": 5,
             "sha256": hashlib.sha256(b"field").hexdigest(), "mode": 0o640,
             "uid": os.geteuid(), "gid": os.getegid(), "mtimeNs": 1_798_000_000_123_456_789}
            for rank in range(2) for field in ("U", "p")
        ],
    }


def test_processor_pilot_native_roundtrip_restores_every_byte_and_exact_manifest_metadata(processor_pilot):
    import stat
    import zstandard
    from airfoilfoam.evidence_store import (
        inspect_tar_zst, manifest_bundle_member_set_sha256, verify_local_archive_manifest_members,
    )

    pilot, root, source, staging = processor_pilot
    case = root / source["casePath"]
    # Unselected latest fields may have metadata that the old-field archive
    # cannot represent. They stay entirely outside the partition and intact.
    os.setxattr(case / "0.3/U", "user.leave-latest-alone", b"latest metadata")
    (case / "processor1/0.3/unselected-link").symlink_to(case / "0.3/U")
    # Support the caller-supplied, already-created private empty directory too.
    staging.mkdir(mode=0o700)
    before = _processor_source_snapshot(root)
    result = pilot.prepare(root, source, staging)
    raw = (staging / "evidence_manifest.json").read_bytes()
    manifest = pilot.validate_manifest(raw, source)
    assert _processor_manifest_bytes(manifest) == raw
    assert set(manifest) == {"schemaVersion", "purpose", "source", "latestTime", "rankCount", "files"}
    assert manifest["latestTime"] == result["latestTime"] == "0.3"
    assert manifest["rankCount"] == result["rankCount"] == 2
    assert result["fileCount"] == len(manifest["files"]) == 48
    assert (staging / "payload/evidence_manifest.json").read_bytes() == raw
    assert set(path.name for path in staging.iterdir()) == {
        "payload", "processor.tar.zst", "evidence_manifest.json",
    }
    assert result["manifest"] == {
        "path": "evidence_manifest.json", "sha256": hashlib.sha256(raw).hexdigest(),
        "byteSize": len(raw), "closedMemberCount": 49,
        "closedMemberSetSha256": manifest_bundle_member_set_sha256(raw)[1],
    }
    record, count = verify_local_archive_manifest_members(
        staging / "processor.tar.zst", expected_manifest=raw, level=10,
    )
    assert count == 48 and inspect_tar_zst(staging / "processor.tar.zst") == record
    assert result["archive"] == {
        "path": "processor.tar.zst", "sha256": record.stored_sha256,
        "byteSize": record.stored_size, "tarSha256": record.tar_sha256,
        "tarByteSize": record.tar_size, "zstdLevel": 10,
    }
    assert hashlib.sha256((staging / "processor.tar.zst").read_bytes()).hexdigest() == record.stored_sha256
    restored = staging / "native-restored"
    assert extract_verified_evidence_archive(
        staging / "processor.tar.zst", restored, compression="zstd", expected_manifest=raw,
    ) == 48
    assert (restored / "evidence_manifest.json").read_bytes() == raw
    rows = {row["path"]: row for row in manifest["files"]}
    assert set(rows) == {
        f"{source['casePath']}/processor{rank}/{time}/{field}"
        for rank in range(2) for time in ("0.025", "1e-1")
        for field in ("rho", "p", "alphat", "omega", "T", "U", "k", "phi", "nut",
                      "uniform/time", "uniform/cumulativeContErr",
                      "uniform/functionObjects/functionObjectProperties")
    }
    assert result["uncompressedByteSize"] == sum(row["byteSize"] for row in rows.values())
    assert {p.relative_to(restored).as_posix() for p in restored.rglob("*") if p.is_file()} == {
        "evidence_manifest.json", *rows,
    }
    # Check native tar metadata too; exact nanoseconds are recovered from the
    # manifest because the existing tar writer uses floating-point seconds.
    with (staging / "processor.tar.zst").open("rb") as compressed:
        with zstandard.ZstdDecompressor().stream_reader(compressed) as stream:
            with tarfile.open(fileobj=stream, mode="r|") as archive:
                for member in archive:
                    if member.name in rows:
                        row = rows[member.name]
                        assert (member.mode, member.uid, member.gid, member.size) == (
                            row["mode"], row["uid"], row["gid"], row["byteSize"],
                        )
    for row in rows.values():
        relative = row["path"]
        assert "/0.3/" not in relative and "/0/" not in relative
        original, mirror, restored_file = root / relative, staging / "payload" / relative, restored / relative
        assert original.read_bytes() == mirror.read_bytes() == restored_file.read_bytes()
        assert hashlib.sha256(restored_file.read_bytes()).hexdigest() == row["sha256"]
        metadata = mirror.stat()
        assert (stat.S_IMODE(metadata.st_mode), metadata.st_uid, metadata.st_gid, metadata.st_mtime_ns) == (
            row["mode"], row["uid"], row["gid"], row["mtimeNs"],
        )
        os.chmod(restored_file, row["mode"])
        os.utime(restored_file, ns=(row["mtimeNs"], row["mtimeNs"]))
        metadata = restored_file.stat()
        assert (stat.S_IMODE(metadata.st_mode), metadata.st_uid, metadata.st_gid, metadata.st_mtime_ns) == (
            row["mode"], row["uid"], row["gid"], row["mtimeNs"],
        )
    assert _processor_source_snapshot(root) == before
    assert os.getxattr(case / "0.3/U", "user.leave-latest-alone") == b"latest metadata"
    assert json.loads(json.dumps(result)) == result
    # A previous archive/receipt cannot be overwritten by replaying prepare.
    prior = (staging / "processor.tar.zst").read_bytes()
    with pytest.raises(ValueError, match="empty"):
        pilot.prepare(root, source, staging)
    assert (staging / "processor.tar.zst").read_bytes() == prior
    assert _processor_source_snapshot(root) == before


@pytest.mark.parametrize("fault", [
    "rank-hole", "rank-alias", "single-rank", "too-many-ranks", "missing-old-time",
    "newer-rank-time", "missing-combined-time", "combined-time-alias", "rank-time-alias",
    "missing-old-p", "empty-old-times", "missing-latest-root-U", "missing-latest-rank-p", "unknown-field",
    "unknown-uniform", "unknown-directory", "symlink-field", "hardlink-field",
    "fifo-field", "symlink-uniform", "symlink-rank", "xattr-field",
])
def test_processor_pilot_refuses_incomplete_or_unrepresentable_source_without_output(
    processor_pilot, tmp_path, fault,
):
    pilot, root, source, staging = processor_pilot
    case = root / source["casePath"]
    field = case / "processor0/0.025/U"
    if fault == "rank-hole":
        (case / "processor1").rename(case / "processor2")
    elif fault == "rank-alias":
        (case / "processor1").rename(case / "processor01")
    elif fault == "single-rank":
        shutil.rmtree(case / "processor1")
    elif fault == "too-many-ranks":
        for index in range(2, 17):
            (case / f"processor{index}").mkdir()
    elif fault == "missing-old-time":
        shutil.rmtree(case / "processor1/1e-1")
    elif fault == "newer-rank-time":
        _write(case / "processor1/0.4/U")
        _write(case / "processor1/0.4/p")
    elif fault == "missing-combined-time":
        shutil.rmtree(case / "1e-1")
    elif fault == "combined-time-alias":
        (case / "0.100").mkdir()
    elif fault == "rank-time-alias":
        (case / "processor1/1e-1").rename(case / "processor1/0.10")
    elif fault == "missing-old-p":
        (case / "processor1/0.025/p").unlink()
    elif fault == "empty-old-times":
        for rank in range(2):
            empty = case / f"processor{rank}/0.025"
            shutil.rmtree(empty)
            empty.mkdir()
    elif fault == "missing-latest-root-U":
        (case / "0.3/U").unlink()
    elif fault == "missing-latest-rank-p":
        (case / "processor1/0.3/p").unlink()
    elif fault == "unknown-field":
        _write(case / "processor1/0.025/U.gz")
    elif fault == "unknown-uniform":
        _write(case / "processor1/0.025/uniform/privateState")
    elif fault == "unknown-directory":
        (case / "processor1/0.025/extra").mkdir()
    elif fault in {"symlink-field", "hardlink-field", "fifo-field"}:
        field.unlink()
        if fault == "symlink-field":
            field.symlink_to(case / "0.025/U")
        elif fault == "hardlink-field":
            os.link(case / "0.025/U", field)
        else:
            os.mkfifo(field)
    elif fault == "symlink-uniform":
        uniform = case / "processor0/0.025/uniform"
        uniform.rename(tmp_path / "unselected-uniform")
        uniform.symlink_to(tmp_path / "unselected-uniform", target_is_directory=True)
    elif fault == "symlink-rank":
        (case / "processor1").rename(tmp_path / "unselected-rank")
        (case / "processor1").symlink_to(tmp_path / "unselected-rank", target_is_directory=True)
    else:
        field.chmod(0o640)
        os.setxattr(field, "user.processor-pilot", b"not representable")
    before = _processor_source_snapshot(root)
    with pytest.raises((ValueError, OSError)):
        pilot.prepare(root, source, staging)
    assert not staging.exists()
    assert _processor_source_snapshot(root) == before
    if fault == "xattr-field":
        assert os.getxattr(field, "user.processor-pilot") == b"not representable"


@pytest.mark.parametrize("fault", ["inside-case", "inside-data", "nonempty", "public", "symlink", "wrong-job"])
def test_processor_pilot_requires_a_new_private_stage_outside_solved_data(processor_pilot, tmp_path, fault):
    pilot, root, source, staging = processor_pilot
    if fault == "inside-case":
        staging = root / source["casePath"] / "stage"
    elif fault == "inside-data":
        staging = root.parent.parent / "private-stage"
    elif fault == "nonempty":
        _write(staging / "prior-receipt.json", b"never overwrite this\n")
        staging.chmod(0o700)
    elif fault == "public":
        staging.mkdir(mode=0o755)
        staging.chmod(0o755)
    elif fault == "symlink":
        actual = tmp_path / "other-private"
        actual.mkdir(mode=0o700)
        staging.symlink_to(actual, target_is_directory=True)
    else:
        source = {**source, "engineJobId": "30000000-0000-4000-8000-000000000003"}
    before = _processor_source_snapshot(root)
    with pytest.raises((ValueError, OSError)):
        pilot.prepare(root, source, staging)
    assert _processor_source_snapshot(root) == before
    if fault == "nonempty":
        assert (staging / "prior-receipt.json").read_bytes() == b"never overwrite this\n"
        assert list(staging.iterdir()) == [staging / "prior-receipt.json"]


@pytest.mark.parametrize("fault", ["disk", "disk-during-copy", "files", "bytes"])
def test_processor_pilot_preflights_capacity_and_payload_caps(processor_pilot, monkeypatch, fault):
    from types import SimpleNamespace

    pilot, root, source, staging = processor_pilot
    before = _processor_source_snapshot(root)
    if fault == "disk":
        monkeypatch.setattr(pilot.shutil, "disk_usage", lambda _: SimpleNamespace(total=128 * 1024**3, free=1024))
    elif fault == "disk-during-copy":
        calls = 0

        def diminishing_capacity(_):
            nonlocal calls
            calls += 1
            return SimpleNamespace(total=128 * 1024**3, free=64 * 1024**3 if calls == 1 else 1024)

        monkeypatch.setattr(pilot.shutil, "disk_usage", diminishing_capacity)
    elif fault == "files":
        monkeypatch.setattr(pilot, "MAX_FILES", 4)
    else:
        monkeypatch.setattr(pilot, "MAX_CASE_BYTES", 4)
    with pytest.raises(ValueError, match="headroom|count|bound"):
        pilot.prepare(root, source, staging)
    if fault != "disk-during-copy":
        assert not staging.exists() or not list(staging.iterdir())
    assert not (staging / "processor.tar.zst").exists()
    assert _processor_source_snapshot(root) == before


@pytest.mark.parametrize("fault", [
    "archive-corruption", "archive-truncation", "changed-source", "replaced-source",
    "archive-symlink", "archive-hardlink", "latest-root", "latest-rank", "new-time",
    "staged-payload", "staged-inode", "staged-metadata", "sidecar", "source-directory",
])
def test_processor_pilot_rechecks_native_archive_source_identity_and_mirror_after_packing(
    processor_pilot, monkeypatch, fault,
):
    from airfoilfoam import evidence_store

    pilot, root, source, staging = processor_pilot
    real_create = evidence_store.create_tar_zst
    before = _processor_source_snapshot(root)
    victim = root / source["casePath"] / "processor0/0.025/U"
    affected = set()
    injected = None

    def alter_after_pack(payload, archive, **kwargs):
        nonlocal injected
        record = real_create(payload, archive, **kwargs)
        if fault == "archive-corruption":
            data = archive.read_bytes()
            archive.write_bytes(b"!" + data[1:])
        elif fault == "archive-truncation":
            archive.write_bytes(archive.read_bytes()[:-17])
        elif fault in {"archive-symlink", "archive-hardlink"}:
            alias = staging / "alias.tar.zst"
            if fault == "archive-symlink":
                archive.rename(alias)
                archive.symlink_to(alias)
            else:
                os.link(archive, alias)
        elif fault in {"changed-source", "replaced-source", "latest-root", "latest-rank"}:
            selected = victim
            if fault == "latest-root":
                selected = root / source["casePath"] / "0.3/U"
            elif fault == "latest-rank":
                selected = root / source["casePath"] / "processor1/0.3/p"
            if fault == "replaced-source":
                info, data = selected.stat(), selected.read_bytes()
                selected.unlink()
                selected.write_bytes(data)
                selected.chmod(info.st_mode & 0o7777)
                os.utime(selected, ns=(info.st_atime_ns, info.st_mtime_ns))
                affected.add(selected.parent.relative_to(root).as_posix())
            else:
                selected.chmod(0o640)
                selected.write_bytes(b"changed while locked -- must refuse\n")
            affected.add(selected.relative_to(root).as_posix())
        elif fault == "new-time":
            _write(root / source["casePath"] / "processor0/0.4/U")
            affected.add((Path(source["casePath"]) / "processor0").as_posix())
        elif fault in {"staged-payload", "staged-inode", "staged-metadata"}:
            staged = payload / victim.relative_to(root)
            if fault == "staged-inode":
                info, data = staged.stat(), staged.read_bytes()
                staged.unlink()
                staged.write_bytes(data)
                staged.chmod(info.st_mode & 0o7777)
                os.utime(staged, ns=(info.st_atime_ns, info.st_mtime_ns))
            else:
                staged.chmod(0o640)
                if fault == "staged-payload":
                    staged.write_bytes(b"changed mirror\n")
        elif fault == "sidecar":
            (staging / "evidence_manifest.json").write_bytes(b"{}\n")
        else:
            folder = victim.parent
            folder.rename(folder.with_name("moved-old-time"))
            folder.symlink_to(folder.with_name("moved-old-time"), target_is_directory=True)
            affected.add(folder.parent.relative_to(root).as_posix())
        injected = _processor_source_snapshot(root)
        return record

    monkeypatch.setattr(evidence_store, "create_tar_zst", alter_after_pack)
    with pytest.raises((ValueError, OSError, evidence_store.EvidenceStoreError)):
        pilot.prepare(root, source, staging)
    assert (staging / "processor.tar.zst").exists()
    assert (root / "closed_progressive_duplicate_files.complete.json").read_bytes() == b"prior durable receipt\n"
    after = _processor_source_snapshot(root)
    assert after == injected
    for name, value in before.items():
        if name not in affected and not (fault == "source-directory" and name.startswith(
            victim.parent.relative_to(root).as_posix() + "/"
        )) and not (fault == "source-directory" and name == victim.parent.relative_to(root).as_posix()):
            assert after[name] == value, name


def test_processor_pilot_detects_source_write_during_its_initial_read(processor_pilot, monkeypatch):
    pilot, root, source, staging = processor_pilot
    target = root / source["casePath"] / "processor0/0.025/U"
    inode = target.stat().st_ino
    real_read = pilot.os.read
    changed = False

    def change_during_read(descriptor, size):
        nonlocal changed
        chunk = real_read(descriptor, size)
        if not changed and chunk and os.fstat(descriptor).st_ino == inode:
            changed = True
            target.chmod(0o640)
            target.write_bytes(b"different source generation\n")
        return chunk

    monkeypatch.setattr(pilot.os, "read", change_during_read)
    with pytest.raises(ValueError, match="changed|grew"):
        pilot.prepare(root, source, staging)
    assert changed and not staging.exists()
    assert target.read_bytes() == b"different source generation\n"


def test_processor_manifest_accepts_scientific_times_all_allowed_fields_and_exact_caps(processor_pilot):
    pilot, _, source, _ = processor_pilot
    manifest = _independent_processor_manifest(source)
    assert pilot.validate_manifest(_processor_manifest_bytes(manifest), source) == manifest
    # Decimal comparison, independent of binary float rounding.
    manifest["latestTime"] = "0.1000000000000000000000000000001"
    manifest["rankCount"] = 16
    template = manifest["files"][0]
    manifest["files"] = sorted([
        {**template, "path": f"{source['casePath']}/processor{rank}/1e-1/{field}"}
        for rank in range(16)
        for field in ("rho", "p", "alphat", "omega", "T", "U", "k", "phi", "nut",
                      "uniform/time", "uniform/cumulativeContErr",
                      "uniform/functionObjects/functionObjectProperties")
    ], key=lambda row: row["path"])
    manifest["files"][0]["byteSize"] = 12 * 1024**3 - 5 * (len(manifest["files"]) - 1)
    assert pilot.validate_manifest(_processor_manifest_bytes(manifest), source) == manifest
    assert pilot.MAX_FILES == 50_000 and pilot.MAX_CASE_BYTES == 12 * 1024**3


@pytest.mark.parametrize("fault", [
    "extra-top-key", "wrong-purpose", "schema-bool", "rank-bool", "rank-one", "rank-seventeen",
    "source-extra-key", "source-mismatch", "source-uuid", "source-path", "source-instance",
    "source-sha", "source-null", "reversed", "duplicate-file", "missing-p", "missing-rank",
    "extra-time-one-rank", "rank-hole", "rank-alias", "time-alias", "time-zero", "time-latest",
    "time-newer", "time-negative", "time-nan", "time-leading-zero", "absolute-path", "parent-path",
    "backslash-path", "unknown-field", "field-alias", "unknown-uniform", "extra-file-key",
    "size-negative", "size-bool", "size-float", "size-total-cap", "size-case-cap",
    "mode-bool", "mode-type-bits", "uid-negative", "gid-bool", "mtime-float", "file-sha",
    "latest-zero", "latest-float", "latest-nan", "empty-files", "not-object", "files-object", "file-count-cap",
])
def test_processor_manifest_rejects_noncanonical_scope_unsafe_members_and_incomplete_proof(processor_pilot, fault):
    pilot, _, source, _ = processor_pilot
    manifest = _independent_processor_manifest(source)
    first = manifest["files"][0]
    if fault == "extra-top-key":
        manifest["estimated"] = True
    elif fault == "wrong-purpose":
        manifest["purpose"] = "canonical-cfd-evidence"
    elif fault == "schema-bool":
        manifest["schemaVersion"] = True
    elif fault in {"rank-bool", "rank-one", "rank-seventeen"}:
        manifest["rankCount"] = {"rank-bool": True, "rank-one": 1, "rank-seventeen": 17}[fault]
    elif fault.startswith("source-"):
        key, value = {
            "source-extra-key": ("jobName", "untrusted"),
            "source-mismatch": ("planSha256", "f" * 64),
            "source-uuid": ("solverId", "not-a-uuid"),
            "source-path": ("casePath", "cases/../transient_a12"),
            "source-instance": ("instanceId", "hz/solver"),
            "source-sha": ("readbackSha256", "A" * 64),
            "source-null": ("scientificSha256", None),
        }[fault]
        manifest["source"][key] = value
    elif fault == "reversed":
        manifest["files"].reverse()
    elif fault == "duplicate-file":
        manifest["files"].insert(0, dict(first))
    elif fault == "missing-p":
        manifest["files"].pop()
    elif fault == "missing-rank":
        manifest["files"] = manifest["files"][:2]
    elif fault == "extra-time-one-rank":
        manifest["files"].extend({**row, "path": row["path"].replace("/0.025/", "/0.1/")}
                                 for row in list(manifest["files"][:2]))
        manifest["files"].sort(key=lambda row: row["path"])
    elif fault == "rank-hole":
        first["path"] = first["path"].replace("processor0", "processor2")
    elif fault == "rank-alias":
        first["path"] = first["path"].replace("processor0", "processor00")
    elif fault == "time-alias":
        first["path"] = first["path"].replace("/0.025/", "/0.0250/")
    elif fault.startswith("time-"):
        value = {"time-zero": "0", "time-latest": "0.3", "time-newer": "0.4",
                 "time-negative": "-1", "time-nan": "NaN", "time-leading-zero": "00.025"}[fault]
        first["path"] = first["path"].replace("/0.025/", f"/{value}/")
    elif fault == "absolute-path":
        first["path"] = "/" + first["path"]
    elif fault == "parent-path":
        first["path"] = first["path"].replace("/U", "/../U")
    elif fault == "backslash-path":
        first["path"] = first["path"].replace("/U", "\\U")
    elif fault in {"unknown-field", "field-alias", "unknown-uniform"}:
        first["path"] += {"unknown-field": "-extra", "field-alias": ".gz", "unknown-uniform": "/uniform/private"}[fault]
    elif fault == "extra-file-key":
        first["inode"] = 42
    elif fault in {"size-negative", "size-bool", "size-float", "size-total-cap", "size-case-cap"}:
        first["byteSize"] = {"size-negative": -1, "size-bool": True, "size-float": 5.0,
                             "size-total-cap": 12 * 1024**3, "size-case-cap": 12 * 1024**3 + 1}[fault]
    elif fault == "mode-bool":
        first["mode"] = True
    elif fault == "mode-type-bits":
        first["mode"] = 0o100640
    elif fault == "uid-negative":
        first["uid"] = -1
    elif fault == "gid-bool":
        first["gid"] = False
    elif fault == "mtime-float":
        first["mtimeNs"] = 1.5
    elif fault == "file-sha":
        first["sha256"] = "A" * 64
    elif fault.startswith("latest-"):
        manifest["latestTime"] = {"latest-zero": "0", "latest-float": 0.3, "latest-nan": "NaN"}[fault]
    elif fault == "empty-files":
        manifest["files"] = []
    elif fault == "not-object":
        manifest = []
    elif fault == "file-count-cap":
        manifest["files"] = [first] * 50_001
    else:
        manifest["files"] = {}
    with pytest.raises(ValueError):
        pilot.validate_manifest(_processor_manifest_bytes(manifest), source)


@pytest.mark.parametrize("encoding", ["pretty", "no-newline", "two-newlines", "duplicate-key", "nonfinite", "bad-utf8"])
def test_processor_manifest_requires_exact_canonical_utf8_json(processor_pilot, encoding):
    pilot, _, source, _ = processor_pilot
    manifest = _independent_processor_manifest(source)
    raw = _processor_manifest_bytes(manifest)
    if encoding == "pretty":
        raw = (json.dumps(manifest, indent=2) + "\n").encode()
    elif encoding == "no-newline":
        raw = raw[:-1]
    elif encoding == "two-newlines":
        raw += b"\n"
    elif encoding == "duplicate-key":
        raw = raw.replace(b'"schemaVersion":1', b'"schemaVersion":1,"schemaVersion":1')
    elif encoding == "nonfinite":
        raw = raw.replace(b'"rankCount":2', b'"rankCount":NaN')
    else:
        raw = b"\xff" + raw
    with pytest.raises(ValueError):
        pilot.validate_manifest(raw, source)


@pytest.mark.parametrize("fault", [None, "material-pass", "material-direct", "settled-urans",
    "wrong-angle", "wrong-case", "wrong-post", "wrong-job", "excluded", "nested-member", "aliased-member",
    "other-solver", "wrong-classification", "wrong-pass", "wrong-event", "wrong-method",
    "wrong-material-name", "wrong-direct-material-name", "uppercase-material-name", "changed-log", "changed-material", "size", "symlink"])
def test_worker_retirement_log_ownership_uses_exact_restored_angle_and_content(tmp_path, fault):
    """Catalog edge cases supplement the real DB/HTTP/archive retirement journey.

    Exercise the physical scanner, not just a mapping's return value. The
    integration fixture verifies whole archives before supplying this catalog;
    here immutable catalogs vary so no issued receipt has to be rewritten.
    """
    import airfoilfoam.worker_retirement as retirement

    job = "51a633fb-a503-4ead-a1ee-136963c4a59e"
    root = tmp_path / "jobs" / job
    case = root / "cases/foil"
    post = case / "transient_a13"
    raw = b"Time = 0.01\nattempt to use janafThermo out of temperature range; T = 92.4\n"
    digest = hashlib.sha256(raw).hexdigest()
    material = fault in {"material-pass", "material-direct", "wrong-classification", "wrong-pass", "wrong-event",
                         "wrong-material-name", "wrong-direct-material-name", "uppercase-material-name", "changed-material"}
    name = "log.material-domain-" + digest if material else "log.pimpleFoam"
    member = "openfoam/transient/numerical_recovery/v14/event_001/pass_1_material_domain/log.pimpleFoam" if material else (
        "openfoam/logs/transient_a13/log.pimpleFoam")
    if fault == "material-direct":
        member = "openfoam/logs/transient_a13/" + name
    if fault == "wrong-angle":
        member = member.replace("transient_a13", "transient_a12")
    if fault == "nested-member":
        member = member.replace("/log.pimpleFoam", "/nested/log.pimpleFoam")
    if fault == "aliased-member":
        member = member.replace("/log.pimpleFoam", "/./log.pimpleFoam")
    if fault == "other-solver":
        name, member = "log.rhoPimpleFoam", member.replace("log.pimpleFoam", "log.rhoPimpleFoam")
    if fault == "wrong-classification":
        member = member.replace("pass_1_material_domain", "pass_1_numerical")
    if fault == "wrong-pass":
        member = member.replace("pass_1_", "pass_2_")
    if fault == "wrong-event":
        member = member.replace("event_001", "event_0001")
    if fault == "wrong-material-name":
        name = "log.material-domain-" + "0" * 64
    if fault == "wrong-direct-material-name":
        name = "log.material-domain-" + "0" * 64
        member = "openfoam/logs/transient_a13/" + name
    if fault == "uppercase-material-name":
        name = "log.material-domain-" + digest.upper()
    live_post = root / "cases/other/transient_a13" if fault == "wrong-case" else post
    live = _write(live_post / name, raw)
    manifest = {"methodKey": "openfoam.urans", "unsteady": fault != "settled-urans",
                "casePath": str(case), "postPath": str(post),
                "files": [{"path": member, "byteSize": len(raw), "sha256": digest}]}
    if fault == "wrong-post":
        manifest["postPath"] = str(case / "transient_a12")
    if fault == "wrong-job":
        manifest["postPath"] = str(post).replace(job, "b" * 36)
    if fault == "wrong-method":
        manifest["methodKey"] = "openfoam.rans"
    if fault == "excluded":
        manifest["bundleExcludes"] = ["openfoam"]
    if fault in {"changed-log", "changed-material"}:
        live.write_bytes(b"x" * len(raw))
    if fault == "size":
        live.write_bytes(raw + b"x")
    if fault == "symlink":
        live.unlink()
        target = _write(tmp_path / "retained-other-job-log", raw)
        live.symlink_to(target)
    before = _retention_snapshot(root)

    def scan():
        copies = retirement._archived_working_logs(job, "cases/foil/a13/evidence", manifest)
        return retirement._entries(root, copies=copies)

    if fault in {None, "material-pass", "material-direct", "settled-urans"}:
        _, files, allocated = scan()
        assert files == 1 and allocated > 0
    else:
        with pytest.raises(JobRetentionRefused):
            scan()
    assert _retention_snapshot(root) == before
    assert live.read_bytes() == (b"x" * len(raw) if fault in {"changed-log", "changed-material"}
                                 else raw + b"x" if fault == "size" else raw)


@pytest.mark.parametrize("fault", [None, "wrong-angle", "excluded", "changed", "missing", "unknown"])
def test_worker_retirement_archived_material_domain_diagnostic_is_exact_and_required(tmp_path, fault):
    import airfoilfoam.worker_retirement as retirement

    job = "51a633fb-a503-4ead-a1ee-136963c4a59e"
    root = tmp_path / "jobs" / job
    case = root / "cases/foil"
    post = case / "transient_a13"
    stdout = "Time = 0.01\nattempt to use janafThermo<EquationOfState> out of temperature range 100 -> 2000; T = 92.4\n"
    failure = material_domain_failure(post, RunResult("pimpleFoam", 1, stdout))
    assert failure is not None
    diagnostic = post / "material-domain-diagnostic.json"
    log = post / json.loads(diagnostic.read_text())["solver_log"]
    log_member = f"openfoam/logs/{post.name}/{log.name}"
    diagnostic_member = f"openfoam/logs/{post.name}/{diagnostic.name}"
    if fault == "wrong-angle":
        diagnostic_member = diagnostic_member.replace("transient_a13", "transient_a12")
    elif fault == "unknown":
        diagnostic_member = diagnostic_member.replace(diagnostic.name, "material-domain-extra.json")
    manifest = {"methodKey": "openfoam.urans", "unsteady": True,
                "casePath": str(case), "postPath": str(post),
                "files": [{"path": log_member, "byteSize": log.stat().st_size,
                           "sha256": hashlib.sha256(log.read_bytes()).hexdigest()},
                          {"path": diagnostic_member, "byteSize": diagnostic.stat().st_size,
                           "sha256": hashlib.sha256(diagnostic.read_bytes()).hexdigest()}]}
    if fault == "excluded":
        manifest["bundleExcludes"] = ["openfoam"]
    if fault == "changed":
        diagnostic.write_bytes(b"changed diagnostic")
    elif fault == "missing":
        diagnostic.unlink()
    before = _retention_snapshot(root)

    def scan():
        copies = retirement._archived_working_logs(job, "cases/foil/a13/evidence", manifest)
        return retirement._entries(root, copies=copies)

    if fault is None:
        _, files, allocated = scan()
        assert files == 2 and allocated > 0
    else:
        with pytest.raises(JobRetentionRefused):
            scan()
    assert _retention_snapshot(root) == before


@pytest.mark.parametrize("worker_retirement_job", [{"materialDiagnostics": 2}], indirect=True)
def test_worker_retirement_merges_material_domain_diagnostics_across_manifests(worker_retirement_job):
    state = worker_retirement_job
    diagnostics = state.materialDiagnostics
    assert len(diagnostics) == 2
    before = _retention_snapshot(state.root)

    preview = state.call()["result"]
    assert preview["status"] == "planned"
    assert _retention_snapshot(state.root) == before

    changed = diagnostics[0]
    original = changed.read_bytes()
    changed.write_bytes(original + b"changed")
    held = _retention_snapshot(state.root)
    refused = state.call()
    assert "refused" in refused and "AttributeError" not in repr(refused)
    assert _retention_snapshot(state.root) == held
    changed.write_bytes(original)
    assert _retention_snapshot(state.root) == before

    missing = diagnostics[1]
    original_missing = missing.read_bytes()
    missing.unlink()
    held = _retention_snapshot(state.root)
    refused = state.call()
    assert "refused" in refused and "AttributeError" not in repr(refused)
    assert _retention_snapshot(state.root) == held
    missing.write_bytes(original_missing)
    assert _retention_snapshot(state.root) == before

    verified = state.call()["result"]
    assert verified["status"] == "planned" and verified["files"] == preview["files"]
    applied = state.call({**state.packet, **verified, "action": "apply"})["result"]
    assert applied == {**verified, "status": "removed"}
    assert not state.root.exists() and state.other.is_file()
    assert all(path.is_file() for path in state.archive_paths)


def _worker_retirement_vtk_fixture(solver, encoding="ascii", fault=None, time_format="16g", time_kind="Float32", series_format=None,
                                   index_order=None, neighbour_format=None, steady_time=None):
    """A complete seven-file export backed by real archive members, not suffixes."""
    import struct
    import math
    value, index = (("0.0459919559966567512", "296430") if time_format in {"12g", "17g"} else
                    ("1.52644822211456899", "76125") if time_format == "15g" else
                    ("600.245785206681717", "76125"))
    if steady_time is not None:
        value = index = str(steady_time)
    saved = float(value)
    time = format(saved, "." + time_format)
    frame = f"{solver.name}_{index}"
    vertices = [(0, 0, 0), (1, 0, 0), (0, 1, 0), (0, 0, 1)]
    faces = [(0, 2, 1), (0, 1, 3), (1, 2, 3), (2, 0, 3)]
    patches = {"airfoil": faces[:1], "inlet": faces[1:2], "outlet": faces[2:]}
    owners, neighbours, interior = [0] * 4, [], 0
    if neighbour_format in {"full", "compact-two"}:
        # Two actual tetrahedra share the first face; six boundary faces follow.
        vertices.append((0, 0, -1))
        faces = [(0, 2, 1), (0, 1, 3), (1, 2, 3), (2, 0, 3), (0, 4, 1), (1, 4, 2), (2, 4, 0)]
        patches = {"airfoil": faces[1:3], "inlet": faces[3:5], "outlet": faces[5:]}
        owners, neighbours, interior = [0, 0, 0, 0, 1, 1, 1], [1], 1
        if neighbour_format == "full":
            neighbours += [-1] * 6
    order = ("inlet", "outlet", "airfoil") if index_order == "inlet-first" else tuple(patches)
    fields = {"U": 3, "p": 1, "k": 1, "nut": 1, "omega": 1, "yPlus": 1}
    if fault == "unbacked-field":
        fields["T"] = 1

    def array(name, values, width=1, kind="Float32"):
        if encoding == "ascii":
            body = " ".join(map(str, values))
            wire = "ascii"
        else:
            code = {"Float32": "f", "Float64": "d", "Int64": "q", "UInt8": "B"}[kind]
            payload = struct.pack("<" + str(len(values)) + code, *values)
            header = struct.pack("<Q", len(payload))
            body = (base64.b64encode(header + payload).decode() if encoding == "binary" else
                    base64.b64encode(header).decode() + base64.b64encode(payload).decode())
            wire = "binary"
        return (f"<DataArray type='{kind}' Name='{name}' NumberOfComponents='{width}' "
                f"NumberOfTuples='{len(values) // width}' format='{wire}'>{body}</DataArray>")

    time_value = math.nextafter(saved, math.inf) if fault == "near-float64-time" else saved
    if fault == "rounded-float64-time":
        time_value = float(time)
    time_data = "<FieldData>" + array("TimeValue", [time_value], kind=time_kind) + "</FieldData>"
    def xml(kind, identity, body):
        return ("<?xml version='1.0'?>\n<!-- " + identity + " -->\n" +
                f"<VTKFile type='{kind}' version='{'1.0' if kind == 'vtkMultiBlockDataSet' else '0.1'}' "
                "byte_order='LittleEndian' header_type='UInt64'>" + body + "</VTKFile>\n").encode()

    def collection(prefix, internal=False):
        body = "<vtkMultiBlockDataSet>"
        if internal:
            body += f"<DataSet name='internal' file='{frame}/internal.vtu' />"
        body += "<Block name='boundary'>" + "".join(
            f"<DataSet name='{name}' file='{prefix}boundary/{name}.vtp' />" for name in order)
        return xml("vtkMultiBlockDataSet", f"time='{format(saved, '.6g')}'", body + "</Block></vtkMultiBlockDataSet>" + time_data)

    vtk = {f"{frame}.vtm": collection(frame + "/", True), f"{frame}/boundary.vtm": collection("")}
    series_time = float(format(saved, "." + (series_format or ("12g" if time_format == "12g" else "8g"))))
    if fault == "near-series":
        series_time = math.nextafter(series_time, math.inf)
    series = solver / "VTK" / f"{solver.name}.vtm.series"
    previous = json.loads(series.read_bytes())["files"] if steady_time is not None and series.exists() else []
    vtk[series.name] = json.dumps({"file-series-version": "1.0", "files": [
        *previous, {"name": frame + ".vtm", "time": series_time}]}).encode()
    cells = 2 if interior else 1
    internal = ("<UnstructuredGrid>" + time_data + f"<Piece NumberOfPoints='{len(vertices)}' NumberOfCells='{cells}'>" +
                "<Points>" + array("Points", [x for point in vertices for x in point], 3) + "</Points><Cells>" +
                array("connectivity", [0, 1, 2, 3] + ([0, 2, 1, 4] if interior else []), kind="Int64") +
                array("offsets", [4 * (n + 1) for n in range(cells)], kind="Int64") +
                array("types", [10] * cells, kind="UInt8") + "</Cells></Piece></UnstructuredGrid>")
    vtk[f"{frame}/internal.vtu"] = xml("UnstructuredGrid",
        f"case='{solver.name}' region='region0' time='{time}' index='{index}'", internal)
    for patch, polygons in patches.items():
        ids = sorted({label for face in polygons for label in face})
        local = {label: n for n, label in enumerate(ids)}
        body = "<PolyData>" + time_data + (
            f"<Piece NumberOfPoints='{len(ids)}' NumberOfVerts='0' NumberOfLines='0' NumberOfStrips='0' "
            f"NumberOfPolys='{len(polygons)}'><Points>")
        body += array("Points", [v for label in ids for v in vertices[label]], 3) + "</Points><Polys>"
        body += array("connectivity", [local[label] for face in polygons for label in face], kind="Int64")
        body += array("offsets", [3 * (n + 1) for n in range(len(polygons))], kind="Int64") + "</Polys>"
        for association, count in (("PointData", len(ids)), ("CellData", len(polygons))):
            body += f"<{association} Scalars='p' Vectors='U'>" + "".join(
                array(name, [0.25] * count * width, width) for name, width in fields.items()) + f"</{association}>"
        body += "</Piece></PolyData>"
        vtk[f"{frame}/boundary/{patch}.vtp"] = xml("PolyData", f"patch='{patch}' time='{time}' index='{index}'", body)

    def foam(name, kind, body, location="constant/polyMesh"):
        return (f'FoamFile {{ version 2.0; format ascii; class {kind}; location "{location}"; object {name}; }}\n' + body).encode()
    if fault == "neighbour-short-sentinel":
        neighbours.pop()
    elif fault == "neighbour-interior-minus":
        neighbours[0:2] = [-1, 1]
    elif fault == "neighbour-boundary-nonnegative":
        neighbours[3] = 1
    elif fault == "neighbour-other-negative":
        neighbours[-1] = -2
    elif fault == "neighbour-count-over":
        neighbours.append(-1)
    elif fault == "neighbour-owner-count":
        owners.pop()
    elif fault == "neighbour-owner-negative":
        owners[4] = -1
    elif fault == "neighbour-identical-owner":
        neighbours[0] = 0
    elif fault == "neighbour-boundary-start":
        neighbours[0] = -1
    entries, start = [], interior
    for name, polygons in patches.items():
        face_count, face_start = len(polygons), start
        if name == "inlet" and fault in {"neighbour-boundary-gap", "neighbour-boundary-overlap"}:
            face_start += 1 if fault == "neighbour-boundary-gap" else -1
        if name == "outlet" and fault == "neighbour-boundary-uncovered":
            face_count -= 1
        entries.append(f"{name} {{ type {'wall' if name == 'airfoil' else 'patch'}; nFaces {face_count}; startFace {face_start}; }}")
        start += len(polygons)
    labels = lambda rows: f"{len(rows)} (" + " ".join(map(str, rows)) + ")"
    mesh = {
        "points": foam("points", "vectorField", f"{len(vertices)} (" + "".join("(" + " ".join(map(str, row)) + ")" for row in vertices) + ")"),
        "faces": foam("faces", "faceList", f"{len(faces)} (" + " ".join(str(len(row)) + "(" + " ".join(map(str, row)) + ")" for row in faces) + ")"),
        "owner": foam("owner", "labelList", labels(owners)),
        "neighbour": foam("neighbour", "labelList", labels(neighbours)),
        "boundary": foam("boundary", "polyBoundaryMesh", "3 (" + " ".join(entries) + ")"),
    }
    if fault == "neighbour-declared-count":
        mesh["neighbour"] = mesh["neighbour"].replace(b"\n7 (", b"\n8 (")
    if fault == "overflow-mesh":
        mesh["points"] = mesh["points"].replace(b"(1 0 0)", b"(1e300 0 0)")
    members = {"VTK/" + name: raw for name, raw in vtk.items() if name.endswith(("internal.vtu", ".series"))}
    prefix = "openfoam/transient" if steady_time is None else "openfoam"
    if steady_time is not None:
        # A marched solver leaves earlier internal volumes alongside the new
        # export. Its archive retains all of them but only the latest field.
        members.update({path.relative_to(solver).as_posix(): path.read_bytes()
                        for path in (solver / "VTK").glob("*/internal.vtu")})
        for zone in ("cellZones", "faceZones", "pointZones", "sets/nonOrthoFaces"):
            mesh[zone] = foam(Path(zone).name, "labelList", "0 ()")
    members.update({prefix + "/constant/polyMesh/" + name: raw for name, raw in mesh.items()})
    for field in ("U", "p", "k", "nut", "omega", "phi", "yPlus"):
        members[f"time_directories/{time}/{field}"] = foam(field, "volVectorField" if field == "U" else "volScalarField",
            "dimensions [0 0 0 0 0 0 0]; internalField uniform 0; boundaryField {}", time)
    if fault == "near-saved-name":
        value = format(math.nextafter(saved, math.inf), ".18g")
    elif fault == "non-18g-saved":
        value = time
    step = "1" if steady_time is not None else "0.0004"
    time_raw = foam("time", "dictionary", f'value {value}; name "{time}"; index {index}; deltaT {step}; deltaT0 {step};', time + "/uniform")
    if fault == "wrong-saved-index":
        time_raw = time_raw.replace(b"index 76125", b"index 76126")
    elif fault == "wrong-saved-name":
        time_raw = time_raw.replace(f'name "{time}"'.encode(), b'name "600.2457852066818"')
    members[f"time_directories/{time}/uniform/time"] = time_raw
    for name, raw in vtk.items():
        _write(solver / "VTK" / name, raw)
    for name, raw in mesh.items():
        _write(solver / "constant/polyMesh" / name, raw)
    for name, raw in members.items():
        if name.startswith("time_directories/"):
            _write(solver / Path(name).relative_to("time_directories"), raw)
    if fault == "missing-field":
        del members[f"time_directories/{time}/omega"]
    elif fault == "other-time-field":
        members["time_directories/599/omega"] = members.pop(f"time_directories/{time}/omega")
    elif fault == "missing-mesh":
        del members["openfoam/transient/constant/polyMesh/neighbour"]
    elif fault == "moving-mesh":
        members[f"time_directories/{time}/polyMesh/points"] = mesh["points"]
    elif fault == "multiple-frames":
        members[f"VTK/{solver.name}_76124/internal.vtu"] = vtk[f"{frame}/internal.vtu"]
    return members


def _retirement_pressure_start(case, variant, fault):
    """Use the native projection writer and gate encoders with the isolated potentialFoam fixture."""
    from test_potential_initialization import fixture
    from test_rans_hold_continuation import reviewed_rho_air
    from airfoilfoam.openfoam import fast_gas_selector as gas
    from airfoilfoam.openfoam.potential_initialization import initialize_compressible_velocity

    case.mkdir(parents=True)
    runner, patches = fixture(case)
    runner.flow_execution.gas, runner.flow_execution.state = reviewed_rho_air()
    _write(case / "0/U", b"internalField uniform (166 0 0);")
    for name in ("controlDict", "fvSchemes", "fvSolution"):
        _write(case / "system" / name, name.encode())
    result = initialize_compressible_velocity(case, runner, patches, "potentialFoam -initialiseUBCs")
    spec = CaseSpec(chord=0.05, speed=166, aoa_deg=0)
    projection, free, peak = gas._projection(case, runner.flow_execution, spec, 2, result)
    gate = gas._projection_gate(runner.flow_execution, free, peak)
    assert gate["subsonic"]
    directory = case / "pressure_initialization" / projection["attempt_directory"]
    if fault == "wrong-source":
        projection["attempt_directory"] = "attempt-" + "0" * 32
    if fault == "wrong-witness":
        init = json.loads((case / "pressure-initialization.json").read_bytes())
        init["attempt_directory"] = "attempt-" + "0" * 32
        for root in (case, directory):
            _write_json(root / "pressure-initialization.json", init)
        projection["receipt_sha256"] = hashlib.sha256((case / "pressure-initialization.json").read_bytes()).hexdigest()
    family, version = variant.split("-")
    guard = dict(version=int(version), start_iteration=1, end_iteration=200, sample_count=200,
                 k_bound_iterations=0, omega_bound_iterations=0, pressure_limited_iterations=0,
                 log_sha256="1" * 64, coefficient_sha256="2" * 64)
    if family == "tail" or version == "1":
        name = gas._TAIL_PASS if family == "tail" else gas._STOCK_PASS
        data = gas._gate_receipt(projection, gate)
    else:
        name, _, data = gas._decision_v2(projection, gate, replacement=family == "segmented")
    selector_members = {}
    if family == "tail":
        if version == "2":
            guard.update(mesh_manifest_sha256="3" * 64, final_u_sha256="4" * 64, final_t_sha256="5" * 64,
                         final_p_sha256="6" * 64, max_local_mach=0.6, sonic_cells=0)
        point = {"fast_rho_tail_hold_guard": guard}
    else:
        document = gas._encode(dict(version=int(version), selected=family, starts=[dict(projection=projection)]))
        selector_members[gas._SELECTION] = document
        guard.update(selected=family, selection_sha256=hashlib.sha256(document).hexdigest())
        if version == "2":
            digest = hashlib.sha256(data).hexdigest()
            guard.update(trigger="none", selected_gate_sha256=digest, stock_decision_sha256=digest)
            if family == "segmented":
                previous = "attempt-" + "7" * 32
                previous_gate = gas._projection_gate(runner.flow_execution, free, 400**2)
                refusal, trigger, raw = gas._decision_v2({**projection, "attempt_directory": previous},
                                                       previous_gate, replacement=False)
                assert trigger == "stock_sonic"
                guard.update(trigger=trigger, stock_decision_sha256=hashlib.sha256(raw).hexdigest())
                if fault != "missing-stock":
                    selector_members[f"openfoam/fast_gas_selector/stock/pressure_initialization/{previous}/{refusal}"] = raw
        point = {"fast_gas_selector_hold_guard": guard}
    if fault == "unknown":
        name = "rho-tail-subsonic-v2.json"
    if fault == "refused":
        name = gas._TAIL_REFUSAL
    if fault == "duplicate-key":
        data = b'{"version":1,' + data[1:]
    path = _write(directory / name, data)
    if fault == "two-decisions":
        _write(directory / gas._STOCK_PASS, data)
    return path, point, selector_members


@pytest.fixture
def retirement_finite_d(tmp_path, monkeypatch, finite_d_request):
    """Use the gateway fixture's registered native D producer, including a real hold restart."""
    from types import SimpleNamespace
    from airfoilfoam import jobs
    from airfoilfoam.models import PolarRequest
    from airfoilfoam.storage import JobStore
    from airfoilfoam.submission import register_stable_submission
    from finite_d_fixture import applications

    volume = tmp_path / "producer"
    volume.mkdir()
    settings = Settings(data_dir=volume, cache_dir=volume / "cache", cpu_token_state_path=volume / "tokens.json",
                        worker_cpu_budget=1, case_concurrency=1, solver_processes=1, openfoam_runner="local",
                        enable_fast_finite_d=True)
    source = PolarRequest.model_validate(finite_d_request)
    job = str(source.execution_id)
    store = JobStore(settings)
    with monkeypatch.context() as native:
        applications(native, settings, volume, "continued")
        register_stable_submission(store, source, lambda identity, _: identity)
        result = jobs.execute_job(job, source, settings=settings, store=store)
    polar, = result.polars
    point, = polar.attempts
    assert point.converged and point.fast_finite_d_hold_guard and polar.points == [point]
    return SimpleNamespace(job=job, root=store.job_dir(job), submission=store.submission_dir(job),
                           polar=polar.model_dump(mode="json"), point=point.model_dump(mode="json"))


def _finite_retirement_read(volume, job, proof, archive, path, producer_point):
    """Round-trip the real file peer and registered signature function without network or a database."""
    import subprocess
    import sys

    run = subprocess.run(["node", "--import", "tsx", "--input-type=module", "-e", """
        import {RetentionFiles} from './src/retention-files.ts';
        import {readFileSync,createReadStream} from 'node:fs';
        import {Readable} from 'node:stream';
        import {strict as assert} from 'node:assert';
        import {hasFastFiniteDHoldProof} from '../../packages/engine-client/src/fast-wake-hold.ts';
        const {volume,job,proof,archive,path,producerPoint}=JSON.parse(readFileSync(0,'utf8'));
        // Check the native hold continuation before the broker fixture alters the archive.
        assert.equal(hasFastFiniteDHoldProof(producerPoint), true);
        const guard = producerPoint.fast_finite_d_hold_guard;
        assert.notEqual(guard.startup_sha256, guard.final_u_sha256);
        assert.equal(hasFastFiniteDHoldProof({...producerPoint, fast_finite_d_hold_guard:
          {...guard, startup_sha256: guard.final_u_sha256}}), false);
        const peer=new RetentionFiles(volume);
        await peer.reclaimClosedProgressiveFiles(job,[proof]);
        let finite;
        const verified=await peer.restoreArchive(job,proof,archive,Readable.toWeb(createReadStream(path)),
          AbortSignal.timeout(30000),undefined,value=>{finite=value});
        process.stdout.write(JSON.stringify({verified,finite}));
    """], cwd=Path(__file__).parents[1] / "apps/sweeper",
        input=json.dumps(dict(volume=str(volume), job=job, proof=proof, archive=archive, path=str(path),
                              producerPoint=producer_point)),
        env={**os.environ, "AIRFOILFOAM_RETENTION_PYTHON": sys.executable}, text=True, capture_output=True, timeout=60)
    assert run.returncode == 0, run.stderr[-1200:]
    return json.loads(run.stdout)


@pytest.fixture
def worker_retirement_job(tmp_path, monkeypatch, capsys, request):
    """The native stdin/controller boundary with eight real, fully restored archives.

    Extend the existing retirement/replay acceptance surface. Only the broker's
    authenticated authority is a fixture; archive bytes, member verification,
    original/scaled PNGs, ordinary reclaim, locks, detach and unlink are real.
    """
    from copy import deepcopy
    from datetime import datetime, timezone
    from types import SimpleNamespace
    import struct
    import zlib
    import google_crc32c
    import airfoilfoam.worker_retirement as retirement
    from airfoilfoam.automatic_retention import restore_archive
    from airfoilfoam.closed_progressive_retention import reclaim_closed_progressive_files, _result_manifests
    from airfoilfoam.evidence_store import create_tar_zst

    options = getattr(request, "param", None)
    marched = isinstance(options, dict) and options.get("marchedRans", False)
    march_fault = options.get("marchFault") if marched else None
    vtk = options.get("vtk", False) if isinstance(options, dict) else False
    vtk_fault = options.get("vtkFault") if isinstance(options, dict) else None
    legacy_count = options.get("legacyAccepted") if isinstance(options, dict) else None
    partial_count = options.get("cancelledPartial") if isinstance(options, dict) else None
    material_diagnostic_count = options.get("materialDiagnostics", 0) if isinstance(options, dict) else 0
    pressure = options.get("pressure") if isinstance(options, dict) else None
    pressure_fault = options.get("pressureFault") if pressure else None
    finite_fault = options.get("finiteDFault") if isinstance(options, dict) else None
    finite = request.getfixturevalue("retirement_finite_d") if options == "finite-d" or finite_fault else None
    cancelled_partial = isinstance(partial_count, int) and partial_count > 0
    empty = options == "failed-no-media"
    legacy_rans = options == "closed-stripped-rans"
    rans = marched or bool(pressure) or bool(finite) or options == "accepted-rans" or legacy_rans or bool(legacy_count) or (
        isinstance(options, dict) and options.get("acceptedRans", False))
    job = finite.job if finite else "8810be0c-7dae-4539-9024-a738a4950e7b"
    root = tmp_path / "jobs" / job
    fence = tmp_path / "submissions" / job
    sha = lambda raw: hashlib.sha256(raw).hexdigest()
    crc = lambda raw: base64.b64encode(google_crc32c.Checksum(raw).digest()).decode()
    uuid = lambda n: f"00000000-0000-4000-8000-{n:012d}"
    now = lambda: datetime.now(timezone.utc).isoformat()

    def png(width, height, color):
        def chunk(name, raw):
            body = name + raw
            return struct.pack(">I", len(raw)) + body + struct.pack(">I", zlib.crc32(body))
        return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)) +
                chunk(b"IDAT", zlib.compress((b"\x00" + bytes([color, 0, 0]) * width) * height)) + chunk(b"IEND", b""))

    def source_hash(source):
        # JS JSON.stringify treats an integral AoA as an integer, even if the
        # engine originally serialized it as 2.0. All other numbers are ints.
        angle = source["aoaDeg"]
        value = {**source, "aoaDeg": int(angle) if angle == int(angle) else angle}
        wire = json.dumps(value, sort_keys=True, separators=(",", ":"))
        if isinstance(options, dict) and "wireAngle" in options:
            # Explicit JavaScript wire literals exercise both sides of its 1e-6
            # exponent boundary independently of the native source serializer.
            wire = wire.replace('"aoaDeg":' + json.dumps(value["aoaDeg"]), '"aoaDeg":' + options["wireAngle"], 1)
        return sha(wire.encode())

    def refresh_source(row):
        for key in ("receipt", "readback"):
            row[key]["sourceSha256"] = source_hash(row[key]["source"])

    def bind_archive(folder, auth):
        _write_json(folder / "brokered_hub_binding.database.json", {"schemaVersion": 1,
                    "state": "hub_progressive_custody", "authorization": auth})
        intent = {"schemaVersion": 1, "kind": "brokered-local-evidence-reclaim-intent", "authorization": auth,
                  "paths": [], "plannedPathCount": 0, "plannedBytes": 0}
        _write_json(folder / "brokered_local_reclaim.intent.json", intent)
        _write_json(folder / "brokered_local_reclaim.json", {"schemaVersion": 1, "state": "complete", "authorization": auth,
                    "deletedPaths": [], "bytesDeleted": 0,
                    "intentSha256": sha(json.dumps(intent, sort_keys=True, separators=(",", ":")).encode())})

    _write(root / ".execute.lock", b"")
    if not (isinstance(options, dict) and options.get("missingPublication")):
        _write(root / ".publication.lock", b"")
    _write(fence / ".submission.lock", b"")
    for state in ("accepted", "dispatching"):
        _write_json(fence / f".submission-{state}.json", {"version": 1, "job_id": job, "state": state,
                    "recorded_at": "2026-01-01", "request_sha256": "1" * 64})
    _write_json(root / "request.json", {"execution_id": job})
    state = "cancelled" if cancelled_partial else ("failed" if empty else "completed")
    case_count = 1 if pressure or finite else partial_count or legacy_count or material_diagnostic_count or 8
    total_cases = 5 if cancelled_partial else case_count
    _write_json(root / "status.json", {"job_id": job, "state": state, "phase": state,
                "completed_cases": case_count, "total_cases": total_cases, "active_pids": [], "cpu_tokens_held": 0,
                "cpu_tokens_waiting": 0, "active_solver": None, "active_case_slug": None})
    slug = finite.point["case_slug"] if finite else "c0p05_u166"
    mesh_dir = root / "cases" / slug / "constant/polyMesh"
    if finite:
        _write(root / "request.json", (finite.root / "request.json").read_bytes())
        _write(fence / ".submission-dispatching.json", (finite.submission / ".submission-dispatching.json").read_bytes())
    if pressure:
        decision, pressure_point, selector_members = _retirement_pressure_start(mesh_dir.parents[1], pressure, pressure_fault)
    if marched:
        shared = root / "meshes/c0p05" / ("recipe-" + "7" * 64) / "constant/polyMesh"
        shared.mkdir(parents=True)
        mesh_dir.parent.mkdir(parents=True)
        mesh_dir.symlink_to(shared, target_is_directory=True)
    mesh = _write(mesh_dir / "points", b"shared original mesh")
    other = _write(root.parent / "unrelated/keep", b"another execution")
    proofs, reads, attempts, media = [], [], [], []
    captured, holds = {}, {}
    originals, scaled = [], []
    material_diagnostics = []
    archive_paths = []
    fields = ("vorticity", "turbulent_viscosity", "turbulent_kinetic_energy", "velocity_x", "velocity_y",
              "pressure", "pressure_coefficient", "velocity_magnitude")
    for index, angle in enumerate(range(-5, -5 + case_count)):
        if pressure or finite:
            angle = 0
        if index == 7 and isinstance(options, dict) and "angle" in options:
            angle = options["angle"]
        case = root / "cases" / slug
        solver = case if rans else case / f"transient_a{index}"
        directory = f"cases/{slug}/a{index}/evidence"
        folder = root / directory
        images = {}
        kept = []
        success = ((rans and (not legacy_rans or index < 6)) or
                   (cancelled_partial and index == 0) or
                   (material_diagnostic_count and index < material_diagnostic_count) or
                   (not rans and not cancelled_partial and not material_diagnostic_count and index == (3 if vtk else 7))) and not empty
        point_originals = []
        if success:
            for number, field in enumerate(fields):
                original = _write(case / f"a{index}/images/{field}.png", png(32, 24, number + 1))
                thumb = original if legacy_count or marched else _write(folder / f"scaled_media/default_v1_zoom2/v8/{field}.png", png(8, 6, number + 1))
                originals.append(original)
                point_originals.append(original)
                if not legacy_count and not marched:
                    scaled.append(thumb)
                    if isinstance(options, dict) and options.get("oldScale"):
                        _write(folder / f"scaled_media/default_v1_zoom2/v7/{field}.png", png(7, 5, number + 2))
                images[field] = f"a{index}/images/{field}.png"
                kept.append({"path": thumb.relative_to(root).as_posix(), "field": field,
                             "sha256": sha(thumb.read_bytes()), "byteSize": thumb.stat().st_size})
        members = {} if marched or finite else {f"time_directories/1/{field}": f"original {index} {field}".encode() for field in ("U", "p")}
        for name, raw in members.items():
            _write(solver / Path(name).relative_to("time_directories"), raw)
        pressure_roles = {}
        if finite:
            # Use the actual D archive inputs, hold and final fields. The mock
            # renderer does not produce native VTK, covered by the marched cases.
            origin = finite.root / "cases" / slug
            for entry in finite.point["evidence_artifacts"]:
                name = entry["path"].removeprefix("a0/evidence/")
                if not name.startswith(("openfoam/", "time_directories/")):
                    continue
                raw = (origin / entry["path"]).read_bytes()
                assert sha(raw) == entry["sha256"]
                members[name] = raw
                pressure_roles[name] = entry["role"]
            for tree in ("0", "system", "constant", "postProcessing", str(finite.point["iterations"])):
                shutil.copytree(origin / tree, case / tree, dirs_exist_ok=True)
            for log in origin.glob("log.*"):
                _write(case / log.name, log.read_bytes())
            patch = "openfoam/fast_finite_d/0/flux105/U.patches"
            if finite_fault == "missing":
                del members[patch], pressure_roles[patch]
            elif finite_fault == "role":
                pressure_roles[patch] = "log"
            elif finite_fault == "foreign":
                members[patch] = members[patch.replace("U.patches", "phi.patches")]
            elif finite_fault == "guard":
                finite.point.pop("fast_finite_d_hold_guard")
        if pressure:
            slug = "other" if pressure_fault == "wrong-case" else case.name
            for path in (case / "pressure_initialization").rglob("*"):
                if path.is_file() and not (pressure_fault == "partial" and path.name == "U.freestream"):
                    name = f"openfoam/pressure_initialization/{slug}/{path.relative_to(case / 'pressure_initialization')}"
                    members[name] = path.read_bytes()
                    pressure_roles[name] = pipeline._initialization_evidence_role(path)
                    if path == decision and pressure_fault == "role":
                        pressure_roles[name] = "dictionary"
            witness = f"openfoam/logs/{case.name}/pressure-initialization.json"
            members[witness] = (case / "pressure-initialization.json").read_bytes()
            pressure_roles[witness] = "quality_evidence"
            members.update(selector_members)
            pressure_roles.update(dict.fromkeys(selector_members, "quality_evidence"))
        if material_diagnostic_count:
            diagnostic_log = f"material-domain diagnostic {index}\n".encode()
            diagnostic_log_sha = sha(diagnostic_log)
            diagnostic_log_name = "log.material-domain-" + diagnostic_log_sha
            diagnostic = json.dumps({
                "schemaVersion": 1,
                "solver_log": diagnostic_log_name,
                "solver_log_sha256": diagnostic_log_sha,
            }, sort_keys=True, separators=(",", ":")).encode()
            _write(solver / diagnostic_log_name, diagnostic_log)
            diagnostic_path = _write(solver / "material-domain-diagnostic.json", diagnostic)
            material_diagnostics.append(diagnostic_path)
            members[f"openfoam/logs/{solver.name}/{diagnostic_log_name}"] = diagnostic_log
            members[f"openfoam/logs/{solver.name}/material-domain-diagnostic.json"] = diagnostic
        if legacy_count:
            members["openfoam/constant/polyMesh/points"] = mesh.read_bytes()
            initializer = f"attempt-{index:032x}"
            for name in ("pXfoilfoamInitial", "U.auxiliary", "U.applied", "pressure-initialization.json", "log.potentialFoam",
                         "U.potential", "U.freestream", "system/fvSolution", "system/fvSchemes", "system/controlDict",
                         "system/ransHold/exact/request.json", "system/ransHold/exact/fvSolution", "system/ransHold/exact/controlDict",
                         "original/0/p", "original/0/T", "original/constant/thermophysicalProperties"):
                body = f"exact initializer {index} {name}".encode()
                _write(case / "pressure_initialization" / initializer / name, body)
                members[f"openfoam/pressure_initialization/{case.name}/{initializer}/{name}"] = body
        if rans and not finite:
            log = f"Time = {index + 1}\nconverged steady solver\n".encode()
            members[f"openfoam/logs/{case.name}/log.simpleFoam"] = log
            _write(case / "log.simpleFoam", log)
        if marched:
            for step in range(7 if index < 6 else 6):
                token = uuid(8000 + 10 * index + step)
                log = _write(case / ("log.ransHold." + token), f"hold {token}\n".encode())
                holds[f"openfoam/logs/{case.name}/{log.name}"] = log.read_bytes()
                for name in ("request.json", "controlDict", "fvSolution"):
                    raw = (json.dumps({"version": 1, "kind": "bounded-rans-hold", "aoa_deg": angle,
                                       "start_iteration": step * 200, "requested_end_iteration": (step + 1) * 200,
                                       "maximum_iteration": 3000, "speed": 166, "chord": 0.05}) + "\n").encode() \
                        if name == "request.json" else f"{name} {token}".encode()
                    _write(case / "system/ransHold" / token / name, raw)
                    holds[f"openfoam/system/ransHold/{token}/{name}"] = raw
            members.update(holds)
            members.update(_worker_retirement_vtk_fixture(solver, steady_time=(index + 1) * 1500,
                           encoding=options.get("encoding", "ascii"), neighbour_format="full", index_order="inlet-first"))
            if index == 4:
                if march_fault == "unpaired":
                    del members[next(name for name in members if name.endswith("/request.json"))]
                if march_fault == "changed-prefix":
                    members[f"VTK/{case.name}_1500/internal.vtu"] += b"\n"
                if march_fault == "field":
                    del members["time_directories/7500/omega"]
                if march_fault == "mesh":
                    members["openfoam/constant/polyMesh/points"] += b"\n"
                if march_fault == "time-index":
                    name = "time_directories/7500/uniform/time"
                    members[name] = members[name].replace(b"index 7500", b"index 7501")
                    _write(solver / "7500/uniform/time", members[name])
        if vtk and index == 3:
            members.update(_worker_retirement_vtk_fixture(solver, options.get("vtkEncoding", "ascii"), vtk_fault,
                options.get("vtkTime", "16g"), options.get("vtkTimeType", "Float32"), options.get("vtkSeries"),
                options.get("vtkOrder"), options.get("vtkNeighbour")))
        excluded_start = pressure_fault == "excluded"
        manifest_path = _write_json(folder / "evidence_manifest.json", {"casePath": str(case), "postPath": str(solver),
            **({"bundleExcludes": ["openfoam"]} if excluded_start else {}),
            "aoaDeg": float(angle), "methodKey": "openfoam.rans" if rans else "openfoam.urans", "unsteady": False if rans else not success,
            **({"windowStart": None, "windowEnd": None, "bundleExcludes": ["frames"]} if marched else
               {"windowStart": 0.04 if options.get("vtkTime") in {"12g", "17g"} else 1.5 if options.get("vtkTime") == "15g" else 600.1061888607696,
                "windowEnd": 0.046 if options.get("vtkTime") in {"12g", "17g"} else 1.6 if options.get("vtkTime") == "15g" else 600.2461888607696,
                "bundleExcludes": ["frames"]}
               if vtk and index == 3 else {}),
            "media": {"instantaneous": images}, "files": [
                {"path": name, "sha256": sha(raw), "byteSize": len(raw),
                 **({"role": pressure_roles[name]} if name in pressure_roles else
                    {"role": ("vtk_window" if name.startswith("VTK/") else "mesh" if "polyMesh" in name else
                              "log" if name.startswith("openfoam/logs/") else "dictionary" if name.startswith("openfoam/system/")
                              else "time_directory")}
                    if marched or vtk and index == 3 and vtk_fault != "missing-roles" else {})}
                for name, raw in sorted(members.items())]})
        manifest_raw = manifest_path.read_bytes()
        if excluded_start:
            members = {name: raw for name, raw in members.items() if not name.startswith("openfoam/")}
        source = tmp_path / "canonical-payloads" / str(index)
        _write(source / "evidence_manifest.json", manifest_raw)
        for name, raw in members.items():
            _write(source / name, raw)
        record = create_tar_zst(source, tmp_path / f"canonical-{index}.tar.zst")
        archive_paths.append(record.path)
        archive = {"bucket": "isolated-fixture", "objectKey": f"sha256/{record.stored_sha256}.tar.zst",
                   "generation": "18446744073709551614", "crc32c": crc(record.path.read_bytes()),
                   "storedSha256": record.stored_sha256, "storedByteSize": record.stored_size,
                   "tarSha256": record.tar_sha256, "tarByteSize": record.tar_size,
                   "manifestSha256": sha(manifest_raw), "manifestByteSize": len(manifest_raw),
                   "zstdLevel": record.zstd_level, "bundledFileCount": len(members)}
        upload = uuid(100 + index)
        proof = {"directory": directory, "manifestSha256": sha(manifest_raw), "manifestByteSize": len(manifest_raw),
                 "brokeredUploadId": upload, "generation": archive["generation"], "receiptHmac": "f" * 64}
        if not empty:
            proof.update(keepMedia=kept)
            if not rans:
                proof.update(regime="urans")
        signed_source = {"solverId": uuid(1), "promiseId": uuid(2), "engineJobId": job, "aoaDeg": float(angle),
                         "engineCaseSlug": case.name, "remoteResultId": uuid(200 + index),
                         "remoteResultAttemptId": uuid(300 + index), "progressiveEvidence": {"sequence": index + 1,
                         "reportContentSignature": str(index + 1) * 64, "pointContentSignature": str(index + 1) * 64}}
        auth = {"jobId": job, "caseSlug": case.name, "evidenceBase": f"a{index}/evidence", "receiptHmac": "f" * 64,
                "receipt": {"schemaVersion": 1, "kind": "hub-progressive-evidence-custody", "source": signed_source,
                            "brokeredUploadId": upload, "remote": archive}}
        bind_archive(folder, auth)
        artifacts = [{"kind": "manifest", "path": f"a{index}/evidence/evidence_manifest.json",
                      "sha256": sha(manifest_raw), "byte_size": len(manifest_raw)},
                     {"kind": "engine_bundle", "path": f"a{index}/evidence/engine_evidence.tar.zst",
                      "sha256": record.stored_sha256, "byte_size": record.stored_size}]
        if (pressure or finite) and not excluded_start:
            for name, role in pressure_roles.items():
                artifacts.append({"kind": pipeline._artifact_kind_for_role(role), "role": role,
                                  "path": f"a0/evidence/{name}", "sha256": sha(members[name]),
                                  "byte_size": len(members[name])})
        proof["catalogSha256"] = sha("\n".join(sorted(f"{'mesh' if a['kind'] == 'mesh_evidence' else a['kind']}\tjobs/{job}/cases/{case.name}/{a['path']}\t{a['byte_size']}\t{a['sha256']}"
                                                      for a in artifacts)).encode())
        attempts.append({"case_slug": case.name, "aoa_deg": float(angle), "method_key": "openfoam.rans" if rans else "openfoam.urans",
                         "unsteady": False if rans else not success, "converged": success, "error": None if success else "retained failed attempt",
                         "images": images, "mean_images": {}, "video": {}, "evidence_artifacts": artifacts})
        if pressure:
            attempts[-1].update(pressure_point)
        if finite:
            attempts[-1] = {**finite.point, "images": images, "evidence_artifacts": artifacts}
        if legacy_count:
            attempts[-1].update(cl=0.43, cd=0.018, cm=-0.03)
        restored = restore_archive(root, {"archive": archive, "manifest": proof, "captureRansTime": marched},
                                   io.BytesIO(record.path.read_bytes()))
        if marched:
            captured[upload] = restored.pop("ransTime")
            if index == 0:
                assert restored == restore_archive(root, {"archive": archive, "manifest": proof},
                                                   io.BytesIO(record.path.read_bytes()))
        reads.append({"brokeredUploadId": upload, "generation": archive["generation"], "storedSha256": record.stored_sha256,
                      "storedByteSize": record.stored_size, "verifiedAt": now(), "restored": restored})
        proofs.append(proof)
        if success:
            for number, original in enumerate(point_originals):
                raw = original.read_bytes()
                source = {"version": 1, "solverId": signed_source["solverId"], "sourceInstanceId": "fixture-worker",
                          "promiseId": signed_source["promiseId"], "executionId": job, "assignmentSignature": "a" * 64,
                          "sequence": index + 1, "reportSignature": str(index + 1) * 64, "pointSignature": str(index + 1) * 64,
                          "remoteResultId": signed_source["remoteResultId"], "remoteAttemptId": signed_source["remoteResultAttemptId"],
                          "mediaId": uuid(400 + index * len(fields) + number), "caseSlug": case.name, "aoaDeg": float(angle),
                          "path": f"jobs/{job}/{original.relative_to(root).as_posix()}", "mimeType": "image/png",
                          "sha256": sha(raw), "byteSize": len(raw)}
                obj = {"backend": "gcs", "bucket": "isolated-originals", "objectKey": f"worker-original-media/v1/sha256/{sha(raw)[:2]}/{sha(raw)}",
                       "generation": "18446744073709551614", "mimeType": "image/png", "sha256": sha(raw),
                       "byteSize": len(raw), "crc32c": crc(raw), "verifiedAt": "2025-01-01T00:00:00Z"}
                receipt = {"version": 1, "sourceSha256": source_hash(source), "source": source, "object": obj}
                challenge = uuid(1000 + index * len(fields) + number)
                fresh = {**deepcopy(receipt), "challengeId": challenge}
                fresh["object"]["verifiedAt"] = now()
                media.append({"receipt": receipt, "challengeId": challenge, "readback": fresh})
    if rans:
        # Use the actual producer schema, including the intentional absence of
        # ingestion-owned stall classification in immutable engine JSON.
        from airfoilfoam.models import PolarPoint
        for attempt in attempts:
            for artifact in attempt["evidence_artifacts"]:
                artifact["mime_type"] = ("application/json" if artifact["kind"] == "manifest" else
                                         pipeline._evidence_mime(Path(artifact["path"])) if (pressure or finite) and artifact.get("role")
                                         else "application/zstd")
        attempts = [PolarPoint.model_validate(attempt).model_dump(mode="json") for attempt in attempts]
    polar_attempts = attempts
    if legacy_count:
        # Legacy HZ producers publish accepted points in AoA order while their
        # retained attempts stay in the march order used by the solver.
        by_aoa = {point["aoa_deg"]: point for point in attempts}
        march = (0, 1, 2, -1, -2, -3, -4, -5)
        ordered_aoas = [aoa for aoa in march if aoa in by_aoa]
        ordered_aoas.extend(point["aoa_deg"] for point in attempts if point["aoa_deg"] not in ordered_aoas)
        polar_attempts = [by_aoa[aoa] for aoa in ordered_aoas]
    _write_json(root / "result.json", {"job_id": job, "state": state,
                "polars": [{**(finite.polar if finite else {}), "points": attempts, "attempts": polar_attempts}]})
    if finite:
        read = _finite_retirement_read(tmp_path, job, proof, archive, record.path, finite.polar["attempts"][0])
        assert read["verified"] == reads[0]["restored"]
        # Complete the isolated broker fixture with the actual reported point
        # signature before issuing the ordinary file-removal receipt.
        signature = read["finite"]["pointSignature"]
        signed_source["progressiveEvidence"]["pointContentSignature"] = signature
        bind_archive(folder, auth)
        for pair in media:
            for side in ("receipt", "readback"):
                pair[side]["source"]["pointSignature"] = signature
            refresh_source(pair)
    if legacy_rans or legacy_count or cancelled_partial:
        # The old generic cleanup removed case state, without creating an
        # ordinary point-by-point working-file receipt. Keep that distinction;
        # this fixture must never manufacture a successful prerequisite.
        if not cancelled_partial:
            shutil.rmtree(root / "cases/c0p05_u166/1")
        if legacy_rans:
            _write_json(root / ".stripped.json", {"schemaVersion": 2, "complete": True,
                    "timestamp": now(), "mode": "full", "keep_case_state": False,
                    "bytes_freed": 4096, "files_removed": 2, "dirs_removed": 1})
        ordinary = reclaim_closed_progressive_files(root, proofs) if cancelled_partial else None
    else:
        ordinary = reclaim_closed_progressive_files(root, proofs)
        reclaim_closed_progressive_files(root, proofs, ordinary["plan"], reads)
        assert reclaim_closed_progressive_files(root, proofs)["replayed"] is True
    packet = {"action": "preview", "job": job, "manifests": proofs, "readbacks": reads,
              "owner": {"jobs": retirement.inode(root.parent), "job": retirement.inode(root),
                        "lock": retirement.inode(root / ".execute.lock")}}
    if ordinary is not None and not cancelled_partial:
        packet["ordinaryPlan"] = ordinary["plan"]
    if marched:
        packet["ransTimes"] = captured
    if finite:
        packet["finiteD"] = read["finite"]
    if not empty:
        packet["originalMedia"] = media
    if isinstance(options, dict) and options.get("selected"):
        packet["kind"] = "ordinary-native-selected-media-v1"
        selected = []
        for index, (original, presentation) in enumerate(zip(media, scaled)):
            raw = presentation.read_bytes()
            source = {**original["receipt"]["source"], "mediaId": uuid(2000 + index),
                      "path": f"jobs/{job}/{presentation.relative_to(root).as_posix()}",
                      "sha256": sha(raw), "byteSize": len(raw)}
            obj = {**original["receipt"]["object"], "sha256": sha(raw), "byteSize": len(raw),
                   "objectKey": f"worker-original-media/v1/sha256/{sha(raw)[:2]}/{sha(raw)}", "crc32c": crc(raw)}
            receipt = {"version": 1, "sourceSha256": source_hash(source), "source": source, "object": obj}
            challenge = uuid(3000 + index)
            fresh = {**deepcopy(receipt), "challengeId": challenge}
            fresh["object"]["verifiedAt"] = now()
            selected.append({"receipt": receipt, "challengeId": challenge, "readback": fresh})
        packet["selectedMedia"] = selected
        packet["selectedMediaInventory"] = [{key: row["receipt"]["source"][key] for key in
            ("mediaId", "path", "sha256", "byteSize", "mimeType", "remoteResultId", "remoteAttemptId")} for row in selected]
    if legacy_count:
        from airfoilfoam.legacy_closed_rans import inventory
        packet["kind"] = "legacy-closed-rans-retirement"
        current = inventory(root, proofs)
        packet["scientificPoints"] = [{"attemptId": uuid(300 + i), "resultId": uuid(200 + i),
            "pointSignature": str(i + 1) * 64, "regime": "rans", "status": "done", "aoa": str(point["aoa_deg"]),
            "cl": str(point["cl"]), "cd": str(point["cd"]), "cm": str(point["cm"])} for i, point in enumerate(attempts)]
        packet["adoption"] = {"inventorySha256": current["inventorySha256"],
            "scientificSha256": sha(json.dumps(packet["scientificPoints"], sort_keys=True, separators=(",", ":")).encode()),
            "originalStripSha256": sha(b"preserved original strip report"), "strippedAt": "2025-01-02T00:00:00Z"}
    if cancelled_partial:
        from pathlib import PurePosixPath
        declared = {}
        original_media_rows = media
        for proof, attempt in zip(proofs, attempts):
            media = retirement._point_media(job, PurePosixPath(proof["directory"]), attempt.get("images"),
                                            attempt.get("mean_images"), attempt.get("video"), True)
            source = json.loads((root / proof["directory"] / "brokered_hub_binding.database.json").read_bytes())
            source = source["authorization"]["receipt"]["source"]
            for (_, media_kind, _), path in media.items():
                declared[path] = (source, "video/mp4" if media_kind == "video" else "image/png")
        media_files = {row["path"]: row for row in ordinary["mediaFiles"]}
        originals_authority = retirement._originals(root, original_media_rows, declared, media_files).hex()
        packet["kind"] = "cancelled-partial-retirement"
        packet["scientificPoints"] = [{"attemptId": uuid(300 + i), "resultId": uuid(200 + i),
            "pointSignature": str(i + 1) * 64, "regime": "urans", "status": "done" if i == 0 else "failed",
            "aoa": str(point["aoa_deg"]), "cl": None, "cd": None, "cm": None} for i, point in enumerate(attempts)]
        packet["adoption"] = {"version": 1, "assignment": "a" * 64, "terminalSha256": "b" * 64,
            "scientificSha256": sha(retirement._encode(packet["scientificPoints"])), "mediaSha256": "c" * 64,
            "planSha256": ordinary["plan"], "mediaAuthoritySha256": originals_authority,
            "totalCases": total_cases, "completedCases": case_count, "attempts": case_count}

    def call(value=None):
        with monkeypatch.context() as invocation:
            invocation.setattr(retirement.sys, "argv", ["worker-retirement", str(tmp_path)])
            invocation.setattr(retirement.sys, "stdin", SimpleNamespace(buffer=io.BytesIO(json.dumps(value or packet).encode())))
            retirement.main()
        return json.loads(capsys.readouterr().out)

    return SimpleNamespace(root=root, fence=fence, mesh=mesh, other=other, packet=packet, call=call,
                           originals=originals, scaled=scaled, materialDiagnostics=material_diagnostics,
                           archive_paths=archive_paths, refresh_source=refresh_source,
                           retirement=retirement, volume=tmp_path, png=png)


@pytest.mark.parametrize("worker_retirement_job", [
    {"vtk": True, "selected": True, "oldScale": True, "vtkEncoding": encoding}
    for encoding in ("ascii", "binary", "binary-split")
] + [
    {"vtk": True, "vtkTime": "12g"},
    {"vtk": True, "vtkTime": "12g", "vtkSeries": "8g", "vtkEncoding": "binary"},
    {"vtk": True, "vtkTime": "12g", "vtkTimeType": "Float64"},
    {"vtk": True, "vtkTimeType": "Float64"},
    {"vtk": True, "vtkTime": "12g", "vtkOrder": "inlet-first"},
    {"vtk": True, "vtkOrder": "inlet-first", "vtkEncoding": "binary-split"},
    {"vtk": True, "vtkTime": "15g"},
    {"vtk": True, "vtkTime": "15g", "vtkSeries": "12g", "vtkTimeType": "Float64"},
    {"vtk": True, "vtkTime": "17g", "vtkSeries": "12g"},
    {"vtk": True, "vtkSeries": "12g"},
    {"vtk": True, "vtkNeighbour": "full"},
    {"vtk": True, "vtkNeighbour": "full", "vtkTime": "15g", "vtkOrder": "inlet-first"},
    {"vtk": True, "vtkNeighbour": "compact-two"},
], indirect=True)
def test_worker_retirement_authenticates_the_complete_transient_vtk_export(worker_retirement_job):
    state = worker_retirement_job
    before = _retention_snapshot(state.root)
    preview = state.call()
    assert "result" in preview, preview
    assert preview["result"]["status"] == "planned"
    assert _retention_snapshot(state.root) == before
    applied = state.call({**state.packet, **preview["result"], "action": "apply"})
    assert applied["result"]["status"] == "removed", applied
    assert not state.root.exists() and not (state.fence / ".retiring").exists()
    assert not (state.fence / ".retirement-intent").exists()
    assert all(path.is_file() for path in state.archive_paths) and state.other.is_file()


@pytest.mark.parametrize("worker_retirement_job", [
    {"vtk": True, "vtkFault": fault} for fault in (
        "unbacked-field", "missing-field", "other-time-field", "missing-mesh", "missing-roles",
        "moving-mesh", "multiple-frames", "wrong-saved-index", "near-saved-name", "non-18g-saved",
        "wrong-saved-name", "near-series", "overflow-mesh")
] + [
    {"vtk": True, "vtkTimeType": "Float64", "vtkFault": "near-float64-time"},
    {"vtk": True, "vtkTime": "12g", "vtkTimeType": "Float64", "vtkFault": "rounded-float64-time"},
    {"vtk": True, "vtkTime": "13g"},
    {"vtk": True, "vtkSeries": "15g"},
] + [
    {"vtk": True, "vtkNeighbour": "full", "vtkFault": fault} for fault in (
        "neighbour-short-sentinel", "neighbour-interior-minus", "neighbour-boundary-nonnegative", "neighbour-other-negative",
        "neighbour-count-over", "neighbour-declared-count", "neighbour-owner-count", "neighbour-owner-negative",
        "neighbour-identical-owner", "neighbour-boundary-start", "neighbour-boundary-gap",
        "neighbour-boundary-overlap", "neighbour-boundary-uncovered")
], indirect=True)
def test_worker_retirement_vtk_holds_incomplete_authenticated_source_sets(worker_retirement_job):
    state = worker_retirement_job
    before = _retention_snapshot(state.root)
    result = state.call()
    assert "refused" in result, result
    assert _retention_snapshot(state.root) == before
    assert not (state.fence / ".retirement-intent").exists()
    assert all(path.is_file() for path in state.archive_paths)


@pytest.mark.parametrize("worker_retirement_job", [{"vtk": True}], indirect=True)
@pytest.mark.parametrize("fault", [
    "extra-field", "extra-index", "extra-directory", "missing-boundary", "hardlink", "symlink",
    "changed-internal", "changed-series", "wrong-patch", "wrong-time", "wrong-index", "unknown-field",
    "wrong-width", "wrong-count", "wrong-geometry", "wrong-connectivity", "wrong-offsets",
    "duplicate-field", "different-patch-fields", "traversal-index", "different-index-time", "different-index-reference",
    "duplicate-index", "patch-index-order", "boundary-reference", "boundary-time", "boundary-patch-order",
    "mixed-index-orders", "unapproved-index-order", "internal-last",
    "wrong-mesh", "wrong-time-source", "running", "incomplete-count",
    "doctype", "external-entity", "internal-entity", "processing-instruction", "cdata", "nested-xml", "malformed-xml",
])
def test_worker_retirement_vtk_refuses_unsafe_or_unrelated_live_exports(worker_retirement_job, monkeypatch, fault):
    import airfoilfoam.worker_retirement_vtk as proof
    state = worker_retirement_job
    solver = state.root / "cases/c0p05_u166/transient_a3"
    vtk = solver / "VTK"
    frame = vtk / "transient_a3_76125"
    patch = frame / "boundary/airfoil.vtp"
    target, raw = patch, patch.read_bytes()
    if fault == "extra-field":
        _write(frame / "U", b"unbacked raw field, never scratch")
    elif fault == "extra-index":
        _write(vtk / "transient_a3_76124.vtm", b"unbacked index")
    elif fault == "extra-directory":
        (frame / "unrelated").mkdir()
    elif fault == "missing-boundary":
        patch.unlink()
    elif fault in {"hardlink", "symlink"}:
        preserved = _write(state.volume / "external-patch", raw)
        patch.unlink()
        patch.hardlink_to(preserved) if fault == "hardlink" else patch.symlink_to(preserved)
    elif fault in {"changed-internal", "changed-series"}:
        target = frame / "internal.vtu" if fault == "changed-internal" else vtk / "transient_a3.vtm.series"
        raw = target.read_bytes() + b" "
    elif fault in {"wrong-patch", "wrong-time", "wrong-index", "unknown-field", "wrong-width", "wrong-count",
                   "wrong-geometry", "wrong-connectivity", "wrong-offsets", "duplicate-field", "different-patch-fields"}:
        if fault == "wrong-patch":
            raw = raw.replace(b"patch='airfoil'", b"patch='outlet'")
        elif fault == "wrong-time":
            raw = raw.replace(b"time='600.2457852066817'", b"time='600.2457852066818'")
        elif fault == "wrong-index":
            raw = raw.replace(b"index='76125'", b"index='76126'")
        elif fault in {"unknown-field", "different-patch-fields"}:
            raw = raw.replace(b"Name='omega'", b"Name='invented'" if fault == "unknown-field" else b"Name='T'")
        elif fault == "wrong-width":
            raw = raw.replace(b"Name='U' NumberOfComponents='3'", b"Name='U' NumberOfComponents='1'")
        elif fault == "wrong-count":
            raw = raw.replace(b"NumberOfPolys='1'", b"NumberOfPolys='2'")
        elif fault == "wrong-geometry":
            raw = raw.replace(b">0 0 0 1 0 0 0 1 0</DataArray>", b">0 0 0 2 0 0 0 1 0</DataArray>")
        elif fault == "wrong-connectivity":
            raw = raw.replace(b">0 2 1</DataArray>", b">0 1 2</DataArray>")
        elif fault == "wrong-offsets":
            raw = raw.replace(b">3</DataArray>", b">4</DataArray>")
        else:
            raw = raw.replace(b"</PointData>", b"<DataArray type='Float32' Name='p' format='ascii'>0 0 0</DataArray></PointData>")
    elif fault in {"traversal-index", "different-index-time", "different-index-reference", "duplicate-index", "patch-index-order",
                   "boundary-reference", "boundary-time", "boundary-patch-order"}:
        target = frame / "boundary.vtm" if fault.startswith("boundary-") else vtk / "transient_a3_76125.vtm"
        raw = target.read_bytes()
        if fault == "traversal-index":
            raw = raw.replace(b"transient_a3_76125/boundary/airfoil.vtp", b"../unrelated/airfoil.vtp")
        elif fault in {"different-index-time", "boundary-time"}:
            raw = raw.replace(b"600.246", b"600.247")
        elif fault == "boundary-reference":
            raw = raw.replace(b"boundary/inlet.vtp", b"boundary/airfoil.vtp")
        elif fault == "different-index-reference":
            raw = raw.replace(b"transient_a3_76125/internal.vtu", b"transient_a3_76126/internal.vtu")
        elif fault == "duplicate-index":
            raw = raw.replace(b"</Block>", b"<DataSet name='airfoil' file='transient_a3_76125/boundary/airfoil.vtp'/></Block>")
        else:
            raw = raw.replace(b"name='airfoil'", b"name='swap'").replace(b"name='inlet'", b"name='airfoil'").replace(b"name='swap'", b"name='inlet'")
    elif fault in {"mixed-index-orders", "unapproved-index-order", "internal-last"}:
        import re
        def reorder(path, names):
            body = path.read_bytes()
            datasets = re.findall(rb"<DataSet name='(?:airfoil|inlet|outlet)' file='[^']+' />", body)
            assert len(datasets) == 3
            by_name = {re.search(rb"name='([^']+)'", entry)[1].decode(): entry for entry in datasets}
            return body.replace(b"".join(datasets), b"".join(by_name[name] for name in names))
        target = vtk / "transient_a3_76125.vtm"
        if fault == "internal-last":
            raw = target.read_bytes()
            internal = re.search(rb"<DataSet name='internal' file='[^']+' />", raw)[0]
            raw = raw.replace(internal, b"").replace(b"</Block>", b"</Block>" + internal)
        else:
            names = ("inlet", "outlet", "airfoil") if fault == "mixed-index-orders" else ("outlet", "inlet", "airfoil")
            raw = reorder(target, names)
            if fault == "unapproved-index-order":
                boundary = frame / "boundary.vtm"
                boundary.write_bytes(reorder(boundary, names))
    elif fault in {"wrong-mesh", "wrong-time-source"}:
        target = solver / ("constant/polyMesh/faces" if fault == "wrong-mesh" else "600.2457852066817/uniform/time")
        raw = target.read_bytes() + b" "
    elif fault in {"running", "incomplete-count"}:
        status = json.loads((state.root / "status.json").read_bytes())
        status.update(state="running") if fault == "running" else status.update(completed_cases=7)
        _write_json(state.root / "status.json", status)
    else:
        payload = {
            "doctype": b"<!DOCTYPE VTKFile []>",
            "external-entity": b"<!DOCTYPE VTKFile [<!ENTITY x SYSTEM 'file:///never-read'>]>",
            "internal-entity": b"<!DOCTYPE VTKFile [<!ENTITY x 'expanded'>]>",
            "processing-instruction": b"<?untrusted payload?>",
            "cdata": b"<![CDATA[payload]]>",
            "nested-xml": b"<nested>" * 10 + b"</nested>" * 10,
            "malformed-xml": b"<broken>",
        }[fault]
        raw = raw.replace(b"<PolyData>", payload + b"<PolyData>")
        if fault in {"external-entity", "internal-entity"}:
            raw = raw.replace(b"</VTKFile>", b"&x;</VTKFile>")
        if fault in {"doctype", "external-entity", "internal-entity", "processing-instruction", "cdata"}:
            original_parse = proof.ET.fromstring
            def no_unsafe_parser(data, *args, **kwargs):
                assert b"<!" not in data and b"<?" not in data and b"&" not in data
                return original_parse(data, *args, **kwargs)
            monkeypatch.setattr(proof.ET, "fromstring", no_unsafe_parser)
    if fault not in {"extra-field", "extra-index", "extra-directory", "missing-boundary", "hardlink", "symlink", "running", "incomplete-count"}:
        assert raw != target.read_bytes(), fault
        target.write_bytes(raw)
    before = _retention_snapshot(state.root)
    result = state.call()
    assert "refused" in result, result
    assert _retention_snapshot(state.root) == before
    assert not (state.fence / ".retirement-intent").exists()
    assert all(path.is_file() for path in [*state.archive_paths, *state.originals, *state.scaled])


@pytest.mark.parametrize("worker_retirement_job", [{"vtk": True, "selected": True}, {"marchedRans": True}], indirect=True)
@pytest.mark.parametrize("interrupt", ["before-detach", "after-detach", "during-unlink", "after-unlink"])
def test_worker_retirement_vtk_seals_content_and_recovers_partial_unlink(worker_retirement_job, monkeypatch, interrupt):
    state = worker_retirement_job
    preview = state.call()["result"]
    apply = {**state.packet, **preview, "action": "apply"}
    recover = {**apply, "action": "recover"}
    staged, intent = state.fence / ".retiring", state.fence / ".retirement-intent"
    detach, remove = state.retirement._detach, shutil.rmtree
    def fail_detach(source, destination):
        if interrupt == "after-detach":
            detach(source, destination)
        raise InterruptedError()
    def fail_remove(folder):
        if interrupt == "during-unlink":
            case = folder / "cases/c0p05_u166"
            frame = "VTK/c0p05_u166_1500" if "ransTimes" in state.packet else "transient_a3/VTK/transient_a3_76125"
            (case / frame / "boundary/airfoil.vtp").unlink()
        else:
            remove(folder)
        raise InterruptedError()
    fail_remove.avoids_symlink_attacks = True
    with monkeypatch.context() as invocation:
        invocation.setattr(state.retirement, "_detach", fail_detach) if interrupt in {"before-detach", "after-detach"} else invocation.setattr(shutil, "rmtree", fail_remove)
        assert "refused" in state.call(apply)
    header = json.loads(intent.read_bytes().split(b"\n", 1)[0])
    assert header[0] == 2  # A v1 reader must refuse this content-sealed journal.
    if interrupt == "before-detach":
        assert "refused" in state.call(recover)
        assert state.call({**state.packet, **state.call()["result"], "action": "apply"})["result"]["status"] == "removed"
    else:
        assert state.call(recover)["result"]["status"] == "removed"
    assert not state.root.exists() and not staged.exists() and not intent.exists()
    assert all(path.is_file() for path in state.archive_paths)


@pytest.mark.parametrize("worker_retirement_job", [{"vtk": True}, {"marchedRans": True}], indirect=True)
@pytest.mark.parametrize("fault", ["live-content", "detached-content", "takeover"])
def test_worker_retirement_vtk_rechecks_sealed_bytes_and_owner(worker_retirement_job, monkeypatch, fault):
    from copy import deepcopy
    state = worker_retirement_job
    apply = {**state.packet, **state.call()["result"], "action": "apply"}
    frame = "VTK/c0p05_u166_1500" if "ransTimes" in state.packet else "transient_a3/VTK/transient_a3_76125"
    patch = Path("cases/c0p05_u166") / frame / "boundary/airfoil.vtp"
    if fault != "live-content":
        def interrupt(source, destination):
            original(source, destination)
            raise InterruptedError()
        original = state.retirement._detach
        with monkeypatch.context() as invocation:
            invocation.setattr(state.retirement, "_detach", interrupt)
            assert "refused" in state.call(apply)
        tree = state.fence / ".retiring"
        packet = {**apply, "action": "recover"}
    else:
        tree, packet = state.root, apply
    if fault == "takeover":
        packet = deepcopy(packet)
        packet["owner"]["job"][1] = "1"
    else:
        path = tree / patch
        st = path.stat()
        raw = path.read_bytes()
        changed = raw.replace(b">0.25", b">0.50", 1)
        assert changed != raw and len(changed) == len(raw)
        path.write_bytes(changed)
        os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns))
        if fault == "detached-content":
            # Conceal metadata changes to prove the content digest itself gates
            # recovery. Without v2's digest the old record would match and unlink.
            original_scan = os.scandir
            class Entry:
                def __init__(self, value):
                    self.value = value
                def __getattr__(self, key):
                    return getattr(self.value, key)
                def stat(self, **kwargs):
                    return st if self.value.path == str(path) else self.value.stat(**kwargs)
            class StableMetadataScan:
                # scandir is both an iterator and a context manager. Path.walk
                # iterates the original object; other consumers use __enter__'s
                # result. Preserve both contracts on Python 3.12 and 3.13.
                def __init__(self, directory):
                    self.entries = original_scan(directory)
                def __iter__(self):
                    return self
                def __next__(self):
                    return Entry(next(self.entries))
                def __enter__(self):
                    self.entries.__enter__()
                    return self
                def __exit__(self, *error):
                    return self.entries.__exit__(*error)
                def close(self):
                    self.entries.close()
            monkeypatch.setattr(os, "scandir", StableMetadataScan)
    before = _retention_snapshot(tree)
    assert "refused" in state.call(packet)
    assert _retention_snapshot(tree) == before
    assert all(path.is_file() for path in state.archive_paths)


@pytest.mark.parametrize("worker_retirement_job", [{"legacyAccepted": 2}, {"legacyAccepted": 8}], indirect=True)
def test_worker_retirement_explicit_legacy_rans_uses_actual_inventory_and_keeps_ordinary_refusal(worker_retirement_job):
    from copy import deepcopy
    state = worker_retirement_job
    count = len(state.packet["manifests"])
    assert len(state.originals) == count * 8 and not state.scaled
    assert not (state.root / ".stripped.json").exists()
    assert not any(state.root.glob("closed_progressive_*"))
    if count == 8:
        result = json.loads((state.root / "result.json").read_bytes())
        assert [point["aoa_deg"] for point in result["polars"][0]["points"]] == list(range(-5, 3))
        assert [point["aoa_deg"] for point in result["polars"][0]["attempts"]] == [0, 1, 2, -1, -2, -3, -4, -5]
    original = {p.relative_to(state.root).as_posix(): p.read_bytes() for p in state.root.rglob("*") if p.is_file()}
    fences = {p.name: p.read_bytes() for p in state.fence.iterdir()}
    ordinary = deepcopy(state.packet)
    ordinary.pop("kind")
    ordinary.pop("adoption")
    ordinary["ordinaryPlan"] = "1" * 64
    assert "refused" in state.call(ordinary)
    preview = state.call()["result"]
    assert preview["files"] == len(original) and preview["files"] > count * 8
    assert original == {p.relative_to(state.root).as_posix(): p.read_bytes() for p in state.root.rglob("*") if p.is_file()}
    assert not any(state.root.glob("closed_progressive_*"))
    removed = state.call({**state.packet, "action": "apply", "plan": preview["plan"]})["result"]
    assert removed == {**preview, "status": "removed"}
    assert not state.root.exists() and state.other.read_bytes() == b"another execution"
    assert fences == {p.name: p.read_bytes() for p in state.fence.iterdir()}
    assert all(p.is_file() for p in state.archive_paths)


def _legacy_unbundled_selected_packet(state):
    from copy import deepcopy
    from datetime import datetime, timezone
    import base64
    import hashlib
    import google_crc32c
    from airfoilfoam.legacy_closed_rans import inventory
    packet = deepcopy(state.packet)
    selected = []
    for index, original in enumerate(packet["originalMedia"][:16]):
        row = deepcopy(original)
        source = row["receipt"]["source"]
        native = source["path"].removeprefix(f"jobs/{state.root.name}/")
        path = native.replace("/images/", "/evidence/scaled_media/default_v1_zoom2/v8/")
        raw = state.png(2, 2, index + 101)
        _write(state.root / path, raw)
        digest = hashlib.sha256(raw).hexdigest()
        source.update(mediaId=f"00000000-0000-4000-8000-{9000+index:012d}",
                      path=f"jobs/{state.root.name}/{path}", sha256=digest, byteSize=len(raw))
        row["receipt"]["object"].update(sha256=digest, byteSize=len(raw),
            objectKey=f"worker-original-media/v1/sha256/{digest[:2]}/{digest}",
            crc32c=base64.b64encode(google_crc32c.Checksum(raw).digest()).decode())
        row["challengeId"] = f"00000000-0000-4000-8000-{10000+index:012d}"
        row["readback"] = {**deepcopy(row["receipt"]), "challengeId": row["challengeId"]}
        row["readback"]["object"]["verifiedAt"] = datetime.now(timezone.utc).isoformat()
        state.refresh_source(row)
        selected.append(row)
        proof = next(p for p in packet["manifests"] if path.startswith(p["directory"] + "/"))
        kept = next(m for m in proof["keepMedia"] if m["path"] == native)
        kept.update(id=source["mediaId"], resultId=source["remoteResultId"], attemptId=source["remoteAttemptId"],
                    path=path, sha256=digest, byteSize=len(raw))
    packet["selectedMedia"] = selected
    packet["selectedMediaInventory"] = [{key: row["receipt"]["source"][key] for key in
        ("mediaId", "path", "sha256", "byteSize", "mimeType", "remoteResultId", "remoteAttemptId")} for row in selected]
    packet["adoption"]["inventorySha256"] = inventory(state.root, packet["manifests"])["inventorySha256"]
    return packet


@pytest.mark.parametrize("worker_retirement_job", [{"legacyAccepted": 8}], indirect=True)
@pytest.mark.parametrize("fault", [None, "missing-selected", "missing-roster", "field-id", "receipt-owner",
    "db-owner", "origin", "stale-challenge", "changed-generation", "duplicate-challenge", "changed-bytes", "unknown-v8", "old-version"])
def test_worker_retirement_legacy_unbundled_v8_requires_exact_selected_field_and_original_owner(worker_retirement_job, fault):
    from copy import deepcopy
    state = worker_retirement_job
    packet = _legacy_unbundled_selected_packet(state)
    assert len(state.originals) == 64 and len(packet["selectedMedia"]) == 16
    assert all(b"scaled_media" not in path.read_bytes() for path in state.root.glob("cases/*/a*/evidence/evidence_manifest.json"))
    preview = state.call(packet)
    assert "result" in preview, preview
    plan = preview["result"]["plan"]
    if fault is None:
        removed = state.call({**packet, "action": "apply", "plan": plan})
        assert removed["result"]["status"] == "removed", removed
        assert not state.root.exists() and all(path.is_file() for path in state.archive_paths)
        return
    tail = packet["selectedMedia"][-1]
    source = tail["receipt"]["source"]
    relative = source["path"].removeprefix(f"jobs/{state.root.name}/")
    if fault == "missing-selected":
        packet["selectedMedia"] = []
        packet["selectedMediaInventory"] = []
    elif fault == "missing-roster":
        packet["selectedMediaInventory"].pop()
    elif fault == "field-id":
        # Both self-supplied receipt rosters still agree; only the independent
        # DB field/id keep-set can detect this swap within the same point.
        sibling = packet["selectedMedia"][-2]
        first_id = source["mediaId"]
        second_id = sibling["receipt"]["source"]["mediaId"]
        for row, media_id in ((tail, second_id), (sibling, first_id)):
            for key in ("receipt", "readback"):
                row[key]["source"]["mediaId"] = media_id
            state.refresh_source(row)
        packet["selectedMediaInventory"][-1]["mediaId"] = second_id
        packet["selectedMediaInventory"][-2]["mediaId"] = first_id
    elif fault == "receipt-owner":
        wrong = packet["selectedMedia"][0]["receipt"]["source"]
        for key in ("remoteResultId", "remoteAttemptId"):
            for value in (tail["receipt"], tail["readback"]):
                value["source"][key] = wrong[key]
            packet["selectedMediaInventory"][-1][key] = wrong[key]
        state.refresh_source(tail)
    elif fault == "db-owner":
        proof = next(p for p in packet["manifests"] if relative.startswith(p["directory"] + "/"))
        kept = next(row for row in proof["keepMedia"] if row["path"] == relative)
        kept["attemptId"] = packet["selectedMedia"][0]["receipt"]["source"]["remoteAttemptId"]
    elif fault == "origin":
        for key in ("receipt", "readback"):
            tail[key]["source"]["sourceInstanceId"] = "other-registered-instance"
        state.refresh_source(tail)
    elif fault == "stale-challenge":
        tail["readback"]["object"]["verifiedAt"] = "2025-01-01T00:00:00Z"
    elif fault == "changed-generation":
        tail["readback"]["object"]["generation"] = "7"
    elif fault == "duplicate-challenge":
        tail["challengeId"] = packet["originalMedia"][0]["challengeId"]
        tail["readback"]["challengeId"] = tail["challengeId"]
    elif fault == "changed-bytes":
        (state.root / relative).write_bytes(state.png(2, 2, 240))
    else:
        path = relative.replace("/v8/", "/v7/") if fault == "old-version" else relative.replace("/pressure", "/unknown-pressure")
        if path == relative:
            path = relative.rsplit("/", 1)[0] + "/unknown.png"
        _write(state.root / path, state.png(2, 2, 241))
    before = _retention_snapshot(state.root)
    for action in ("preview", "apply"):
        assert "refused" in state.call({**deepcopy(packet), "action": action, **({"plan": plan} if action == "apply" else {})})
        assert _retention_snapshot(state.root) == before
    assert not (state.fence / ".retirement-intent").exists() and not (state.fence / ".retiring").exists()


@pytest.mark.parametrize("worker_retirement_job", [{"legacyAccepted": 8, "missingPublication": True}], indirect=True)
def test_worker_retirement_legacy_rans_holds_old_roots_without_a_publication_lock(worker_retirement_job):
    state = worker_retirement_job
    before = {p.relative_to(state.root).as_posix(): p.read_bytes() for p in state.root.rglob("*") if p.is_file()}
    result = state.call()
    assert "refused" in result, result
    assert before == {p.relative_to(state.root).as_posix(): p.read_bytes() for p in state.root.rglob("*") if p.is_file()}
    assert not (state.root / ".publication.lock").exists()
    assert not (state.fence / ".retirement-intent").exists()
    assert not (state.fence / ".retiring").exists()


@pytest.mark.parametrize("worker_retirement_job", [{"legacyAccepted": 8}], indirect=True)
@pytest.mark.parametrize("fault", ["original", "initializer", "unknown-dictionary", "scaled", "missing-attempt",
    "failed-attempt", "stalled-attempt", "unsteady-attempt", "error-attempt", "false-urans", "missing-read", "missing-original-receipt", "science", "owner", "stale-read",
    "duplicate-point-aoa", "duplicate-attempt-aoa", "missing-point-record", "missing-attempt-record",
    "nonfinite-aoa", "wrong-aoa-type", "point-attempt-aoa-differ", "point-attempt-field-differ", "invalid-record-type"])
def test_worker_retirement_legacy_rans_holds_every_unverified_survivor(worker_retirement_job, fault):
    from copy import deepcopy
    state = worker_retirement_job
    packet = deepcopy(state.packet)
    preview = state.call()["result"]
    if fault == "original":
        state.originals[-1].write_bytes(state.originals[-1].read_bytes() + b"changed")
    elif fault == "initializer":
        path = next(state.root.glob("cases/*/pressure_initialization/*/original/0/T"))
        path.write_bytes(b"not the archived original")
    elif fault == "unknown-dictionary":
        _write(state.root / "cases/c0p05_u166/system/new/controlDict", b"unarchived")
    elif fault == "scaled":
        for version in (16, 22):
            _write(state.root / f"cases/c0p05_u166/a0/evidence/scaled_media/default_v1_zoom2/v{version}/pressure.png",
                   state.originals[5].read_bytes() + bytes([version]))
    elif fault in {"missing-attempt", "missing-read", "missing-original-receipt"}:
        packet[{"missing-attempt": "manifests", "missing-read": "readbacks",
                "missing-original-receipt": "originalMedia"}[fault]].pop()
    elif fault in {"failed-attempt", "stalled-attempt", "unsteady-attempt", "error-attempt", "false-urans"}:
        path = state.root / "result.json"
        value = json.loads(path.read_bytes())
        point = value["polars"][0]["attempts"][-1]
        point.update({
            "failed-attempt": {"converged": False, "error": "retained failed attempt"},
            "stalled-attempt": {"stalled": True},
            "unsteady-attempt": {"unsteady": True},
            "error-attempt": {"error": "retained solver failure"},
            "false-urans": {"method_key": "openfoam.urans"},
        }[fault])
        value["polars"][0]["points"] = value["polars"][0]["attempts"]
        _write_json(path, value)
    elif fault == "science":
        packet["scientificPoints"][-1]["cl"] = "99"
    elif fault == "owner":
        packet["owner"]["job"][1] = "1"
    elif fault == "stale-read":
        packet["readbacks"][-1]["verifiedAt"] = "2025-01-01T00:00:00Z"
    elif fault.startswith(("duplicate-", "missing-", "nonfinite-", "wrong-aoa", "point-attempt-", "invalid-record")):
        path = state.root / "result.json"
        value = json.loads(path.read_bytes())
        polar = value["polars"][0]
        if fault == "duplicate-point-aoa":
            polar["points"][1]["aoa_deg"] = polar["points"][0]["aoa_deg"]
        elif fault == "duplicate-attempt-aoa":
            polar["attempts"][1]["aoa_deg"] = polar["attempts"][0]["aoa_deg"]
        elif fault == "missing-point-record":
            polar["points"].pop()
        elif fault == "missing-attempt-record":
            polar["attempts"].pop()
        elif fault == "nonfinite-aoa":
            polar["points"][0]["aoa_deg"] = float("nan")
        elif fault == "wrong-aoa-type":
            polar["points"][0]["aoa_deg"] = str(polar["points"][0]["aoa_deg"])
        elif fault == "point-attempt-aoa-differ":
            polar["points"][0]["aoa_deg"] = 42
        elif fault == "point-attempt-field-differ":
            polar["points"][0]["cl"] = 0.44
        else:
            polar["points"][0] = list(polar["points"][0].values())
        _write_json(path, value)
    before = {p.relative_to(state.root).as_posix(): p.read_bytes() for p in state.root.rglob("*") if p.is_file()}
    for action in ("preview", "apply"):
        value = {**packet, "action": action, **({"plan": preview["plan"]} if action == "apply" else {})}
        assert "refused" in state.call(value)
    assert before == {p.relative_to(state.root).as_posix(): p.read_bytes() for p in state.root.rglob("*") if p.is_file()}
    assert not (state.fence / ".retirement-intent").exists() and not (state.fence / ".retiring").exists()
    assert not any(state.root.glob("closed_progressive_*"))


@pytest.mark.parametrize("worker_retirement_job", [{"legacyAccepted": 2}], indirect=True)
@pytest.mark.parametrize("interrupt", ["before-detach", "after-detach", "during-unlink", "after-unlink"])
def test_worker_retirement_legacy_rans_recovers_its_distinct_journal(worker_retirement_job, monkeypatch, interrupt):
    state = worker_retirement_job
    preview = state.call()["result"]
    apply = {**state.packet, **preview, "action": "apply"}
    recover = {**apply, "action": "recover"}
    staged = state.fence / ".retiring"
    intent = state.fence / ".retirement-intent"
    detach, remove = state.retirement._detach, shutil.rmtree
    def fail_detach(source, destination):
        if interrupt == "after-detach":
            detach(source, destination)
        raise InterruptedError()
    def fail_remove(folder):
        if interrupt == "during-unlink":
            (folder / "cases/c0p05_u166/a1/images/pressure.png").unlink()
        else:
            remove(folder)
        raise InterruptedError()
    fail_remove.avoids_symlink_attacks = True
    with monkeypatch.context() as invocation:
        invocation.setattr(state.retirement, "_detach", fail_detach) if interrupt in {"before-detach", "after-detach"} else invocation.setattr(shutil, "rmtree", fail_remove)
        assert "refused" in state.call(apply)
    assert intent.exists()
    header = json.loads(intent.read_bytes().split(b"\n", 1)[0])
    assert header[3] == {"kind": "legacy-closed-rans-retirement", **state.packet["adoption"]}
    if interrupt == "before-detach":
        assert "refused" in state.call(recover)
        assert state.call()["result"] == preview
        result = state.call(apply)
    else:
        if staged.exists():
            added = _write(staged / "unverified-new-evidence", b"preserve")
            assert "refused" in state.call(recover) and added.is_file()
            added.unlink()
        result = state.call(recover)
    assert result["result"] == {**preview, "status": "removed"}
    assert not state.root.exists() and not staged.exists() and not intent.exists()
    assert state.other.is_file() and all(path.is_file() for path in state.archive_paths)


@pytest.mark.parametrize("worker_retirement_job", ["closed-stripped-rans"], indirect=True)
def test_worker_retirement_closed_stripped_rans_keeps_all_attempts_and_originals_without_a_complete_media_proof(worker_retirement_job):
    from copy import deepcopy
    from airfoilfoam.closed_progressive_retention import reclaim_closed_progressive_files
    from airfoilfoam.retention import JobRetentionRefused

    state = worker_retirement_job
    packet = state.packet
    before = _retention_snapshot(state.root)
    fence = _retention_snapshot(state.fence)
    archives = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in state.archive_paths}
    assert len(packet["manifests"]) == len(packet["readbacks"]) == 8
    assert len(packet["originalMedia"]) == len(state.originals) == len(state.scaled) == 48
    assert "ordinaryPlan" not in packet
    result = json.loads((state.root / "result.json").read_bytes())
    attempts = result["polars"][0]["attempts"]
    assert len(attempts) == 8 and sum(attempt["converged"] is True for attempt in attempts) == 6
    assert all(read["restored"]["memberCount"] > 1 for read in packet["readbacks"])

    # Every actual archive has streamed through the native all-member restore,
    # and every original PNG has separate custody. Neither proves how an empty
    # RANS media set belongs to a rejected attempt under the current contract.
    with pytest.raises(JobRetentionRefused, match="point has no instantaneous image inventory"):
        reclaim_closed_progressive_files(state.root, packet["manifests"])

    # Omitting the two failed attempts, dropping their keep-sets, or calling
    # them URANS cannot turn the old strip marker into a complete proof.
    with pytest.raises(JobRetentionRefused, match="point (inventory differ|has no instantaneous image inventory)"):
        reclaim_closed_progressive_files(state.root, packet["manifests"][:6])
    partial = deepcopy(packet["manifests"])
    for proof in partial[6:]:
        proof.pop("keepMedia")
    with pytest.raises(JobRetentionRefused, match="incomplete media keep-set"):
        reclaim_closed_progressive_files(state.root, partial)
    wrong_method = deepcopy(packet["manifests"])
    for proof in wrong_method[6:]:
        proof["regime"] = "urans"
    with pytest.raises(JobRetentionRefused, match="URANS manifest does not own"):
        reclaim_closed_progressive_files(state.root, wrong_method)

    assert _retention_snapshot(state.root) == before
    assert _retention_snapshot(state.fence) == fence
    assert {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in state.archive_paths} == archives
    assert all(path.is_file() for path in [*state.originals, *state.scaled])
    assert state.other.read_bytes() == b"another execution"
    assert not (state.fence / ".retirement-intent").exists()
    assert not (state.root / "closed_progressive_duplicate_files.intent.json").exists()
    assert not (state.root / "closed_progressive_duplicate_files.complete.json").exists()


@pytest.mark.parametrize("worker_retirement_job", [{"cancelledPartial": 3}], indirect=True)
def test_worker_retirement_cancelled_partial_urans_retains_failed_attempts_and_removes_only_after_full_proof(worker_retirement_job):
    state = worker_retirement_job
    before = _retention_snapshot(state.root)
    fence = _retention_snapshot(state.fence)
    preview = state.call()["result"]
    assert preview["status"] == "planned" and preview["files"] > 0 and preview["allocatedBytes"] > 0
    assert _retention_snapshot(state.root) == before
    assert len(state.packet["manifests"]) == len(state.packet["readbacks"]) == 3
    assert len(state.packet["originalMedia"]) == 8
    applied = {**state.packet, **preview, "action": "apply"}
    removed = state.call(applied)["result"]
    assert removed == {**preview, "status": "removed"}
    assert not state.root.exists() and not (state.fence / ".retiring").exists()
    assert _retention_snapshot(state.fence) == fence
    assert state.other.read_bytes() == b"another execution"
    assert all(path.is_file() for path in state.archive_paths)


@pytest.mark.parametrize("worker_retirement_job", [{"cancelledPartial": 3}], indirect=True)
@pytest.mark.parametrize("fault", ["missing-attempt", "missing-original", "false-count", "point-status"])
def test_worker_retirement_cancelled_partial_holds_incomplete_evidence(worker_retirement_job, fault):
    from copy import deepcopy

    state = worker_retirement_job
    packet = deepcopy(state.packet)
    if fault == "missing-attempt":
        packet["manifests"].pop()
        packet["readbacks"].pop()
    elif fault == "missing-original":
        packet["originalMedia"].pop()
    elif fault == "false-count":
        status = json.loads((state.root / "status.json").read_bytes())
        status["completed_cases"] = 2
        _write_json(state.root / "status.json", status)
    else:
        packet["scientificPoints"][0]["status"] = "failed"
        packet["adoption"]["scientificSha256"] = hashlib.sha256(
            state.retirement._encode(packet["scientificPoints"])
        ).hexdigest()
    before = _retention_snapshot(state.root)
    result = state.call(packet)
    assert "refused" in result and "result" not in result
    assert _retention_snapshot(state.root) == before
    assert state.other.read_bytes() == b"another execution"


@pytest.mark.parametrize("worker_retirement_job", [{"vtk": True, "selected": True},
                                                  {"cancelledPartial": 3}], indirect=True)
@pytest.mark.parametrize("fault", ["lock-refused", "changed-file", "lost-authorization", "lost-commit"])
def test_worker_retirement_does_not_unlink_before_fence_commit(worker_retirement_job, fault):
    from contextlib import contextmanager

    state = worker_retirement_job
    before = _retention_snapshot(state.root)
    planned = state.call()["result"]
    packet = {**state.packet, **planned, "action": "apply"}
    detached = state.fence / ".retiring"
    journal = state.fence / ".retirement-intent"

    @contextmanager
    def interrupt(plan):
        assert plan == planned["plan"] and state.root.is_dir()
        if fault == "lock-refused":
            raise InterruptedError()
        if fault == "changed-file":
            (state.root / "late-file").write_bytes(b"additional evidence")
        def confirm():
            assert fault in ("lost-authorization", "lost-commit")
            if fault == "lost-authorization":
                raise InterruptedError()
        yield confirm
        assert fault == "lost-commit" and not state.root.exists()
        assert detached.is_dir() and journal.is_file()
        raise InterruptedError()

    with pytest.raises((InterruptedError, state.retirement.JobRetentionRefused)):
        state.retirement.retire(state.volume, packet, gate=interrupt)
    if fault == "lost-commit":
        assert journal.is_file() and detached.is_dir()
        assert hashlib.sha256(journal.read_bytes()).hexdigest() == planned["plan"]
        assert _retention_snapshot(detached) == before
        assert state.call({**packet, "action": "recover"})["result"] == {**planned, "status": "removed"}
        assert not journal.exists() and not detached.exists()
    else:
        assert state.root.is_dir() and not detached.exists() and not journal.exists()
        if fault == "changed-file":
            assert (state.root / "late-file").read_bytes() == b"additional evidence"
        else:
            assert _retention_snapshot(state.root) == before


@pytest.mark.parametrize("fault", ["reversed", "duplicate", "missing", "replacement", "rewrite", "mode",
                                   "hardlink", "retarget", "redirect-directory"])
def test_worker_retirement_locked_inventory_matches_original_proof(worker_retirement_job, monkeypatch, fault):
    state = worker_retirement_job
    native = state.retirement
    solver = state.root / "cases/c0p05_u166/transient_a7"
    _write(solver / "1/uniform/time", b"1")
    link = solver / "processor0/1/uniform"
    link.parent.mkdir(parents=True)
    link.symlink_to("../../1/uniform", target_is_directory=True)
    preview = state.call()
    assert "result" in preview, preview
    planned = preview["result"]
    packet = {**state.packet, **planned, "action": "apply"}
    journal, staged = state.fence / ".retirement-intent", state.fence / ".retiring"
    scan = os.scandir
    reached = []

    @contextlib.contextmanager
    def reordered(fd):
        with scan(fd) as entries:
            rows = list(entries)
            rows.reverse()
            if fault == "duplicate" and rows:
                rows.append(rows[0])
            yield iter(rows)

    @contextlib.contextmanager
    def gate(plan):
        assert plan == planned["plan"]
        reached.append(plan)
        original = native._entries(state.root, detached=True)
        mesh = state.mesh
        st = mesh.stat()
        if fault == "missing":
            mesh.unlink()
        elif fault == "replacement":
            _write(mesh.with_suffix(".new"), mesh.read_bytes()).replace(mesh)
        elif fault == "rewrite":
            mesh.write_bytes(b"x" * st.st_size)
            mesh.write_bytes(b"shared original mesh")
            os.utime(mesh, ns=(st.st_atime_ns, st.st_mtime_ns))
            assert mesh.stat().st_ctime_ns != st.st_ctime_ns
        elif fault == "mode":
            mesh.chmod(st.st_mode ^ 0o100)
        elif fault == "hardlink":
            os.link(mesh, state.volume / "foreign")
        elif fault == "retarget":
            link.unlink()
            link.symlink_to(state.other.parent, target_is_directory=True)
        elif fault == "redirect-directory":
            mesh.parent.rename(state.volume / "outside")
            mesh.parent.symlink_to(state.volume / "outside", target_is_directory=True)
        if fault == "hardlink":
            with pytest.raises(JobRetentionRefused):
                native._entries(state.root, detached=True)
        elif fault not in ("reversed", "duplicate"):
            assert native._entries(state.root, detached=True) != original

        def confirm():
            assert fault == "reversed" and not journal.exists()

        with monkeypatch.context() as patch:
            if fault in ("reversed", "duplicate"):
                patch.setattr(os, "scandir", reordered)
            yield confirm
        assert staged.is_dir() and hashlib.sha256(journal.read_bytes()).hexdigest() == plan

    if fault == "reversed":
        for extra_file, extra_bytes in ((1, 0), (0, 512)):
            snapshot = {}
            _, files, size = native._entries(state.root, detached=True, snapshot=snapshot)
            with pytest.raises(JobRetentionRefused):
                native._verify_inventory(state.root, packet["owner"], snapshot, files + extra_file, size + extra_bytes)
        assert native.retire(state.volume, packet, gate=gate) == {**planned, "status": "removed"}
        assert not state.root.exists()
    else:
        with pytest.raises((JobRetentionRefused, NotADirectoryError)):
            native.retire(state.volume, packet, gate=gate)
        assert state.root.is_dir()
    assert reached == [planned["plan"]] and not journal.exists() and not staged.exists()
    assert state.other.read_bytes() == b"another execution" and all(path.exists() for path in state.archive_paths)


def test_worker_retirement_locked_inventory_at_scale(tmp_path, capsys):
    """Compare the original detached digest walk with the locked walk on the same inodes."""
    import subprocess
    import sys

    root = tmp_path / "inventory"
    # Real directory entries and sparse fields exercise metadata at full scale
    # without allocating tens of GiB or relying on a particular storage speed.
    for rank in range(4):
        processor = root / "cases/c0p05_u166/transient_a1" / f"processor{rank}"
        processor.mkdir(parents=True)
        for index in range(10_000):
            folder = processor / str(index)
            folder.mkdir()
            for field in ("U", "p", "k", "omega"):
                with (folder / field).open("xb") as stream:
                    if field == "U" and index % 128 == 0:
                        stream.write(b"velocity")
                    stream.truncate(160 * 1024)
    # Fresh interpreters keep one variant's allocator/high-water mark out of the other.
    source = """
import json, sys, time
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from airfoilfoam import worker_retirement as native
root, original = Path(sys.argv[2]), sys.argv[3] == 'digest'
owner = {'job': native.inode(root)}
snapshot = None if original else {}
records, files, size = native._entries(root, snapshot=snapshot)
count = len(records)
if original:
    snapshot = records.copy()
result, body = native._seal(root.name, owner, 'a'*64, [], files, size, records)
if not original:
    del records
start, cpu = time.perf_counter(), time.process_time()
if original:
    assert native._entries(root, detached=True) == (snapshot, files, size)
else:
    native._verify_inventory(root, owner, snapshot, files, size)
    assert not snapshot
elapsed, used = time.perf_counter() - start, time.process_time() - cpu
peak = next(int(line.split()[1]) for line in Path('/proc/self/status').read_text().splitlines() if line.startswith('VmHWM:'))
print(json.dumps(dict(receipt=result, entries=count, elapsed=elapsed, cpu=used, peakKiB=peak)))
"""
    results = {}
    for mode in ("digest", "inventory"):
        run = subprocess.run([sys.executable, "-IB", "-c", source, Path(__file__).resolve().parents[1] / "src",
                              root, mode], check=True, capture_output=True, timeout=120)
        results[mode] = json.loads(run.stdout)
    assert results["inventory"]["receipt"] == results["digest"]["receipt"]
    assert results["inventory"]["entries"] == results["digest"]["entries"] == 200_007
    assert results["inventory"]["receipt"]["files"] == 160_000
    assert results["inventory"]["receipt"]["allocatedBytes"] > 0
    with capsys.disabled():
        print("Native locked inventory", json.dumps(results, sort_keys=True), flush=True)


@pytest.mark.parametrize("worker_retirement_job", [None, "failed-no-media", "accepted-rans",
    *(pytest.param({"pressure": variant}, id=variant)
      for variant in ("tail-1", "tail-2", "stock-1", "stock-2", "segmented-2")),
    pytest.param({"marchedRans": True, "encoding": "binary-split"}, id="marched-rans"),
    pytest.param({"angle": 0.125, "wireAngle": "0.125"}, id="fractional-angle"),
    pytest.param({"angle": 1e-6, "wireAngle": "0.000001"}, id="decimal-angle"),
    pytest.param({"angle": 1e-7, "wireAngle": "1e-7"}, id="exponent-angle"),
], indirect=True)
def test_worker_retirement_stdin_rechecks_all_archives_and_originals(worker_retirement_job):
    state = worker_retirement_job
    before = _retention_snapshot(state.root)
    fence = _retention_snapshot(state.fence)
    preview = state.call()["result"]
    assert preview["status"] == "planned" and preview["files"] > 0 and preview["allocatedBytes"] > 0
    assert _retention_snapshot(state.root) == before
    for original, scaled in zip(state.originals, state.scaled):
        assert original.read_bytes()[16:24] != scaled.read_bytes()[16:24]
        assert hashlib.sha256(original.read_bytes()).digest() != hashlib.sha256(scaled.read_bytes()).digest()
    applied = {**state.packet, **preview, "action": "apply"}
    result = state.call(applied)["result"]
    assert result == {**preview, "status": "removed"}
    assert not state.root.exists() and not (state.fence / ".retiring").exists()
    assert _retention_snapshot(state.fence) == fence and state.other.read_bytes() == b"another execution"
    assert all(path.is_file() for path in state.archive_paths)
    assert state.call({**applied, "action": "recover"})["result"] == result
    if "cases/c0p05_u166/pressure_initialization" in before:
        assert len(state.originals) == 8 and len(state.archive_paths) == 1
        destination = state.volume / "independent-readback"
        extract_verified_evidence_archive(state.archive_paths[0], destination, compression="zstd",
            expected_manifest=before["cases/c0p05_u166/a0/evidence/evidence_manifest.json"][1])
        tree = destination / "openfoam/pressure_initialization/c0p05_u166"
        prefix = "cases/c0p05_u166/pressure_initialization/"
        expected = {name.removeprefix(prefix): raw for name, (kind, raw) in before.items()
                    if name.startswith(prefix) and kind == "file"}
        assert len(expected) == 14
        assert {p.relative_to(tree).as_posix(): p.read_bytes() for p in tree.rglob("*") if p.is_file()} == expected
    if "ransTimes" in state.packet:
        # Re-read the canonical bytes even after removal of every live file.
        for index, (proof, path) in enumerate(zip(state.packet["manifests"], state.archive_paths, strict=True)):
            destination = state.volume / "independent-readback" / str(index)
            name = f"time_directories/{(index + 1) * 1500}/uniform/time"
            extract_verified_evidence_archive(path, destination, compression="zstd",
                expected_manifest=before[proof["directory"] + "/evidence_manifest.json"][1])
            assert (destination / name).read_bytes() == base64.b64decode(state.packet["ransTimes"][proof["brokeredUploadId"]])
            assert len(list((destination / "VTK").glob("*/internal.vtu"))) == index + 1


@pytest.mark.parametrize("worker_retirement_job", [
    pytest.param({"pressure": "tail-1", "pressureFault": fault}, id=fault)
    for fault in ("unknown", "refused", "role", "wrong-case", "wrong-source", "wrong-witness", "two-decisions", "duplicate-key",
                  "excluded", "partial")
] + [{"pressure": "segmented-2", "pressureFault": "missing-stock"}], indirect=True)
def test_worker_retirement_refuses_unowned_pressure_archive(worker_retirement_job):
    state = worker_retirement_job
    before = _retention_snapshot(state.root)
    assert "refused" in state.call()
    assert _retention_snapshot(state.root) == before
    assert not (state.fence / ".retirement-intent").exists()


@pytest.mark.parametrize("worker_retirement_job", [
    pytest.param({"finiteDFault": fault}, id=fault) for fault in ("missing", "role", "foreign", "guard")
], indirect=True)
def test_worker_retirement_refuses_unowned_finite_d_archive(worker_retirement_job):
    state = worker_retirement_job
    before = _retention_snapshot(state.root)
    refused = state.call()
    assert "finite D" in refused["refused"], refused
    assert _retention_snapshot(state.root) == before and not (state.fence / ".retirement-intent").exists()


@pytest.mark.parametrize("worker_retirement_job", ["finite-d"], indirect=True)
def test_worker_retirement_pins_finite_d_includes_before_detach(worker_retirement_job):
    state = worker_retirement_job
    packet = state.packet
    finite = packet["finiteD"]
    case, = (state.root / "cases").iterdir()
    initial = case / "0"
    patches = initial / "flux105"
    startup = json.loads(base64.b64decode(finite["startup"]))
    assert startup["execution_id"] == packet["job"]
    assert hashlib.sha256((state.root / "result.json").read_bytes()).hexdigest() == finite["resultSha256"]

    def held(value=packet):
        before = _retention_snapshot(state.root)
        assert "refused" in state.call(value)
        assert _retention_snapshot(state.root) == before
        assert not (state.fence / ".retirement-intent").exists()

    held({k: v for k, v in packet.items() if k != "finiteD"})
    for key in ("upload", "resultSha256", "pointSignature", "startup"):
        held({**packet, "finiteD": {**finite, key: "0" * 64}})
    for name in ("U", "phi", "flux105/U.patches", "flux105/phi.patches"):
        path = initial / name
        raw = path.read_bytes()
        assert hashlib.sha256(raw).hexdigest() == startup["startup_files"][name]
        path.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
        held()
        path.unlink()
        held()
        outside = _write(state.volume / ("copy-" + path.name), raw)
        for link in (path.hardlink_to, path.symlink_to):
            link(outside)
            held()
            path.unlink()
        path.write_bytes(raw)
    for extra in (patches / "p.patches", patches / "T", case / "U.patches", case / "pressure-initialization.json"):
        _write(extra, (patches / "U.patches").read_bytes())
        held()
        extra.unlink()
    for path in (state.root / "request.json", state.fence / ".submission-dispatching.json"):
        raw = path.read_bytes()
        entry = json.loads(raw)
        if path.name == "request.json":
            entry["airfoil"]["name"] += "-other"
        else:
            entry["request_sha256"] = "0" * 64
        _write_json(path, entry)
        held()
        path.write_bytes(raw)

    preview = state.call()
    assert "result" in preview, preview
    observed = _retention_snapshot(state.root)
    apply = {**packet, **preview["result"], "action": "apply"}
    patch = patches / "phi.patches"
    raw = patch.read_bytes()
    patch.write_bytes(raw + b"\n")
    held(apply)
    patch.write_bytes(raw)
    held(apply)  # restored bytes cannot reuse the previous inode/time seal
    apply.update(state.call()["result"])
    result = state.call(apply)["result"]
    assert result["status"] == "removed" and not state.root.exists()
    assert state.call({**apply, "action": "recover"})["result"] == result
    destination = state.volume / "independent-readback"
    extract_verified_evidence_archive(state.archive_paths[0], destination, compression="zstd",
        expected_manifest=observed[f"cases/{case.name}/a0/evidence/evidence_manifest.json"][1])
    for name in ("U.patches", "phi.patches"):
        assert (destination / "openfoam/fast_finite_d/0/flux105" / name).read_bytes() == (
            observed[f"cases/{case.name}/0/flux105/{name}"][1])


@pytest.mark.parametrize("worker_retirement_job", [{"pressure": "tail-1"}], indirect=True)
def test_worker_retirement_pins_exact_pressure_start_before_detach(worker_retirement_job):
    state = worker_retirement_job
    case = state.root / "cases/c0p05_u166"
    decision, = (case / "pressure_initialization").glob("*/rho-tail-subsonic-v1.json")
    receipt = decision.parent / "pressure-initialization.json"
    preview = state.call()
    assert "result" in preview, preview

    def held():
        before = _retention_snapshot(state.root)
        assert "refused" in state.call()
        assert "refused" in state.call({**state.packet, **preview["result"], "action": "apply"})
        assert _retention_snapshot(state.root) == before
        assert not (state.fence / ".retirement-intent").exists() and not (state.fence / ".retiring").exists()

    for path in (decision, receipt, case / receipt.name, decision.parent / "log.potentialFoam",
                 decision.parent / "original/0/T", decision.parent / "system/fvSchemes"):
        raw = path.read_bytes()
        path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
        held()
        path.unlink()
        held()
        path.write_bytes(raw)
    outside = _write(state.volume / "same-bytes", decision.read_bytes())
    decision.unlink()
    for link in (decision.symlink_to, decision.hardlink_to):
        link(outside)
        held()
        decision.unlink()
    decision.write_bytes(outside.read_bytes())
    for extra in (case / decision.name, decision.parent / "U", decision.parent / "system" / "p"):
        _write(extra, decision.read_bytes())
        held()
        extra.unlink()
    result_path = state.root / "result.json"
    raw = result_path.read_bytes()
    for fault in ("duplicate", "role", "source"):
        result = json.loads(raw)
        for rows in result["polars"][0]["points"], result["polars"][0]["attempts"]:
            artifacts = rows[0]["evidence_artifacts"]
            record, = (a for a in artifacts if a["path"].endswith("/" + decision.name))
            if fault == "duplicate":
                artifacts.append(record)
            elif fault == "role":
                record["role"] = "log"
            else:
                del rows[0]["fast_rho_tail_hold_guard"]
        _write_json(result_path, result)
        held()
        if fault == "source":
            decision.unlink()
            held()
            decision.write_bytes(outside.read_bytes())
    result_path.write_bytes(raw)
    assert state.call()["result"]["status"] == "planned"


@pytest.mark.parametrize("worker_retirement_job", [
    pytest.param({"marchedRans": True, "marchFault": fault}, id=fault)
    for fault in ("unpaired", "changed-prefix", "field", "mesh", "time-index")
], indirect=True)
def test_worker_retirement_marched_rans_requires_consistent_independent_archives(worker_retirement_job):
    state = worker_retirement_job
    before = _retention_snapshot(state.root)
    assert "refused" in state.call()
    assert _retention_snapshot(state.root) == before
    assert not (state.fence / ".retirement-intent").exists()


@pytest.mark.parametrize("worker_retirement_job", [{"marchedRans": True}], indirect=True)
def test_worker_retirement_marched_rans_refuses_unowned_and_incomplete_survivors(worker_retirement_job):
    state = worker_retirement_job
    case = state.root / "cases/c0p05_u166"
    vtk = case / "VTK"
    frame = vtk / "c0p05_u166_1500"
    assert len(state.originals) == 64 and not state.scaled
    assert len(list(case.glob("log.ransHold.*"))) == len(list(case.glob("system/ransHold/*/request.json"))) == 54
    assert len([p for p in vtk.rglob("*") if p.is_file()]) == 49
    assert list(case.glob("*/uniform/time")) == [case / "12000/uniform/time"]
    assert "result" in state.call()

    def held(packet=None):
        before = _retention_snapshot(state.root)
        assert "refused" in state.call(packet)
        assert _retention_snapshot(state.root) == before
        assert not (state.fence / ".retirement-intent").exists() and not (state.fence / ".retiring").exists()

    times = state.packet["ransTimes"]
    first, second = list(times)[:2]
    for invalid in ({key: value for key, value in times.items() if key != first},
                    {**times, first: times[second]}, {**times, first: times[first] + "!"},
                    {**times, first: base64.b64encode(base64.b64decode(times[first]) + b" ").decode()}):
        held({**state.packet, "ransTimes": invalid})
    held({**state.packet, "originalMedia": state.packet["originalMedia"][:-1]})
    held({**state.packet, "readbacks": state.packet["readbacks"][:-1]})
    for path in (case / "constant/polyMesh/pointZones", next(case.glob("log.ransHold.*")),
                 next(case.glob("system/ransHold/*/request.json")), case / "12000/uniform/time", case / "12000/U",
                 frame / "internal.vtu", vtk / "c0p05_u166.vtm.series", state.originals[0]):
        data = path.read_bytes()
        path.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
        held()
        path.write_bytes(data)
    for path, old, new in ((frame / "boundary/airfoil.vtp", b">0 1 3 1 2 3<", b">1 0 3 1 2 3<"),
                           (frame / "boundary.vtm", b"boundary/inlet.vtp", b"boundary/other.vtp"),
                           (vtk / "c0p05_u166_1500.vtm", b"_1500/internal", b"_3000/internal")):
        data = path.read_bytes()
        assert old in data
        path.write_bytes(data.replace(old, new))
        held()
        path.write_bytes(data)
    log = case / "log.simpleFoam"
    latest = log.read_bytes()
    log.write_bytes(b"Time = 1\nconverged steady solver\n")
    held()  # These are genuine archived bytes for the wrong angle.
    log.write_bytes(latest)
    for path in (vtk / "U", frame / "boundary/extra.vtp",
                 state.root / "meshes/c0p05" / ("recipe-" + "8" * 64) / "constant/polyMesh/pointZones",
                 case / "system/ransHold/foreign/controlDict"):
        _write(path, (case / "constant/polyMesh/pointZones").read_bytes())
        held()
        path.unlink()
    held()  # Even an empty foreign hold directory is outside this case's archived roster.
    (case / "system/ransHold/foreign").rmdir()
    path = next(case.glob("log.ransHold.*"))
    outside = state.volume / "unrelated-copy"
    path.rename(outside)
    held()
    path.symlink_to(outside)
    held()
    path.unlink()
    os.link(outside, path)
    held()
    path.unlink()
    outside.rename(path)
    assert "result" in state.call()


@pytest.mark.parametrize("worker_retirement_job", [
    {"selected": True, "oldScale": True},
    {"acceptedRans": True, "selected": True, "oldScale": True},
], indirect=True)
def test_worker_retirement_preserves_independent_native_and_registered_selected_sets(worker_retirement_job):
    state = worker_retirement_job
    before = _retention_snapshot(state.root)
    preview = state.call()["result"]
    assert _retention_snapshot(state.root) == before
    originals, selected = state.packet["originalMedia"], state.packet["selectedMedia"]
    assert len(originals) == len(selected) and len(originals) >= 8
    for original, presentation in zip(originals, selected):
        assert original["receipt"]["source"]["mediaId"] != presentation["receipt"]["source"]["mediaId"]
        assert original["receipt"]["source"]["sha256"] != presentation["receipt"]["source"]["sha256"]
    applied = {**state.packet, **preview, "action": "apply"}
    result = state.call(applied)["result"]
    assert result["status"] == "removed" and not state.root.exists()
    assert state.call({**applied, "action": "recover"})["result"] == result
    assert all(path.is_file() for path in state.archive_paths)
    assert state.other.read_bytes() == b"another execution"


@pytest.mark.parametrize("worker_retirement_job", [{"selected": True, "oldScale": True}], indirect=True)
@pytest.mark.parametrize("fault", [
    "missing-selected", "aliased-original", "shared-challenge", "foreign-attempt",
    "generation", "truncated-selected", "substituted-original", "old-scale", "retargeted-generation",
    "missing-kind", "unknown-kind", "missing-inventory",
])
def test_worker_retirement_independent_media_refusals_keep_both_sets(worker_retirement_job, fault):
    from copy import deepcopy
    state = worker_retirement_job
    packet = deepcopy(state.packet)
    selected = packet["selectedMedia"][0]
    if fault == "missing-kind":
        packet.pop("kind")
    elif fault == "unknown-kind":
        packet["kind"] = "unknown-selected-media-protocol"
    elif fault == "missing-inventory":
        packet.pop("selectedMediaInventory")
    elif fault == "retargeted-generation":
        packet.update(state.call()["result"], action="apply")
        for key in ("receipt", "readback"):
            selected[key]["object"]["generation"] = "9007199254740993999"
    elif fault == "missing-selected":
        packet["selectedMedia"].pop()
    elif fault == "shared-challenge":
        selected["challengeId"] = selected["readback"]["challengeId"] = packet["originalMedia"][0]["challengeId"]
    elif fault == "generation":
        selected["readback"]["object"]["generation"] = "9007199254740993999"
    elif fault == "truncated-selected":
        state.scaled[0].write_bytes(state.scaled[0].read_bytes()[:-1])
    elif fault == "substituted-original":
        packet["originalMedia"][0] = deepcopy(selected)
    else:
        for key in ("receipt", "readback"):
            source = selected[key]["source"]
            if fault == "aliased-original":
                source["mediaId"] = packet["originalMedia"][0]["receipt"]["source"]["mediaId"]
            elif fault == "foreign-attempt":
                source["remoteAttemptId"] = "00000000-0000-4000-8000-000000009999"
            elif fault == "old-scale":
                source["path"] = source["path"].replace("/v8/", "/v7/")
        state.refresh_source(selected)
    before, fence = _retention_snapshot(state.root), _retention_snapshot(state.fence)
    assert "refused" in state.call(packet)
    assert _retention_snapshot(state.root) == before and _retention_snapshot(state.fence) == fence
    assert all(path.is_file() for path in [*state.originals, *state.scaled, *state.archive_paths])
    assert not (state.fence / ".retirement-intent").exists()


@pytest.mark.parametrize("worker_retirement_job", [{"selected": True, "oldScale": True}], indirect=True)
def test_worker_retirement_dual_media_recovery_refuses_a_replaced_owner(worker_retirement_job, monkeypatch):
    from copy import deepcopy
    state = worker_retirement_job
    applied = {**state.packet, **state.call()["result"], "action": "apply"}
    real_remove = state.retirement.shutil.rmtree
    def interrupt(path, *args, **kwargs):
        if Path(path).name == ".retiring":
            raise OSError("isolated interruption after detach")
        return real_remove(path, *args, **kwargs)
    with monkeypatch.context() as invocation:
        invocation.setattr(state.retirement.shutil, "rmtree", interrupt)
        assert "refused" in state.call(applied)
    staged = state.fence / ".retiring"
    assert staged.is_dir() and not state.root.exists()
    before = _retention_snapshot(staged)
    recovery = {**applied, "action": "recover"}
    wrong = deepcopy(recovery)
    wrong["owner"]["job"][1] = str(int(wrong["owner"]["job"][1]) + 1)
    assert "refused" in state.call(wrong)
    assert _retention_snapshot(staged) == before
    assert state.call(recovery)["result"]["status"] == "removed"
    assert not staged.exists() and all(path.is_file() for path in state.archive_paths)


@pytest.mark.parametrize("worker_retirement_job", ["accepted-rans"], indirect=True)
@pytest.mark.parametrize("fault", [
    "unconverged", "string-convergence", "numeric-convergence", "stalled", "numeric-stalled",
    "unsteady", "numeric-unsteady", "error", "method", "urans-tag", "no-originals", "missing-original",
    "stale-archive", "missing-archive", "changed-generation", "signed-attempt", "changed-log", "foreign-log", "prior-strip-marker",
])
def test_worker_retirement_selected_rans_preserves_unaccepted_or_unowned_evidence(worker_retirement_job, fault):
    from copy import deepcopy
    state = worker_retirement_job
    packet = deepcopy(state.packet)
    changes = {"unconverged": ("converged", False), "string-convergence": ("converged", "true"),
               "numeric-convergence": ("converged", 1), "stalled": ("stalled", True),
               "numeric-stalled": ("stalled", 0), "unsteady": ("unsteady", True),
               "numeric-unsteady": ("unsteady", 0), "error": ("error", "non-converged diagnostic"),
               "method": ("method_key", "openfoam.urans")}
    if fault in changes:
        path = state.root / "result.json"
        result = json.loads(path.read_bytes())
        for collection in ("points", "attempts"):
            attempt = result["polars"][0][collection][0]
            key, value = changes[fault]
            attempt[key] = value
        _write_json(path, result)
    elif fault == "urans-tag":
        packet["manifests"][0]["regime"] = "urans"
    elif fault == "no-originals":
        packet.pop("originalMedia")
    elif fault == "missing-original":
        packet["originalMedia"].pop()
    elif fault == "stale-archive":
        packet["readbacks"][0]["verifiedAt"] = "2000-01-01T00:00:00Z"
    elif fault == "missing-archive":
        packet["readbacks"].pop()
    elif fault == "changed-generation":
        packet["originalMedia"][0]["readback"]["object"]["generation"] = "2"
    elif fault == "signed-attempt":
        row = packet["originalMedia"][0]
        for which in ("receipt", "readback"):
            row[which]["source"]["remoteAttemptId"] = "00000000-0000-4000-8000-000000000999"
        state.refresh_source(row)
    elif fault == "changed-log":
        log = state.root / "cases/c0p05_u166/log.simpleFoam"
        log.write_bytes(b"x" * log.stat().st_size)
    elif fault == "foreign-log":
        _write(state.root / "cases/foreign/log.simpleFoam", (state.root / "cases/c0p05_u166/log.simpleFoam").read_bytes())
    elif fault == "prior-strip-marker":
        _write_json(state.root / ".stripped.json", {"schemaVersion": 2, "complete": True,
                    "timestamp": "2025-01-01T00:00:00+00:00", "mode": "full", "keep_case_state": False,
                    "bytes_freed": 4096, "files_removed": 2, "dirs_removed": 1})
    else:
        raise AssertionError(fault)
    before, fence = _retention_snapshot(state.root), _retention_snapshot(state.fence)
    result = state.call(packet)
    assert "refused" in result and "result" not in result, fault
    assert _retention_snapshot(state.root) == before and _retention_snapshot(state.fence) == fence
    assert state.mesh.read_bytes() == b"shared original mesh" and all(path.is_file() for path in state.archive_paths)


def test_worker_retirement_original_challenges_refresh_without_changing_plan(worker_retirement_job):
    from copy import deepcopy
    from datetime import datetime, timezone
    state = worker_retirement_job
    preview = state.call()["result"]
    packet = deepcopy(state.packet)
    packet["originalMedia"].reverse()
    for index, row in enumerate(packet["originalMedia"]):
        row["challengeId"] = f"00000000-0000-4000-8000-{600 + index:012d}"
        row["readback"]["challengeId"] = row["challengeId"]
        row["readback"]["object"]["verifiedAt"] = datetime.now(timezone.utc).isoformat()
        row["receipt"]["object"]["verifiedAt"] = "2024-01-01T00:00:00Z"
    assert state.call(packet)["result"] == preview
    applied = {**packet, **preview, "action": "apply"}
    before, fence = _retention_snapshot(state.root), _retention_snapshot(state.fence)
    for path in (state.root / ".execute.lock", state.root / ".publication.lock", state.fence / ".submission.lock"):
        with path.open("rb") as held:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            assert "refused" in state.call(applied)
        assert _retention_snapshot(state.root) == before and _retention_snapshot(state.fence) == fence
    assert state.call(applied)["result"] == {**preview, "status": "removed"}


@pytest.mark.parametrize("pin", ["generation", "bucket", "mediaId", "assignmentSignature", "sourceInstanceId"])
def test_worker_retirement_plan_pins_immutable_original_custody(worker_retirement_job, pin):
    from copy import deepcopy
    state = worker_retirement_job
    preview = state.call()["result"]
    packet = deepcopy(state.packet)
    rows = packet["originalMedia"] if pin in ("assignmentSignature", "sourceInstanceId") else packet["originalMedia"][:1]
    for row in rows:
        for which in ("receipt", "readback"):
            if pin in ("generation", "bucket"):
                row[which]["object"][pin] = "2" if pin == "generation" else "new-custody-bucket"
            else:
                row[which]["source"][pin] = ("b" * 64 if pin == "assignmentSignature" else
                    "new-worker-instance" if pin == "sourceInstanceId" else "00000000-0000-4000-8000-000000000999")
        state.refresh_source(row)
    before, fence = _retention_snapshot(state.root), _retention_snapshot(state.fence)
    assert "refused" in state.call({**packet, **preview, "action": "apply"})
    assert _retention_snapshot(state.root) == before and _retention_snapshot(state.fence) == fence
    changed = state.call(packet)["result"]
    assert changed["plan"] != preview["plan"] and changed["files"] == preview["files"]


@pytest.mark.parametrize("fault", [
    "missing-media", "duplicate-media", "wrong-challenge", "duplicate-challenge", "stale-media", "future-media",
    "changed-generation", "numeric-generation", "oversized-generation", "wrong-crc", "source-digest", "changed-source",
    "signed-attempt", "signed-result", "signed-point", "signed-report", "signed-sequence", "signed-solver", "signed-promise",
    "origin-instance", "origin-assignment", "scaled-substitution", "thumbnail-as-original", "wrong-mime",
    "missing-archive", "duplicate-archive", "wrong-members", "wrong-member-set", "archive-generation", "archive-content", "stale-archive",
    "unknown-media", "changed-original", "hardlinked-original", "symlinked-original", "running", "active-child", "cpu-owner",
    "incomplete-count", "driver-mismatch", "non-urans", "failed-without-error", "new-recovery", "oversized-angle", "non-finite-angle",
])
def test_worker_retirement_original_custody_refuses_before_writing(worker_retirement_job, fault):
    from copy import deepcopy
    state = worker_retirement_job
    packet = deepcopy(state.packet)
    row = packet["originalMedia"][0]
    if fault == "missing-media":
        packet["originalMedia"].pop()
    elif fault == "duplicate-media":
        packet["originalMedia"][-1] = deepcopy(row)
    elif fault == "wrong-challenge":
        row["readback"]["challengeId"] = "00000000-0000-4000-8000-000000000999"
    elif fault == "duplicate-challenge":
        packet["originalMedia"][1]["challengeId"] = row["challengeId"]
        packet["originalMedia"][1]["readback"]["challengeId"] = row["challengeId"]
    elif fault in {"stale-media", "future-media"}:
        row["readback"]["object"]["verifiedAt"] = "2000-01-01T00:00:00Z" if fault == "stale-media" else "2100-01-01T00:00:00Z"
    elif fault in {"changed-generation", "numeric-generation", "oversized-generation", "wrong-crc"}:
        key, value = {"changed-generation": ("generation", "2"), "numeric-generation": ("generation", 2**64 - 2),
                      "oversized-generation": ("generation", str(2**64)), "wrong-crc": ("crc32c", "AAAAAA==")}[fault]
        row["readback"]["object"][key] = value
    elif fault == "source-digest":
        row["readback"]["sourceSha256"] = "0" * 64
    elif fault == "changed-source":
        row["readback"]["source"]["sourceInstanceId"] = "different-origin"
    elif fault in {"oversized-angle", "non-finite-angle"}:
        row["receipt"]["source"]["aoaDeg"] = 10**400 if fault == "oversized-angle" else float("nan")
    elif fault.startswith("signed-") or fault.startswith("origin-") or fault == "wrong-mime":
        key = {"signed-attempt": "remoteAttemptId", "signed-result": "remoteResultId", "signed-point": "pointSignature",
               "signed-report": "reportSignature", "signed-sequence": "sequence", "signed-solver": "solverId",
               "signed-promise": "promiseId", "origin-instance": "sourceInstanceId", "origin-assignment": "assignmentSignature",
               "wrong-mime": "mimeType"}[fault]
        old = row["receipt"]["source"][key]
        value = (99 if key == "sequence" else "video/mp4" if key == "mimeType" else
                 "b" * 64 if len(str(old)) == 64 else "00000000-0000-4000-8000-000000000999")
        for which in ("receipt", "readback"):
            row[which]["source"][key] = value
            if key == "mimeType":
                row[which]["object"][key] = value
        state.refresh_source(row)
    elif fault in {"scaled-substitution", "thumbnail-as-original"}:
        raw = state.scaled[0].read_bytes()
        for which in ("receipt", "readback"):
            source, obj = row[which]["source"], row[which]["object"]
            source.update(sha256=hashlib.sha256(raw).hexdigest(), byteSize=len(raw))
            if fault == "scaled-substitution":
                source["path"] = f"jobs/{state.root.name}/{state.scaled[0].relative_to(state.root).as_posix()}"
            obj.update(sha256=source["sha256"], byteSize=len(raw),
                       objectKey=f"worker-original-media/v1/sha256/{source['sha256'][:2]}/{source['sha256']}")
        state.refresh_source(row)
    elif fault == "missing-archive":
        packet["readbacks"].pop()
    elif fault == "duplicate-archive":
        packet["readbacks"][-1] = deepcopy(packet["readbacks"][0])
    elif fault == "wrong-members":
        packet["readbacks"][0]["restored"]["memberCount"] -= 1
    elif fault == "wrong-member-set":
        packet["readbacks"][0]["restored"]["memberSetSha256"] = "0" * 64
    elif fault == "archive-generation":
        packet["readbacks"][0]["generation"] = "2"
    elif fault == "archive-content":
        packet["readbacks"][0]["storedSha256"] = "0" * 64
    elif fault == "stale-archive":
        packet["readbacks"][0]["verifiedAt"] = "2000-01-01T00:00:00Z"
    elif fault == "unknown-media":
        _write(state.originals[0].parent / "unowned.png", b"unique original")
    elif fault == "changed-original":
        state.originals[0].write_bytes(b"changed original")
    elif fault == "hardlinked-original":
        os.link(state.originals[0], state.volume / "another-owner.png")
    elif fault == "symlinked-original":
        state.originals[0].unlink()
        state.originals[0].symlink_to(state.scaled[0])
    elif fault in {"running", "active-child", "cpu-owner", "incomplete-count"}:
        path = state.root / "status.json"
        status = json.loads(path.read_bytes())
        key, value = {"running": ("state", "running"), "active-child": ("active_pids", [12345]),
                      "cpu-owner": ("cpu_tokens_held", 1), "incomplete-count": ("completed_cases", 7)}[fault]
        _write_json(path, {**status, key: value})
    elif fault in {"driver-mismatch", "non-urans", "failed-without-error"}:
        path = state.root / "result.json"
        result = json.loads(path.read_bytes())
        polar = result["polars"][0]
        if fault == "driver-mismatch":
            polar["points"][-1]["converged"] = False
        else:
            key, value = ("method_key", "openfoam.rans") if fault == "non-urans" else ("error", None)
            for collection in ("points", "attempts"):
                polar[collection][0][key] = value
        _write_json(path, result)
    elif fault == "new-recovery":
        packet.update(action="recover", plan="a" * 64, files=1, allocatedBytes=1)
    else:
        raise AssertionError(fault)
    before, fence = _retention_snapshot(state.root), _retention_snapshot(state.fence)
    result = state.call(packet)
    assert "refused" in result and "result" not in result, fault
    assert _retention_snapshot(state.root) == before and _retention_snapshot(state.fence) == fence
    assert state.mesh.read_bytes() == b"shared original mesh" and all(path.is_file() for path in state.archive_paths)
    assert state.other.read_bytes() == b"another execution"


@pytest.mark.parametrize("interrupt", ["before-detach", "after-detach", "during-unlink", "after-unlink"])
def test_worker_retirement_recovers_only_the_pinned_tree(tmp_path, monkeypatch, interrupt):
    """The DB/HTTP suite exercises archive custody. Here interrupt each filesystem boundary."""
    import airfoilfoam.worker_retirement as retirement
    from airfoilfoam.retention import JobRetentionRefused

    job = "51a633fb-a503-4ead-a1ee-136963c4a59e"
    root = tmp_path / "jobs" / job
    fence = tmp_path / "submissions" / job
    lock = _write(root / ".execute.lock", b"")
    publication = _write(root / ".publication.lock", b"")
    registration = _write(fence / ".submission.lock", b"")
    for state in ("accepted", "dispatching"):
        _write_json(fence / f".submission-{state}.json",
                    {"job_id": job, "state": state, "version": 1, "recorded_at": "2026-01-01",
                     "request_sha256": "1" * 64})
    before = _retention_snapshot(fence)
    case = root / "cases/foil/transient_a0"
    velocity = _write(case / "processor0/1/U", b"rank-local field")
    _write(case / "1/uniform/time", b"1")
    (case / "processor0/1/uniform").symlink_to("../../1/uniform", target_is_directory=True)
    other = _write(root.parent / "other/keep", b"other job")
    owner = {"jobs":retirement.inode(root.parent), "job":retirement.inode(root), "lock":retirement.inode(lock)}
    base = {"action":"preview", "job":job, "owner":owner, "ordinaryPlan":"a"*64}
    monkeypatch.setattr(retirement, "_scientific", lambda path, packet: None)
    for path in (lock, publication, registration):
        with path.open("rb") as held:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with pytest.raises(BlockingIOError):
                retirement.retire(tmp_path, base)
    unknown = _write(case / "unique-record.bin", b"not disposable")
    with pytest.raises(JobRetentionRefused, match="unidentified"):
        retirement.retire(tmp_path, base)
    unknown.unlink()
    link = case / "constant/polyMesh"
    link.parent.mkdir()
    link.symlink_to(other.parent, target_is_directory=True)
    with pytest.raises(JobRetentionRefused, match="external"):
        retirement.retire(tmp_path, base)
    link.unlink()
    preview = retirement.retire(tmp_path, base)
    assert preview["allocatedBytes"] > 0 and preview["files"] > 0
    assert _retention_snapshot(fence) == before and velocity.exists()
    velocity.write_bytes(b"changed")
    with pytest.raises(JobRetentionRefused, match="changed"):
        retirement.retire(tmp_path, {**base, "action":"apply", "plan":preview["plan"]})
    preview = retirement.retire(tmp_path, base)
    apply = {**base, **preview, "action":"apply"}
    recover = {**apply, "action":"recover"}
    staged = fence / ".retiring"
    intent = fence / ".retirement-intent"
    # Python 3.11's TemporaryFile can give us a non-linkable inode on HZ.
    # Exercise physical publication and refusal to overwrite before detach.
    retirement._publish_journal(intent, b"preserve")
    with pytest.raises(FileExistsError):
        retirement._publish_journal(intent, b"wrong")
    assert intent.read_bytes() == b"preserve"
    intent.unlink()
    detach, remove = retirement._detach, shutil.rmtree
    def fail_detach(src, dst):
        if interrupt == "after-detach":
            detach(src, dst)
        raise InterruptedError()
    def fail_remove(folder):
        assert folder == staged and not root.exists()
        if interrupt == "during-unlink":
            (folder / velocity.relative_to(root)).unlink()
        else:
            remove(folder)
        raise InterruptedError()
    fail_remove.avoids_symlink_attacks = True
    with monkeypatch.context() as m:
        if interrupt in {"before-detach", "after-detach"}:
            m.setattr(retirement, "_detach", fail_detach)
        else:
            m.setattr(shutil, "rmtree", fail_remove)
        with pytest.raises(InterruptedError):
            retirement.retire(tmp_path, apply)
    assert intent.exists()
    with pytest.raises(JobRetentionRefused):
        retirement.retire(tmp_path, {**recover, "plan":"0"*64})
    if interrupt == "before-detach":
        with pytest.raises(JobRetentionRefused, match="fresh"):
            retirement.retire(tmp_path, recover)
        assert retirement.retire(tmp_path, base) == preview
        result = retirement.retire(tmp_path, apply)
    else:
        if staged.exists():
            unknown = _write(staged / "new", b"new evidence")
            with pytest.raises(JobRetentionRefused, match="unverified"):
                retirement.retire(tmp_path, recover)
            assert unknown.is_file()
            unknown.unlink()
        result = retirement.retire(tmp_path, recover)
    assert result == {**preview, "status":"removed"}
    assert retirement.retire(tmp_path, recover) == result
    assert not root.exists() and not staged.exists() and not intent.exists()
    assert _retention_snapshot(fence) == before and other.read_bytes() == b"other job"


def test_cancelled_compare_diagnostic_is_bounded_and_body_free():
    import runpy

    m = runpy.run_path(str(Path(__file__).parents[1] / "scripts/deploy/retire-cancelled-delivered-hz.py"))
    point, signed_report, worker_report = "a" * 64, "b" * 64, "c" * 64
    hub_point = {
        "diagnostic": {"version": 1}, "point": point, "seq": 3, "report": signed_report,
        "sourceCase": "condition", "sourceAlpha": 1, "method": "openfoam.rans",
        "copies": [{"seq": 3, "report": signed_report, "reportBody": {"private": "signed"}}],
        "verified": {"point": {"case_slug": "condition", "aoa_deg": 1, "method_key": "openfoam.rans"},
                     "report": {"private": "signed"},
                     "copies": [{"seq": 3, "report": signed_report, "reportBody": {"private": "signed"}}],
                     "projection": {"error": "signed"}},
    }
    worker_point = {
        "case": "condition", "alpha": 1, "method": "openfoam.rans", "failure": "material_domain",
        "point": point, "seq": 3, "reportedSeq": 3, "report": worker_report,
        "diagnostic": {"version": 1}, "attempt": {"projection": {"error": "worker"}},
        "copies": [{"seq": 3, "report": worker_report, "staged": "d" * 64,
                    "reportBody": {"private": "worker"}}],
    }
    result = m["compare_diagnostic"]("00000000-0000-0000-0000-000000000001",
        ["failed", 1, "p", [hub_point], None], ["failed", 1, "p", [worker_point], None], lambda _: [])
    assert {"copy-signature", "staging-signature", "report-body", "projection-fields"} <= \
        set(result["mismatches"][0]["categories"])
    assert "private" not in str(result)


def _cancelled_delivered_preservation(module, job, result, assignment, *, count=None):
    """Pin the exact fixture result bytes for native workspace preservation checks."""
    if count is None:
        count = sum(len(polar['attempts']) for polar in result['polars'])
    report = dict(executionId=job, assignmentSignature=assignment, sequence=3,
                  solverId=module['N']['SOLVER'], promiseId=job,
                  status=dict(state=result['state'], completed_cases=count), result=result)
    text = json.dumps(report, separators=(',', ':'), allow_nan=False)
    raw = text.encode()
    sha = hashlib.sha256(raw).hexdigest()
    pin = dict(sourceKind='remote', sequence=3, contentSignature='c'*64,
               member=sha, memberSize=len(raw), assignmentSignature=assignment,
               solverId=module['N']['SOLVER'], promiseId=job, preserveOriginalText=True,
               archiveIdentity=dict(storedSha256=sha, storedByteSize=len(raw),
                                    reportSha256=sha, reportByteSize=len(raw)))
    receipt = {key: pin[key] for key in ('sourceKind', 'archiveIdentity', 'member', 'memberSize',
                                        'sequence', 'contentSignature')}
    return dict(pin=pin, cloud=dict(checked=1, bytes=len(raw), reports=[dict(originalText=text)],
                receipts=[receipt], projections=[dict(sourceKind='remote')]))


def _assert_workspace_preservation_hold(module, root, invoke, paths):
    before = _retention_snapshot(root)
    with pytest.raises(module['WorkspacePreservationError']) as refused:
        invoke()
    diagnostics = refused.value.diagnostics
    assert diagnostics['kind'] == 'workspace-preservation' and diagnostics['complete'] is True
    assert set(paths) <= {item['path'] for item in diagnostics['examples']}
    assert _retention_snapshot(root) == before


def test_cancelled_discard_binds_all_reported_attempts_and_refuses_extra_local_archives(tmp_path, monkeypatch):
    import runpy
    m = runpy.run_path(str(Path(__file__).parents[1] / "scripts/deploy/retire-cancelled-delivered-hz.py"))
    job = "e07a1045-dfa6-4b93-b06a-67498a801328"
    sig = "b" * 64
    diagnostic = {"version": 2, "kind": "retained-progressive-diagnostic", "failureKind": "hard_solver",
                  "executionId": job, "sequence": 8, "pointContentSignature": sig,
                  "reportContentSignature": "c" * 64}
    signed = {"diagnostic": diagnostic, "point": sig, "seq": 8, "report": "c" * 64,
              "member": "a" * 64, "memberSize": 700, "history": None}
    source = {"diagnostic": diagnostic, "point": sig, "seq": 8, "report": "c" * 64,
              "case": "c1", "alpha": -2, "method": "openfoam.urans", "remote": job,
              "failure": "hard_solver"}
    failure = {"case_slug": "c1", "aoa_deg": -2, "method_key": source["method"], "converged": False,
               "failure_disposition": "hard_solver", "error": "solver failed", "evidence_artifacts": []}
    physical = {"chord": 1, "speed": 30, "reynolds": 2000000, "mach": None}
    signed["verified"] = {"point": failure, "polar": physical, "report": {"result": {}}}
    assert m["complete_inventory"]([signed], 1, True)
    assert not m["complete_inventory"]([signed, signed], 2, True)
    assert not m["complete_inventory"]([], 1, True)
    def report(points):
        return ["failed", 1, job, points, None]
    with pytest.raises(ValueError, match="diagnostic receipt"):
        m["compare"](job, report([signed]), report([dict(source, seq=7)]))
    empty = m["compare"](job, report([signed]), report([source]))
    diagnostic_root = tmp_path / "diagnostics" / job
    def verify_diagnostic(**changes):
        candidate = dict(failure, **changes)
        _write_json(diagnostic_root / "result.json", {"job_id": job, "state": "failed",
                    "polars": [{**physical, "points": [candidate], "attempts": [candidate]}]})
        return m["scientific"](diagnostic_root, "failed", empty)
    assert verify_diagnostic() == set()
    for fields in ({"cl": 0.0}, {"evidence_artifacts": [{"kind": "manifest"}]}, {"force_history": [1.1]}):
        with pytest.raises(ValueError, match="scientific output"):
            verify_diagnostic(**fields)
    assert "progressive_report_archive_members" in m["diagnostics_sql"]([[job, sig]], True)
    assert "a.cl IS NULL" in m["diagnostics_sql"]([[job, sig]], False)
    for hub in (True, False):
        sql = m["locked_sql"]([[job, sig]], hub)
        assert all(x in sql for x in ("engine_state", "FOR UPDATE OF j SKIP LOCKED", "sim_job_id",
                   "progressive_cfd_budget_extensions", "progressive_historical_raw_archives", "continue_from",
                   "solver_evidence_incomplete_quarantines", "result_media", "valid_for_polar IS NOT FALSE"))
        proof = m["points_sql"]([[job, sig]], hub)
        assert ("b.generation=u.generation" if hub else "w.assignment_signature=c.signature") in proof
        assert "child.outcome='running'" in sql and "o.ingest_lease_token IS NULL" in sql
        if hub:
            assert "checkpoint.state NOT IN ('consumed','exhausted')" in sql
            assert "retained_unit.active_seconds < retained_unit.active_budget_seconds" in sql
            assert "source_result.sim_job_id=j.id" in sql
        else:
            assert "signed-sibling-working-files" in sql and "x.source_engine_job_id=j.id::text" in sql
    with pytest.raises(ValueError):
        m["roster"]([[job, sig], [job, sig]])
    root = tmp_path / "jobs" / job
    fence = tmp_path / "submissions" / job
    for name in ("accepted", "cancelled"):
        _write_json(fence / f".submission-{name}.json", {"state": name, "execution_id": job})
    _write(fence / ".submission.lock", b"")
    _write(root / ".execute.lock", b"")
    _write_json(root / "request.json", {"execution_id": job})
    _write_json(root / "status.json", {"job_id": job, "state": "cancelled", "active_pids": [], "completed_cases": 1})
    recipe = root / "meshes" / "real" / ("recipe-" + "a" * 64)
    mesh = recipe / "constant" / "polyMesh"
    _write(mesh / "faces", b"mesh faces")
    case = root / "cases" / "c1"
    constant = case / "constant"
    constant.mkdir(parents=True)
    (constant / "polyMesh").symlink_to(f"/data/airfoilfoam/jobs/{job}/" + mesh.relative_to(root).as_posix())
    evidence = case / "a0/evidence"
    # Native reclaim already removed the unpacked copy; its exact mesh member
    # remains declared in the archived manifest and present in the shared mesh.
    mesh_member = mesh / "faces"
    manifest = _write_json(evidence / "evidence_manifest.json", {
        "casePath": f"/data/airfoilfoam/jobs/{job}/cases/c1", "postPath": f"/data/airfoilfoam/jobs/{job}/cases/c1",
        "aoaDeg": -2, "methodKey": "openfoam.urans", "files": [
            {"path": "openfoam/constant/polyMesh/faces", "byteSize": mesh_member.stat().st_size,
             "sha256": hashlib.sha256(mesh_member.read_bytes()).hexdigest()}], "media": {}})
    p = {"manifestSize": manifest.stat().st_size, "manifest": hashlib.sha256(manifest.read_bytes()).hexdigest(),
         "sha": "a" * 64, "size": 475, "hmac": "e" * 64, "receipt": {"version": 1},
         "method": "openfoam.urans", "history": None}
    auth = {"caseSlug": "c1", "jobId": job, "evidenceBase": "a0/evidence",
            "receiptHmac": p["hmac"], "receipt": p["receipt"]}
    _write_json(evidence / "brokered_hub_binding.database.json", {
        "authorization": auth, "state": "hub_progressive_custody"})
    intent = {"kind": "brokered-local-evidence-reclaim-intent", "authorization": auth,
              "plannedBytes": 475, "paths": [{"name": "engine_evidence.tar.zst", "byteSize": 475}]}
    _write_json(evidence / "brokered_local_reclaim.intent.json", intent)
    _write_json(evidence / "brokered_local_reclaim.json", {
        "authorization": auth, "intentSha256": m["digest"](intent), "state": "complete",
        "deletedPaths": ["engine_evidence.tar.zst"], "bytesDeleted": 475})
    attempt = {"case_slug": "c1", "aoa_deg": -2, "converged": False, "method_key": p["method"],
               "evidence_artifacts": [
                   {"path": "a0/evidence/evidence_manifest.json", "sha256": p["manifest"],
                    "byte_size": p["manifestSize"], "kind": "manifest"},
                   {"path": "a0/evidence/engine_evidence.tar.zst", "sha256": p["sha"],
                    "byte_size": p["size"], "kind": "engine_bundle"}]}
    result = {"job_id": job, "state": "cancelled", "polars": [{"points": [attempt], "attempts": [attempt]}]}
    _write_json(root / "result.json", result)
    preservation = _cancelled_delivered_preservation(m, job, result, sig)
    args = (tmp_path, job, "cancelled", {("c1", -2): p}, sig, set(), lambda: True)
    def check(apply=False, expected=None):
        return m["retire"](*args, apply, expected, preservation=preservation)
    sibling = {"planSha256": "c" * 64, "files": 4, "bytes": 157, "preservedSolver": {}}
    marker = _write_json(root / "closed_progressive_sibling_files.complete.json", {
        "job_id": job, "plan": sibling["planSha256"], "files": 4, "bytes": 157, "preservedSolver": {}})
    assert m["retire"](*args, False, None, sibling, preservation=preservation)["plan"]
    with pytest.raises(ValueError, match="changed sibling proof"):
        m["retire"](*args, False, None, dict(sibling, files=5), preservation=preservation)
    marker.unlink()
    # A cancellation during packaging can leave one more local angle than was
    # reported. Exercise the real retention and zstd paths on a separate root.
    from airfoilfoam.evidence_store import create_tar_zst, verify_local_archive_manifest_members
    trial = tmp_path / "interrupted"
    interrupted_root = trial / "jobs" / job
    shutil.copytree(root, interrupted_root, symlinks=True)
    shutil.copytree(fence, trial / "submissions" / job)
    _write_json(interrupted_root / "request.json", {"execution_id": job, "aoa": {"angles": [-2, 1, 2]}})
    _write_json(interrupted_root / "status.json", {
        "job_id": job, "state": "cancelled", "active_pids": [], "completed_cases": 1, "total_cases": 3,
    })
    expected_case = f"/data/airfoilfoam/jobs/{job}/cases/c1"
    last = interrupted_root / "cases/c1/a1/evidence"
    member = _write(last / "time_directories/0.1/p", b"pressure")
    (last / "openfoam").mkdir()
    sidecar = _write_json(last / "evidence_manifest.json", {
        "methodKey": p["method"], "casePath": expected_case, "postPath": expected_case + "/transient_a1",
        "aoaDeg": 1, "bundleExcludes": ["frames"],
        "media": {"requestedFields": [], "instantaneous": {}, "mean": {}, "video": {}},
        "files": [{"path": "time_directories/0.1/p", "byteSize": 8,
                   "sha256": hashlib.sha256(b"pressure").hexdigest()}],
    })
    packed = tmp_path / "trailing.tar.zst"
    record = create_tar_zst(last, packed, level=10)
    archive = packed.rename(last / "engine_evidence.tar.zst")

    def authenticated(local_root, path, sha):
        assert local_root == interrupted_root and path == last
        assert sha == hashlib.sha256(sidecar.read_bytes()).hexdigest()
        try:
            data, count = verify_local_archive_manifest_members(archive, expected_manifest=sidecar.read_bytes())
        except Exception as exc:
            raise ValueError("unverified interrupted archive") from exc
        return data.stored_sha256, data.stored_size, data.tar_sha256, data.tar_size, count

    def interrupted_check():
        return m['interrupted_angle'](interrupted_root, {interrupted_root / 'cases/c1/a0/evidence'},
                                      args[3], json.loads((interrupted_root / 'status.json').read_text()))

    with monkeypatch.context() as native:
        native.setitem(m["interrupted_angle"].__globals__, "verify_aborted_bundle", authenticated)
        # A complete local archive authenticates its bytes, but does not grant
        # permission to delete the unpublished evidence without retained custody.
        for allow in (False, True):
            _assert_workspace_preservation_hold(m, interrupted_root,
                lambda: m['retire'](trial, *args[1:], False, None, allow_interrupted=allow,
                                     preservation=preservation), ['cases/c1/a1/evidence/engine_evidence.tar.zst'])
        allowed = interrupted_check()
        assert allowed['archive'] == record.stored_sha256
        valid = archive.read_bytes()
        archive.write_bytes(valid[:-12])
        with pytest.raises(ValueError, match="unverified interrupted"):
            interrupted_check()
        archive.write_bytes(valid)
        member.write_bytes(b"tampered")
        with pytest.raises(ValueError, match="interrupted member bytes"):
            interrupted_check()
        member.write_bytes(b"pressure")
        extra_field = _write(last / "openfoam/unlisted", b"extra")
        with pytest.raises(ValueError, match="unlisted interrupted member"):
            interrupted_check()
        extra_field.unlink()
        next_angle = _write(last.parents[1] / "a2/evidence/evidence_manifest.json", b"{}")
        with pytest.raises(ValueError, match="additional evidence directory"):
            interrupted_check()
        next_angle.unlink()
        assert archive.exists() and member.exists()
        assert interrupted_check() == allowed
        _assert_workspace_preservation_hold(m, interrupted_root,
            lambda: m['retire'](trial, *args[1:], False, None, allow_interrupted=True,
                                 preservation=preservation), ['cases/c1/a1/evidence/engine_evidence.tar.zst'])
        assert archive.read_bytes() == valid and member.read_bytes() == b'pressure'
        assert not (trial / 'submissions' / job / m['JOURNAL']).exists()
    plan = check()
    assert not (root / ".publication.lock").exists()
    original = manifest.read_bytes()
    manifest.write_bytes(b"{}")
    with pytest.raises(ValueError, match="match cloud"):
        check(True, plan["plan"])
    manifest.write_bytes(original)
    extra = _write(case / "a1/evidence/engine_evidence.tar.zst", b"unpublished")
    _assert_workspace_preservation_hold(m, root, lambda: check(True, plan['plan']),
                                        ['cases/c1/a1/evidence/engine_evidence.tar.zst'])
    assert extra.is_file() and manifest.is_file()
    extra.unlink()
    with pytest.raises(ValueError, match="workspace changed"):
        check(True, plan["plan"])
    publication = _write(root / ".publication.lock", b"")
    with publication.open("rb") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):
            check(True, plan["plan"])
    publication.unlink()
    (root / ".execute.lock").unlink()
    with pytest.raises(FileNotFoundError):
        check(True, plan["plan"])
    _write(root / ".execute.lock", b"")
    with pytest.raises(ValueError, match="workspace changed"):
        check(True, plan["plan"])
    current = check()
    def interrupt_before_detach(*_args):
        raise InterruptedError("interrupt after journal")

    with monkeypatch.context() as interrupted:
        interrupted.setitem(m["N"], "detach", interrupt_before_detach)
        with pytest.raises(InterruptedError, match="interrupt after journal"):
            check(True, current["plan"])
    assert check() == current
    with monkeypatch.context() as wrong_lock:
        wrong_lock.setitem(m["retire"].__globals__, "publication_identity", lambda _: [0, 0, 0, 0])
        with pytest.raises(ValueError, match="publication lock changed"):
            check(True, current["plan"])
    assert manifest.is_file()
    assert check(True, current["plan"]) == current
    assert not root.exists() and not (fence / m["STAGE"]).exists()
    assert (fence / ".submission-cancelled.json").exists()
    assert check(True, current["plan"]) == current
    assert "workerRetirement" in m["record_sql"](job, current)
    journal = fence / m["JOURNAL"]
    assert journal.is_file()
    with pytest.raises(ValueError, match="retirement confirmation"):
        m["confirm_retirement"](args[0], job, {**current, "plan": "b" * 64})
    assert journal.is_file()
    m["confirm_retirement"](args[0], job, current)
    assert not journal.exists()
    m["confirm_retirement"](args[0], job, current, replay=True)
    assert (fence / ".submission-cancelled.json").exists()


def _cancelled_diagnostic_node(module, value):
    import subprocess

    root = Path(__file__).parents[1]
    helper = root / "tests/fixtures/cancelled_diagnostic_reports.mjs"
    run = subprocess.run(["node", "--import", "tsx", "--input-type=module", "-e",
                          module["DIAGNOSTIC_CLOUD"] + "\n" + helper.read_text()],
                         cwd=root / "apps/api", input=json.dumps(value), capture_output=True,
                         text=True, timeout=90)
    assert run.returncode == 0, run.stderr[-1800:]
    return json.loads(run.stdout)


def _cancelled_diagnostic_cloud(module, data, points, mode="present", *, script_name="CLOUD"):
    import subprocess

    catalogs = data.get("catalogs") or [data]
    fixture = json.dumps({"mode": mode, "faultKey": catalogs[-1]["archiveIdentity"]["objectKey"],
                         "catalogs": [{"bytes": c["bundle"], **c["archiveIdentity"]} for c in catalogs]})
    transport = """
import {Readable as FixtureReadable} from 'node:stream';
const fixture=FIXTURE;
process.env.AIRFOILFOAM_EVIDENCE_BUCKET=fixture.catalogs[0].bucket;
process.env.AIRFOILFOAM_DEPLOYMENT_ROLE='hub';
class Storage {
  bucket(bucket) {
    if(bucket!==fixture.catalogs[0].bucket) throw Error('foreign bucket');
    return {file(key,options) {
      const catalog=fixture.catalogs.find(c=>c.objectKey===key);
      if(!catalog || options.generation!==catalog.generation) throw Error('foreign object');
      const fault=key===fixture.faultKey ? fixture.mode : 'present';
      return {
        async getMetadata() {
          if(fault==='missing') throw Object.assign(Error('missing'),{code:404});
          return [{bucket:catalog.bucket,name:catalog.objectKey,generation:fault==='generation'?'2':catalog.generation,
            crc32c:catalog.crc32c,size:String(catalog.storedByteSize)}];
        },
        createReadStream() {
          const bytes=Buffer.from(catalog.bytes,'base64');
          return FixtureReadable.from(fault==='truncated'?bytes.subarray(0,bytes.length-4):bytes);
        },
        async download() { throw Error('diagnostics must authenticate the complete signed stream'); },
      };
    }};
  }
}
""".replace("FIXTURE", fixture)
    source = module[script_name].replace('import {Storage} from "@google-cloud/storage";', transport)
    assert source != module[script_name]
    run = subprocess.run(["node", "--import", "tsx", "--input-type=module", "-e", source],
        cwd=Path(__file__).parents[1] / "apps/api", input=json.dumps({data["job"]: points}),
        capture_output=True, text=True, timeout=90)
    assert run.returncode == 0, run.stderr[-1200:]
    return json.loads(run.stdout)[data["job"]]


def _cancelled_report_attempts(report):
    return [point for polar in (report.get("result") or {}).get("polars", [])
            for point in polar.get("attempts", [])]


@contextlib.contextmanager
def _cancelled_diagnostic_peer(sql, **options):
    import runpy
    import uuid

    module = runpy.run_path(str(Path(__file__).parents[1] / "scripts/deploy/retire-cancelled-delivered-hz.py"))
    data = _cancelled_diagnostic_node(module, {"op": "fixture", "solver": module["N"]["SOLVER"],
        "epoch": module["N"]["CURRENT"], "generation": module["GENERATION"], **options})
    job, envelope = data["job"], data["envelope"]
    signature, promise = envelope["contentSignature"], envelope["promiseId"]
    schemas = ["cancelled_diagnostic_" + uuid.uuid4().hex for _ in range(2)]
    airfoil, bc, revision = sql("""SELECT a.id,b.id,r.id FROM airfoils a CROSS JOIN boundary_conditions b
      CROSS JOIN simulation_preset_revisions r ORDER BY a.id,b.id,r.id LIMIT 1""").split("|")
    # Real migrated column types, checks and indexes; isolated schemas represent
    # hub and worker. Unchanged guard relations are read from the disposable DB.
    tables = ["sim_jobs", "results", "result_attempts", "sync_sweep_promises", "calculation_epochs",
              "progressive_generations", "progressive_remote_dispatches", "progressive_remote_reports",
              "progressive_remote_report_inventories", "progressive_remote_report_sources",
              "progressive_remote_diagnostic_receipts", "progressive_remote_evidence_receipts",
              "progressive_report_archive_bundles", "progressive_report_archive_members",
              "progressive_worker_submission_intents", "progressive_worker_reports",
              "progressive_worker_hub_receipts", "progressive_worker_evidence_receipts",
              "progressive_worker_evidence_attempts", "progressive_cfd_attempts", "progressive_cfd_evidence",
              "solver_evidence_artifacts", "attempt_evidence_archives"]
    def literal(value):
        return "'" + json.dumps(value, separators=(",", ":")).replace("'", "''") + "'::jsonb"

    def pg_text_array(values):
        return "ARRAY[" + ",".join("'" + value.replace("'", "''") + "'" for value in values) + "]::text[]"

    try:
        for hub, schema in zip((True, False), schemas):
            sql(f"CREATE SCHEMA {schema};" + "".join(
                f"CREATE TABLE {schema}.{t}(LIKE public.{t} INCLUDING ALL);" for t in tables))
            request = {"remoteSolver": True, "syncPromiseId": promise, "remoteProgressiveExecution": envelope}
            state = "cancelled" if options.get("cancelledHub") else "failed"
            engine_state = state if hub else data["localResult"]["state"]
            sql(f"""SET search_path={schema},public;
              INSERT INTO sim_jobs(id,engine_job_id,airfoil_id,bc_ids,reference_chord_m,campaign_id,
                status,engine_state,completed_cases,request_payload,"finishedAt","ingestedAt")
              VALUES('{job}','{job}','{airfoil}','[]',1,'{module['N']['CAMPAIGN']}',
                '{state if hub else 'cancelled'}','{engine_state}',{len(data['points'])},{literal(request)},now(),now());
              INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,
                status,"expiresAt") VALUES('{promise}','{envelope['solverId']}','{airfoil}','{revision}','cancelled',now());
              INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
                VALUES('{job}','{promise}','{envelope['solverId']}',1,'{signature}',{literal(envelope)});
              INSERT INTO calculation_epochs(id,current,reason) VALUES('{module['N']['CURRENT']}',true,'isolated fixture');
              INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature)
                VALUES('{module['GENERATION']}','{module['N']['CURRENT']}','{module['N']['CAMPAIGN']}',
                  '{uuid.uuid4()}','isolated-fixture','{'a' * 64}');
              INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
                VALUES('{job}','{uuid.uuid4()}','{signature}',{literal({'kind':'authorized','executionId':job,'contentSignature':signature})});
              """)
            source_kind = "remote" if hub else "worker"
            bundle_ids = {}
            for catalog in data.get("catalogs") or [data]:
                archive = catalog["archiveIdentity" if hub else "workerArchiveIdentity"]
                bundle_id = str(uuid.uuid4())
                for sequence in catalog.get("sequences", [r["sequence"] for r in data["reports"]]):
                    bundle_ids[sequence] = bundle_id
                sql(f"""SET search_path={schema},public;
              INSERT INTO progressive_report_archive_bundles(id,source_kind,sim_job_id,bucket,object_key,generation,
                stored_sha256,stored_byte_size,crc32c,member_count,first_sequence,last_sequence,verified_at)
              VALUES('{bundle_id}','{source_kind}','{job}','{archive['bucket']}','{archive['objectKey']}','{archive['generation']}',
                      '{archive['storedSha256']}',{archive['storedByteSize']},'{archive['crc32c']}',
                      {archive['memberCount']},{archive['firstSequence']},{archive['lastSequence']},now());""")
            for report in data["reports"]:
                seq = report["sequence"]
                bundle_id = bundle_ids[seq]
                anchor = next(p for p in data["reportMembers"] if p["sequence"] == seq)
                if hub:
                    stored_report = (f"progressive_report_compact_header({literal(report)})"
                                     if options.get("compactHub") else literal(report))
                    sql(f"""SET search_path={schema},public;
                      INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report,archive_bundle_id,archived_at)
                        VALUES('{job}',{seq},'{anchor['reportSignature']}',{stored_report},'{bundle_id}',now());
                      INSERT INTO progressive_report_archive_members(bundle_id,source_kind,sim_job_id,sequence,member_kind,
                        content_signature,report_sha256,report_byte_size) VALUES('{bundle_id}','{source_kind}','{job}',{seq},'report',
                        '{anchor['reportSignature']}','{anchor['member']}',{anchor['memberSize']});
                      INSERT INTO progressive_remote_report_inventories(sim_job_id,sequence,report_content_signature,inventory_signature,source_count)
                        VALUES('{job}',{seq},'{anchor['reportSignature']}','{'f' * 64}',{len(_cancelled_report_attempts(report))});""")
                sql(f"""SET search_path={schema},public;
                  INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,acknowledged_at)
                    VALUES('{job}',{seq},'{anchor['reportSignature']}',{literal(report)},now());
                  INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
                    VALUES('{job}',{seq},'{anchor['reportSignature']}');""")
                if not hub:
                    # A compacted worker report is admissible only with the
                    # worker-owned exact archive member that authenticates its
                    # original bytes, signature, sequence, and bundle.
                    sql(f"""SET search_path={schema},public;
                      INSERT INTO progressive_report_archive_members(bundle_id,source_kind,sim_job_id,sequence,member_kind,
                        content_signature,report_sha256,report_byte_size) VALUES('{bundle_id}','worker','{job}',{seq},'report',
                        '{anchor['reportSignature']}','{anchor['member']}',{anchor['memberSize']});""")
                # Sources repeat in subsequent reports; sequence alone never
                # identifies an angle or proves receipt-to-attempt concordance.
                if hub:
                    angles = {p["aoa_deg"] for p in _cancelled_report_attempts(report)}
                    for p in (p for p in data["points"] if p["point"]["aoa_deg"] in angles):
                        sql(f"""SET search_path={schema},public;
                          INSERT INTO progressive_remote_report_sources(sim_job_id,sequence,point_content_signature,aoa_deg,case_slug)
                          VALUES('{job}',{seq},'{p['signature']}',{p['point']['aoa_deg']},'condition');""")
            for p in data["points"]:
                attempt, result = str(uuid.uuid4()), str(uuid.uuid4())
                point = p["point"]
                unit = next(u for u in envelope["scope"]["units"] if u["alpha"] == point["aoa_deg"])
                if not (hub and options.get("noHubAttempts")):
                    method = "'" + point["method_key"].replace("'", "''") + "'"
                    result_owner = (str(uuid.uuid4()) if options.get("releasedCellWarning") and not hub else job)
                    warning_columns = ""
                    warning_values = ""
                    if options.get("releasedCellWarning"):
                        warning_columns = ",quality_warnings"
                        warning_values = "," + pg_text_array([
                            *(point.get("quality_warnings") or []),
                            *(["released-cell failure quarantined: cell was failed under another job at ingest; canonical row not changed"]
                              if not hub else []),
                        ])
                    sql(f"""SET search_path={schema},public;
                  INSERT INTO results(id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id,status)
                    VALUES('{result}','{airfoil}','{bc}',{point['aoa_deg']},'{result_owner}','{result_owner}','failed');
                  INSERT INTO result_attempts(id,result_id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id,
                    engine_case_slug,method_key,status,source,regime,stalled,converged,error,evidence_payload{warning_columns})
                    VALUES('{attempt}','{result}','{airfoil}','{bc}',{point['aoa_deg']},'{job}','{job}',
                      'condition',{method},'failed','queued','rans',true,false,
                      'isolated material-domain rejection',{literal(p['payload'])}{warning_values});""")
                diagnostic_receipt = f"""INSERT INTO progressive_remote_diagnostic_receipts(sim_job_id,sequence,point_content_signature,receipt)
                    VALUES('{job}',{p['sequence']},'{p['signature']}',{literal(p['receipt'])});""" if hub else ""
                sql(f"""SET search_path={schema},public;
                  {diagnostic_receipt}
                  INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
                    VALUES('{job}',{p['sequence']},'{attempt}','{p['signature']}');
                  INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
                    VALUES('{job}',{p['sequence']},'{attempt}','{p['signature']}',{literal(p['receipt'])});
                  INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,sim_job_id,outcome,active_seconds,finished_at)
                    VALUES('{unit['token']}','{unit['unitId']}','fixture',now(),'{job}','failed',
                      {point['solver_active_seconds']},now());""")
                if hub and not options.get("noHubAttempts"):
                    # The real hub retains one immutable billing receipt per
                    # metadata-only failure; HZ has no accounting receipts.
                    sql(f"""SET search_path={schema},public;
                      INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature,
                        solver_active_seconds,budget_guard_exhausted)
                      VALUES('{unit['token']}','{attempt}','{p['signature']}',{point['solver_active_seconds']},false);""")
            if options.get("repeatCount") or options.get("cumulativeCopies"):
                if options.get("cumulativeCopies"):
                    for point in data["points"]:
                        for report in (r for r in data["reports"] if r["sequence"] > point["sequence"] and
                                       any(p["aoa_deg"] == point["point"]["aoa_deg"] for p in _cancelled_report_attempts(r))):
                            sql(f"""SET search_path={schema},public;
                              INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
                                SELECT sim_job_id,{report['sequence']},result_attempt_id,point_content_signature
                                FROM progressive_worker_hub_receipts WHERE point_content_signature='{point['signature']}';""")
                else:
                    last = data["points"][-1]
                    for report in (r for r in data["reports"] if r["sequence"] > last["sequence"]):
                        sql(f"""SET search_path={schema},public;
                          INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
                            SELECT sim_job_id,{report['sequence']},result_attempt_id,point_content_signature
                            FROM progressive_worker_hub_receipts WHERE point_content_signature='{last['signature']}';""")
                # A late receipt is only meaningful for the explicit repeated
                # report fixture. Keep ordinary cumulative fixtures at their
                # original association sequence.
                if options.get("repeatCount") and not options.get("receiptAtFirst"):
                    last = data["points"][-1]
                    sql(f"""UPDATE {schema}.progressive_worker_hub_receipts SET sequence={data['reports'][-1]['sequence']}
                            WHERE point_content_signature='{last['signature']}'""")
            if options.get("lateOnlyStaging") and not hub:
                final = data["reports"][-1]["sequence"]
                sql(f"""SET search_path={schema},public;
                  UPDATE progressive_worker_hub_receipts SET sequence={final};
                  DELETE FROM progressive_worker_evidence_attempts WHERE sequence<{final};
                  DELETE FROM progressive_worker_evidence_receipts WHERE sequence<{final};
                  DELETE FROM progressive_report_archive_members WHERE sequence<{final};""")
        # Enforce the persisted composite source relationship in this fixture too.
        for schema in schemas:
            sql(f"""ALTER TABLE {schema}.progressive_remote_diagnostic_receipts ADD FOREIGN KEY
              (sim_job_id,sequence,point_content_signature) REFERENCES {schema}.progressive_remote_report_sources
              (sim_job_id,sequence,point_content_signature);""")
        compact = """UPDATE progressive_worker_reports w SET report=progressive_report_compact_header(w.report),
          result_payload_hash=NULL,archive_bundle_id=b.id,archived_at=now()
          FROM progressive_report_archive_bundles b JOIN progressive_report_archive_members member ON member.bundle_id=b.id
          WHERE b.source_kind='worker' AND b.sim_job_id=w.sim_job_id AND member.sequence=w.sequence
            AND member.content_signature=w.content_signature AND member.source_kind='worker' AND member.member_kind='report'"""
        yield dict(module=module, data=data, sql=sql, schemas=schemas, pairs=[[job, signature]], compact=compact)
    finally:
        for schema in schemas:
            sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE;")


@pytest.fixture(scope="module")
def cancelled_diagnostic_contract(obsolete_attempt_database):
    with _cancelled_diagnostic_peer(obsolete_attempt_database, cumulativeCopies=True) as peer:
        yield peer


@contextlib.contextmanager
def _cancelled_diagnostic_transaction(peer, hub, change=""):
    # One real transaction owns the complete original snapshot, including its
    # FOR UPDATE / FOR SHARE locks. Only the transport is replaced, never SQL.
    import subprocess

    schema = peer["schemas"][0 if hub else 1]
    db = subprocess.Popen(["psql", "-X", "-qAtw", "-v", "ON_ERROR_STOP=1"],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    def query(text):
        db.stdin.write(text + ";\n\\echo END-DIAGNOSTIC-FIXTURE\n")
        db.stdin.flush()
        rows = []
        while True:
            row = db.stdout.readline()
            if not row:
                raise ValueError(db.stderr.read()[-1200:])
            if row == "END-DIAGNOSTIC-FIXTURE\n":
                return rows
            rows.append(row.rstrip("\n"))
    try:
        query(f"BEGIN; SET LOCAL statement_timeout='45s'; SET LOCAL search_path={schema},public;" + change)
        yield query
    finally:
        if db.poll() is None:
            query("ROLLBACK")
        db.stdin.close()
        db.wait(timeout=10)


def _cancelled_diagnostic_snapshot(peer, hub, change=""):
    with _cancelled_diagnostic_transaction(peer, hub, change) as query:
        return peer["module"]["snapshot"](query, peer["pairs"], hub)


@pytest.fixture(scope="module")
def cancelled_diagnostic_verified_hub(cancelled_diagnostic_contract):
    peer = cancelled_diagnostic_contract
    hub, held = _cancelled_diagnostic_snapshot(peer, True)
    assert held == {}
    job = peer["data"]["job"]
    checked = _cancelled_diagnostic_node(peer["module"], {"op": "verify", "job": job,
        "points": hub[job][3], "bundle": peer["data"]["bundle"]})
    for point in hub[job][3]:
        point["verified"] = checked["verified"][point["point"]]
    return hub, checked


def _cancelled_checked_pattern(peer, *, allow_unstaged_diagnostics=False):
    job = peer["data"]["job"]
    with _cancelled_diagnostic_transaction(peer, True) as query:
        hub, held = peer["module"]["snapshot"](query, peer["pairs"], True,
            allow_unstaged_diagnostics=allow_unstaged_diagnostics)
    assert held == {}
    cloud = _cancelled_diagnostic_cloud(peer["module"], peer["data"], hub[job][3])
    assert not cloud.get("error"), cloud.get("error")
    assert cloud["checked"] == len(cloud["diagnostics"]) == len(peer["data"]["points"])
    for point in hub[job][3]:
        point["verified"] = cloud["diagnostics"][point["point"]]
    return {**peer, "hub": hub, "cloud": cloud}


def _cancelled_producer_defaults():
    from airfoilfoam.models import EngineRuntimeIdentity, PolarPoint

    return {"pointDefaults": PolarPoint(aoa_deg=0, unsteady=False, fidelity="rans").model_dump(mode="json"),
            "engineDefaults": EngineRuntimeIdentity.model_construct().model_dump(mode="json")}


@pytest.fixture(scope="module", params=[(3, 1), (1, 2)], ids=["signed-9-receipt-9", "signed-7-receipt-7"])
def cancelled_replay_contract(obsolete_attempt_database, request):
    first, repeats = request.param
    with _cancelled_diagnostic_peer(obsolete_attempt_database, **_cancelled_producer_defaults(),
                                    firstSequence=first, repeatCount=repeats, receiptAtFirst=True,
                                    cumulativeCopies=True) as peer:
        yield _cancelled_checked_pattern(peer)


@pytest.fixture(scope="module", params=[2, 3], ids=["two-catalogs", "three-catalogs"])
def cancelled_multiple_catalog_contract(obsolete_attempt_database, request):
    with _cancelled_diagnostic_peer(obsolete_attempt_database, **_cancelled_producer_defaults(),
            firstSequence=3, repeatCount=2, receiptAtFirst=True, cumulativeCopies=True,
            bundleCount=request.param) as peer:
        yield _cancelled_checked_pattern(peer)


@pytest.fixture(scope="module", params=[330, 329], ids=["128-128-74", "128-128-73"])
def cancelled_heartbeat_catalog_contract(obsolete_attempt_database, request):
    # Synthetic identities and cadence: eight original diagnostic sources,
    # seven cumulative result reports and otherwise unrelated status reports.
    # Copies per point are exactly 7,6,5,5,4,3,2,1 across three producer bundles.
    total = request.param
    counts = [None] * total
    for sequence, count in zip((3, 61, 119, 179, 223, 277, total), (1, 2, 4, 5, 6, 7, 8)):
        counts[sequence - 1] = count
    with _cancelled_diagnostic_peer(obsolete_attempt_database, **_cancelled_producer_defaults(),
            versions=[1, 2, 2, 1, 2, 2, 2, 2], failureKind="infrastructure", noHubAttempts=True,
            reportPointCounts=counts, bundleSizes=[128, 128, total - 256],
            cumulativeCopies=True, receiptAtFirst=True, compactHub=True) as peer:
        yield _cancelled_checked_pattern(peer)


@pytest.fixture(scope="module")
def cancelled_staged_infrastructure_contract(obsolete_attempt_database):
    # Exact observed shape: eight first sources and 36 staged cumulative
    # associations; the local receipt names 9 while its immutable body names 8.
    overrides = [{"method_key": "openfoam.urans"} for _ in range(8)]
    with _cancelled_diagnostic_peer(obsolete_attempt_database, **_cancelled_producer_defaults(),
            version=2, failureKind="infrastructure", noHubAttempts=True, pointOverrides=overrides,
            reportSequences=[4, 5, 8, 9, 10, 13, 16, 18], reportPointCounts=list(range(1, 9)),
            receiptAtFirst=True, cumulativeCopies=True, compactHub=True) as peer:
        obsolete_attempt_database(f"""UPDATE {peer['schemas'][1]}.progressive_worker_hub_receipts
            SET sequence=9 WHERE receipt->>'sequence'='8'""")
        yield _cancelled_checked_pattern(peer)


@pytest.fixture(scope="module")
def cancelled_late_receipt_contract(obsolete_attempt_database):
    with _cancelled_diagnostic_peer(obsolete_attempt_database, **_cancelled_producer_defaults(),
            firstSequence=3, repeatCount=1, receiptAtFirst=False,
            cumulativeCopies=True) as peer:
        yield _cancelled_checked_pattern(peer)


@pytest.fixture(scope="module")
def cancelled_unstaged_contract(obsolete_attempt_database):
    # Production shape: HZ links/stages only [5], while the Hub owns verified
    # original copies [3,4,5]. Earlier HZ reports retain their complete raw JSON
    # with no local archive members; the Hub's rows are compact headers.
    with _cancelled_diagnostic_peer(obsolete_attempt_database, **_cancelled_producer_defaults(),
            firstSequence=3, repeatCount=2, fullInitialReport=True, cumulativeCopies=True,
            receiptAtFirst=True, lateOnlyStaging=True, compactHub=True) as peer:
        yield _cancelled_checked_pattern(peer)


@contextlib.contextmanager
def _cancelled_middle_receipt_peer(sql, sequences, reported, staged):
    # Two real failed diagnostics: the first is repeated around a middle HZ
    # receipt; the second first appears in the final, staged terminal report.
    with _cancelled_diagnostic_peer(sql, **_cancelled_producer_defaults(), count=2,
            reportSequences=sequences, reportPointCounts=[1] * (len(sequences) - 1) + [2],
            cumulativeCopies=True, receiptAtFirst=True, compactHub=True) as peer:
        selected = ",".join(str(sequence) for sequence in staged)
        sql(f"""SET search_path={peer['schemas'][1]},public;
          UPDATE progressive_worker_hub_receipts SET sequence={reported}
            WHERE point_content_signature='{peer['data']['points'][0]['signature']}';
          DELETE FROM progressive_worker_evidence_attempts WHERE sequence NOT IN ({selected});
          DELETE FROM progressive_worker_evidence_receipts WHERE sequence NOT IN ({selected});
          DELETE FROM progressive_report_archive_members WHERE sequence NOT IN ({selected});
          {peer['compact']} AND w.sequence IN ({selected});""")
        yield _cancelled_checked_pattern(peer)


@pytest.fixture(scope="module")
def cancelled_middle_receipt_contract(obsolete_attempt_database):
    # Both raw and fully proved linked copies occur before AND after h.sequence.
    with _cancelled_middle_receipt_peer(obsolete_attempt_database,
            [3, 4, 5, 6, 7, 8, 9], 6, [4, 6, 8, 9]) as peer:
        yield peer


@contextlib.contextmanager
def _cancelled_v2_hard_peer(sql, sequences, reported, linked, *, archived=True, staged_unlinked=False,
                            terminal_state="cancelled", receipt_sequences=None, failed_pair=False):
    if failed_pair:
        terminal_state = "failed"
    with _cancelled_diagnostic_peer(sql, **_cancelled_producer_defaults(), count=2, version=2,
            failureKind="hard_solver", noHubAttempts=True, cancelledHub=not failed_pair, terminalState=terminal_state,
            receiptSequences=receipt_sequences,
            reportSequences=sequences, reportPointCounts=[1] * (len(sequences) - 1) + [2],
            cumulativeCopies=True, receiptAtFirst=True, compactHub=True) as peer:
        selected = ",".join(str(sequence) for sequence in linked)
        sql(f"""SET search_path={peer['schemas'][1]},public;
          UPDATE progressive_worker_hub_receipts SET sequence={reported}
            WHERE point_content_signature='{peer['data']['points'][0]['signature']}';
          DELETE FROM progressive_worker_evidence_attempts WHERE sequence NOT IN ({selected});""")
        if not staged_unlinked:
            sql(f"SET search_path={peer['schemas'][1]},public; DELETE FROM progressive_worker_evidence_receipts WHERE sequence NOT IN ({selected})")
        if not archived:
            sql(f"SET search_path={peer['schemas'][1]},public; DELETE FROM progressive_report_archive_members WHERE sequence NOT IN ({selected})")
        sql(f"SET search_path={peer['schemas'][1]},public; {peer['compact']}" +
            ("" if archived else f" AND w.sequence IN ({selected})"))
        yield _cancelled_checked_pattern(peer, allow_unstaged_diagnostics=True)


@pytest.fixture(scope="module", params=[False, True], ids=["raw-unlinked", "archived-unlinked"])
def cancelled_v2_hard_contract(obsolete_attempt_database, request):
    with _cancelled_v2_hard_peer(obsolete_attempt_database, [6, 7, 8, 9], 8, [8, 9], archived=request.param) as peer:
        yield peer


@pytest.fixture(scope="module", params=[False, True], ids=["raw-unlinked", "archived-unlinked"])
def cancelled_v2_failed_pair_contract(obsolete_attempt_database, request):
    with _cancelled_v2_hard_peer(obsolete_attempt_database, [6, 7, 8, 9], 8, [8, 9],
            archived=request.param, failed_pair=True) as peer:
        yield peer


@pytest.fixture(scope="module")
def cancelled_disjoint_contract(obsolete_attempt_database):
    with _cancelled_diagnostic_peer(obsolete_attempt_database, **_cancelled_producer_defaults(),
            versions=[1, 1, 2, 2, 2, 2, 2, 2], singleSource=True,
            failureKind="infrastructure", noHubAttempts=True) as peer:
        yield _cancelled_checked_pattern(peer)


@pytest.fixture(scope="module", params=[False, True], ids=["overlap", "disjoint-mixed"])
def cancelled_released_cell_contract(obsolete_attempt_database, request):
    defaults = _cancelled_producer_defaults()
    defaults["pointDefaults"]["quality_warnings"] = ["source warning 1", "source warning 2"]
    if request.param:
        defaults.update(versions=[1, 2, 2, 1, 2, 2, 2, 2], failureKind="infrastructure", noHubAttempts=True)
    with _cancelled_diagnostic_peer(obsolete_attempt_database, **defaults,
            firstSequence=14, reportSequences=[14, 29, 42, 57, 72, 85, 99, 112],
            repeatCount=1, receiptAtFirst=True, cumulativeCopies=True,
            releasedCellWarning=True) as peer:
        yield _cancelled_checked_pattern(peer)


@pytest.fixture(scope="module")
def cancelled_compacted_projection_contract(obsolete_attempt_database):
    defaults = _cancelled_producer_defaults()
    defaults["pointDefaults"]["quality_warnings"] = ["source warning"]
    with _cancelled_diagnostic_peer(obsolete_attempt_database, **defaults,
            compactHub=True, cumulativeCopies=True, releasedCellWarning=True) as peer:
        yield _cancelled_checked_pattern(peer)


def _cancelled_pattern_points(peer, compacted=False):
    job = peer["data"]["job"]
    expected_sources = sum(len(_cancelled_report_attempts(report)) for report in peer["data"]["reports"])
    assert peer["sql"](f"SELECT count(*) FROM {peer['schemas'][0]}.progressive_remote_report_sources") == str(expected_sources)
    assert peer["sql"](f"SELECT count(*) FROM {peer['schemas'][1]}.progressive_remote_report_sources") == "0"
    assert "progressive_remote_report_sources" in peer["module"]["diagnostics_sql"](peer["pairs"], True)
    assert "progressive_remote_report_sources" not in peer["module"]["diagnostics_sql"](peer["pairs"], False)
    with _cancelled_diagnostic_transaction(peer, False, peer["compact"] if compacted else "") as query:
        worker, held = peer["module"]["snapshot"](query, peer["pairs"], False)
        assert held == {}
        return worker[job], peer["module"]["compare"](job, peer["hub"][job], worker[job], query)


def test_cancelled_v1_late_receipt_sequence_accepts_only_exact_repeated_copies(
        cancelled_late_receipt_contract):
    peer = cancelled_late_receipt_contract
    m, job = peer["module"], peer["data"]["job"]
    with _cancelled_diagnostic_transaction(peer, False, peer["compact"]) as query:
        worker, held = m["snapshot"](query, peer["pairs"], False)
        assert held == {}
        assert any(point["reportedSeq"] > point["seq"] for point in worker[job][3])
        m["compare"](job, peer["hub"][job], worker[job], query)
        diagnostic = m["compare_diagnostic"](job, peer["hub"][job], worker[job], query)
        assert diagnostic["mismatchCount"] == 0, diagnostic

    point = peer["data"]["points"][-1]
    with _cancelled_diagnostic_transaction(
            peer, False,
            f"DELETE FROM progressive_worker_evidence_attempts "
            f"WHERE point_content_signature='{point['signature']}' AND sequence={point['sequence']}") as query:
        worker, held = m["snapshot"](query, peer["pairs"], False)
        assert worker == {} and set(held) == {job}


@pytest.mark.parametrize("sequences,reported,staged", [
    ([4, 5, 8], 5, [5, 8]),
    ([5, 7, 9], 7, [7, 9]),
    ([45, 55, 80], 55, [55, 80]),
    ([3, 4, 5, 6, 7, 8, 9], 6, [4, 6, 8, 9]),
], ids=["4-5-8", "5-7-9", "45-55-80", "raw-and-linked-before-and-after"])
def test_cancelled_v1_unstaged_middle_receipt_keeps_exact_terminal_copies(
        obsolete_attempt_database, tmp_path, sequences, reported, staged):
    from types import SimpleNamespace

    with _cancelled_middle_receipt_peer(obsolete_attempt_database, sequences, reported, staged) as peer:
        m, job = peer["module"], peer["data"]["job"]
        with _cancelled_diagnostic_transaction(peer, False) as query:
            worker, held = m["snapshot"](query, peer["pairs"], False)
            assert worker == {} and set(held) == {job}
            worker, held = m["snapshot"](query, peer["pairs"], False, allow_unstaged_diagnostics=True)
            assert held == {} and len(worker[job][3]) == 2
            by_sequence = {point["seq"]: point for point in worker[job][3]}
            first, final = by_sequence[sequences[0]], by_sequence[sequences[-1]]
            assert first["diagnostic"]["sequence"] == first["seq"] == sequences[0]
            assert first["reportedSeq"] == reported < sequences[-1]
            assert [copy["seq"] for copy in first["copies"]] == sequences
            assert [copy["seq"] for copy in first["copies"] if copy["rawUnstaged"] is False] == staged
            assert final["reportedSeq"] == final["diagnostic"]["sequence"] == sequences[-1]
            assert [copy["seq"] for copy in final["copies"]] == [sequences[-1]]
            for point in (first, final):
                terminal = point["copies"][-1]
                assert terminal["rawUnstaged"] is False and terminal["staged"] == terminal["report"]
                assert terminal["member"] and terminal["memberSize"] > 0
            with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs"):
                m["compare"](job, peer["hub"][job], worker[job], query)
            points = m["compare"](job, peer["hub"][job], worker[job], query,
                                  allow_unstaged_diagnostics=True)
            assert len(points) == 2
            authority = m["digest"]([peer["hub"][job], worker[job], peer["cloud"]])
            state = _cancelled_native_workspace(tmp_path,
                SimpleNamespace(module=m, data=peer["data"], points=points, count=2))
            args = (*state.args[:4], authority, *state.args[5:])
            plan = m["retire"](*args, False, None, preservation=state.preservation)
            assert state.result["polars"][0]["points"] == []
            assert m["retire"](*args, True, plan["plan"], preservation=state.preservation) == plan
            m["confirm_retirement"](tmp_path, job, plan)
            assert not state.root.exists()


def _cancelled_middle_receipt_refused(peer, change):
    m, job = peer["module"], peer["data"]["job"]
    with _cancelled_diagnostic_transaction(peer, False, change) as query:
        worker, held = m["snapshot"](query, peer["pairs"], False, allow_unstaged_diagnostics=True,
                                     authenticated_diagnostics=peer.get("hub"))
        if held:
            assert worker == {} and set(held) == {job}
        else:
            with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs|diagnostic receipt|unproved worker report copy"):
                m["compare"](job, peer["hub"][job], worker[job], query, allow_unstaged_diagnostics=True)


@pytest.mark.parametrize("sequence", range(3, 10))
def test_cancelled_v1_unstaged_middle_receipt_requires_every_report(cancelled_middle_receipt_contract, sequence):
    _cancelled_middle_receipt_refused(cancelled_middle_receipt_contract,
                                    f"DELETE FROM progressive_worker_reports WHERE sequence={sequence}")


@pytest.mark.parametrize("sequence", [4, 6, 8, 9], ids=["linked-before", "receipt", "linked-after", "terminal"])
@pytest.mark.parametrize("fault", ["link", "staging", "staging-signature", "member", "member-hash", "archive-pointer", "body"])
def test_cancelled_v1_unstaged_middle_receipt_requires_every_staged_proof(
        cancelled_middle_receipt_contract, sequence, fault):
    if fault == "link":
        change = f"DELETE FROM progressive_worker_evidence_attempts WHERE sequence={sequence}"
    elif fault == "staging":
        change = f"DELETE FROM progressive_worker_evidence_receipts WHERE sequence={sequence}"
    elif fault == "staging-signature":
        change = f"UPDATE progressive_worker_evidence_receipts SET content_signature=repeat('d',64) WHERE sequence={sequence}"
    elif fault == "member":
        change = f"DELETE FROM progressive_report_archive_members WHERE sequence={sequence}"
    elif fault == "member-hash":
        change = f"UPDATE progressive_report_archive_members SET report_sha256=repeat('d',64) WHERE sequence={sequence}"
    elif fault == "archive-pointer":
        change = f"UPDATE progressive_worker_reports SET archive_bundle_id=NULL WHERE sequence={sequence}"
    else:
        # Keep protocol v1 valid so the proof, not the table check, rejects the drift.
        change = f"UPDATE progressive_worker_reports SET report=jsonb_set(report,'{{status,total_cases}}','3') WHERE sequence={sequence}"
    _cancelled_middle_receipt_refused(cancelled_middle_receipt_contract, change)


@pytest.mark.parametrize("sequence", [5, 7], ids=["raw-before", "raw-after"])
@pytest.mark.parametrize("fault", ["body", "signature", "staging", "unproven-link"])
def test_cancelled_v1_unstaged_middle_receipt_authenticates_raw_copies_on_both_sides(
        cancelled_middle_receipt_contract, sequence, fault):
    if fault == "body":
        change = f"""UPDATE progressive_worker_reports SET report=jsonb_set(report,
            '{{result,polars,0,attempts,0,error}}','"changed raw copy"') WHERE sequence={sequence}"""
    elif fault == "signature":
        change = f"UPDATE progressive_worker_reports SET content_signature=repeat('d',64) WHERE sequence={sequence}"
    elif fault == "staging":
        change = f"""INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
            SELECT sim_job_id,sequence,content_signature FROM progressive_worker_reports WHERE sequence={sequence}"""
    else:
        change = f"""INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
            SELECT sim_job_id,{sequence},result_attempt_id,point_content_signature FROM progressive_worker_hub_receipts
            WHERE sequence=6"""
    _cancelled_middle_receipt_refused(cancelled_middle_receipt_contract, change)


@pytest.mark.parametrize("change", [
    "UPDATE progressive_worker_hub_receipts SET sequence=7 WHERE sequence=6",
    "UPDATE progressive_worker_hub_receipts SET sequence=2 WHERE sequence=6",
    "UPDATE progressive_worker_hub_receipts SET receipt=jsonb_set(receipt,'{reportContentSignature}',to_jsonb(repeat('d',64))) WHERE sequence=6",
    "UPDATE progressive_worker_reports SET report=jsonb_set(report,'{stopProof}','null') WHERE sequence=9",
    """DELETE FROM progressive_worker_evidence_attempts WHERE sequence=9 AND result_attempt_id IN
        (SELECT result_attempt_id FROM progressive_worker_hub_receipts WHERE sequence=6)""",
    """INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,acknowledged_at)
        SELECT sim_job_id,10,repeat('d',64),jsonb_set(report,'{sequence}','10'),now()
        FROM progressive_worker_reports WHERE sequence=7""",
], ids=["receipt-raw", "receipt-missing", "changed-receipt", "no-terminal-stop", "no-terminal-point", "later-unproved-report"])
def test_cancelled_v1_unstaged_middle_receipt_never_substitutes_another_anchor(cancelled_middle_receipt_contract, change):
    _cancelled_middle_receipt_refused(cancelled_middle_receipt_contract, change)


@pytest.mark.parametrize("fault", ["missing", "generation", "truncated"])
def test_cancelled_v1_unstaged_middle_receipt_requires_fresh_cloud_originals(cancelled_middle_receipt_contract, fault):
    import copy

    peer = cancelled_middle_receipt_contract
    m, job = peer["module"], peer["data"]["job"]
    cloud = _cancelled_diagnostic_cloud(m, peer["data"], peer["hub"][job][3], fault)
    assert cloud.get("error") and cloud["checked"] == 0 and not cloud.get("diagnostics")
    hub = copy.deepcopy(peer["hub"][job])
    for point in hub[3]:
        point.pop("verified")
    with _cancelled_diagnostic_transaction(peer, False) as query:
        worker, held = m["snapshot"](query, peer["pairs"], False, allow_unstaged_diagnostics=True)
        assert held == {}
        with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs"):
            m["compare"](job, hub, worker[job], query, allow_unstaged_diagnostics=True)


@pytest.mark.parametrize("sequences,reported,linked,receipts", [
    ([5, 6, 7], 7, [7], None), ([6, 7, 8, 9], 8, [8, 9], None),
    ([3, 4, 5, 6, 7], 7, [7], [5, 7]),
], ids=["signed-5-local-7", "signed-6-local-8-terminal-9", "five-copies-signed-5-local-7"])
@pytest.mark.parametrize("archived,staged_unlinked", [(False, False), (True, False), (True, True)],
                         ids=["raw-originals", "archived-originals", "staged-archived-originals"])
@pytest.mark.parametrize("failed_pair", [False, True], ids=["cancelled-engine", "controller-closed-failed-engine"])
def test_cancelled_v1_v2_unstaged_hard_solver_requires_explicit_complete_proof(
        obsolete_attempt_database, tmp_path, sequences, reported, linked, receipts, archived, staged_unlinked, failed_pair):
    from types import SimpleNamespace

    with _cancelled_v2_hard_peer(obsolete_attempt_database, sequences, reported, linked,
            archived=archived, staged_unlinked=staged_unlinked, receipt_sequences=receipts,
            failed_pair=failed_pair) as peer:
        m, job = peer["module"], peer["data"]["job"]
        with _cancelled_diagnostic_transaction(peer, False) as query:
            worker, held = m["snapshot"](query, peer["pairs"], False)
            assert worker == {} and set(held) == {job}
            worker, held = m["snapshot"](query, peer["pairs"], False, allow_unstaged_diagnostics=True,
                                         authenticated_diagnostics=peer["hub"])
            assert held == {} and len(worker[job][3]) == 2
            if failed_pair:
                assert peer["hub"][job][:2] == worker[job][:2] == ["failed", 2]
                assert query("SELECT status||'|'||engine_state||'|'||completed_cases FROM sim_jobs") == ["cancelled|failed|2"]
            by_seq = {p["seq"]: p for p in worker[job][3]}
            original = by_seq[receipts[0] if receipts else sequences[0]]
            assert original["reportedSeq"] == reported
            assert by_seq[sequences[-1]]["reportedSeq"] == sequences[-1]
            assert [c["seq"] for c in original["copies"]] == sequences
            for point in worker[job][3]:
                assert point["metadataOnly"] is True and point["unstagedHardSolver"] is True
                assert point["copies"][-1]["seq"] == sequences[-1]
                assert point["copies"][-1]["rawUnstaged"] is False
                assert point["copies"][-1]["archivedUnlinked"] is False
                assert point["copies"][-1]["staged"] == point["copies"][-1]["report"]
            assert all(p["diagnosticOnly"] is True and p["attempt"] is None
                       and p["unstagedHardSolver"] is True for p in peer["hub"][job][3])
            with pytest.raises(ValueError, match="unproved v2 hard-solver"):
                m["compare"](job, peer["hub"][job], worker[job], query)
            points = m["compare"](job, peer["hub"][job], worker[job], query,
                                  allow_unstaged_diagnostics=True)
            state = _cancelled_native_workspace(tmp_path,
                SimpleNamespace(module=m, data=peer["data"], points=points, count=2))
            authority = m["digest"]([peer["hub"][job], worker[job], peer["cloud"]])
            args = (*state.args[:4], authority, *state.args[5:])
            plan = m["retire"](*args, False, None, preservation=state.preservation)
            assert m["retire"](*args, True, plan["plan"], preservation=state.preservation) == plan
            m["confirm_retirement"](tmp_path, job, plan)
            assert not state.root.exists()
        for hub, schema in zip((True, False), peer["schemas"]):
            assert peer["sql"](f"SELECT count(*) FROM {schema}.result_attempts") == ("0" if hub else "2")
            assert peer["sql"](f"SELECT count(*) FROM {schema}.progressive_remote_diagnostic_receipts") == ("2" if hub else "0")


@pytest.mark.parametrize("sequence", [6, 7, 8, 9])
@pytest.mark.parametrize("fault", ["missing-report", "member", "body", "acknowledgement"])
def test_cancelled_v1_v2_unstaged_hard_solver_requires_every_original(cancelled_v2_hard_contract, sequence, fault):
    if fault == "missing-report":
        change = f"DELETE FROM progressive_worker_reports WHERE sequence={sequence}"
    elif fault == "member":
        # Raw unlinked originals have no local member. Their authenticated Hub
        # member is tested below; target only actual local members here.
        if sequence < 8 and cancelled_v2_hard_contract["sql"](
                f"SELECT count(*) FROM {cancelled_v2_hard_contract['schemas'][1]}.progressive_report_archive_members WHERE sequence={sequence}") == "0":
            peer = cancelled_v2_hard_contract
            with _cancelled_diagnostic_transaction(peer, True,
                    f"DELETE FROM progressive_report_archive_members WHERE sequence={sequence}") as query:
                hub, held = peer["module"]["snapshot"](query, peer["pairs"], True,
                    allow_unstaged_diagnostics=True)
                assert hub == {} and set(held) == {peer["data"]["job"]}
            return
        change = f"DELETE FROM progressive_report_archive_members WHERE sequence={sequence}"
    elif fault == "body":
        change = f"UPDATE progressive_worker_reports SET report=jsonb_set(report,'{{status,total_cases}}','3') WHERE sequence={sequence}"
    else:
        change = f"UPDATE progressive_worker_reports SET acknowledged_at=NULL WHERE sequence={sequence}"
    _cancelled_middle_receipt_refused(cancelled_v2_hard_contract, change)


@pytest.mark.parametrize("fault", ["terminal-link", "terminal-stage", "middle-stage", "wrong-attempt", "live-ingest",
                                   "coefficient", "payload-media", "foreign-engine", "receipt"])
def test_cancelled_v1_v2_unstaged_hard_solver_keeps_worker_guards(cancelled_v2_hard_contract, fault):
    changes = {
        "terminal-link": "DELETE FROM progressive_worker_evidence_attempts WHERE sequence=9",
        "terminal-stage": "DELETE FROM progressive_worker_evidence_receipts WHERE sequence=9",
        "middle-stage": "UPDATE progressive_worker_evidence_receipts SET content_signature=repeat('d',64) WHERE sequence=8",
        "wrong-attempt": "UPDATE progressive_worker_evidence_attempts SET result_attempt_id=gen_random_uuid() WHERE sequence=8",
        "live-ingest": "UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid()",
        "coefficient": "UPDATE result_attempts SET cl=0",
        "payload-media": "UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{images}','{\"p\":\"retained.png\"}')",
        "foreign-engine": "UPDATE result_attempts SET engine_job_id='foreign-engine'",
        "receipt": "UPDATE progressive_worker_hub_receipts SET receipt=jsonb_set(receipt,'{reportContentSignature}',to_jsonb(repeat('d',64)))",
    }
    _cancelled_middle_receipt_refused(cancelled_v2_hard_contract, changes[fault])


@pytest.mark.parametrize("status", ["failed", "running", "done"])
def test_cancelled_v1_v2_failed_hub_requires_cancelled_worker(cancelled_v2_failed_pair_contract, status):
    _cancelled_middle_receipt_refused(cancelled_v2_failed_pair_contract,
                                    f"UPDATE sim_jobs SET status='{status}'")


@pytest.mark.parametrize("hub_side,change", [
    (True, "UPDATE sim_jobs SET status='cancelled'"),
    (True, "UPDATE sim_jobs SET engine_state='cancelled'"),
    (True, "UPDATE sim_jobs SET status='running',engine_state='running'"),
    (False, "UPDATE sim_jobs SET engine_state='running'"),
    (True, "UPDATE sim_jobs SET completed_cases=1"),
    (True, "UPDATE sim_jobs SET completed_cases=3"),
    (False, "UPDATE sim_jobs SET completed_cases=1"),
    (False, "UPDATE sim_jobs SET completed_cases=3"),
])
def test_cancelled_v1_v2_failed_hub_holds_other_state_count_pairings(
        cancelled_v2_failed_pair_contract, hub_side, change):
    peer = cancelled_v2_failed_pair_contract
    with _cancelled_diagnostic_transaction(peer, hub_side, change) as query:
        ready, held = peer["module"]["snapshot"](query, peer["pairs"], hub_side,
            allow_unstaged_diagnostics=True, authenticated_diagnostics=peer["hub"])
        assert ready == {} and set(held) == {peer["data"]["job"]}


@pytest.mark.parametrize("count", [1, 3])
def test_cancelled_v1_v2_failed_hub_does_not_admit_other_complete_counts(obsolete_attempt_database, count):
    with _cancelled_diagnostic_peer(obsolete_attempt_database, **_cancelled_producer_defaults(), count=count,
            version=2, failureKind="hard_solver", noHubAttempts=True, fullInitialReport=True) as peer:
        for hub_side in (True, False):
            with _cancelled_diagnostic_transaction(peer, hub_side) as query:
                assert query("SELECT completed_cases FROM sim_jobs") == [str(count)]
                ready, held = peer["module"]["snapshot"](query, peer["pairs"], hub_side,
                    allow_unstaged_diagnostics=True)
                assert ready == {} and set(held) == {peer["data"]["job"]}


@pytest.mark.parametrize("hub_side", [True, False], ids=["hub", "worker"])
def test_cancelled_v1_v2_failed_hub_keeps_failed_terminal_report(cancelled_v2_failed_pair_contract, hub_side):
    peer = cancelled_v2_failed_pair_contract
    table = "progressive_remote_reports" if hub_side else "progressive_worker_reports"
    change = f"""UPDATE {table} SET report=jsonb_set(jsonb_set(report,
        '{{status,state}}','"cancelled"'),'{{result,state}}','"cancelled"') WHERE sequence=9"""
    with _cancelled_diagnostic_transaction(peer, hub_side, change) as query:
        ready, held = peer["module"]["snapshot"](query, peer["pairs"], hub_side,
            allow_unstaged_diagnostics=True, authenticated_diagnostics=peer["hub"])
        assert ready == {} and set(held) == {peer["data"]["job"]}


def test_cancelled_v1_v2_failed_hub_keeps_cross_host_engine_identity(cancelled_v2_failed_pair_contract):
    peer = cancelled_v2_failed_pair_contract
    m, job = peer["module"], peer["data"]["job"]
    # The previously supported cancelled-engine worker remains locally valid,
    # but it cannot be paired with this failed-engine Hub proof.
    with _cancelled_diagnostic_transaction(peer, False, "UPDATE sim_jobs SET engine_state='cancelled'") as query:
        worker, held = m["snapshot"](query, peer["pairs"], False,
            allow_unstaged_diagnostics=True, authenticated_diagnostics=peer["hub"])
        assert held == {}
        with pytest.raises(ValueError, match="installation identity"):
            m["compare"](job, peer["hub"][job], worker[job], query, allow_unstaged_diagnostics=True)


@pytest.mark.parametrize("fault", ["hub-attempt", "hub-result", "source", "receipt", "mixed-version", "mixed-failure",
                                   "member", "not-cancelled"])
def test_cancelled_v1_v2_unstaged_hard_solver_keeps_hub_scope_disjoint(cancelled_v2_hard_contract, fault):
    peer = cancelled_v2_hard_contract
    m, job = peer["module"], peer["data"]["job"]
    worker = peer["schemas"][1]
    if fault == "hub-attempt": change = f"INSERT INTO result_attempts SELECT * FROM {worker}.result_attempts WHERE aoa_deg=-2"
    elif fault == "hub-result": change = f"INSERT INTO results SELECT * FROM {worker}.results WHERE aoa_deg=-2"
    elif fault == "source":
        change = "UPDATE progressive_remote_report_sources SET case_slug='foreign-case' WHERE sequence=6"
    elif fault == "receipt": change = "DELETE FROM progressive_remote_diagnostic_receipts WHERE sequence=6"
    elif fault == "mixed-version":
        change = "UPDATE progressive_remote_diagnostic_receipts SET receipt=(receipt-'failureKind')||'{\"version\":1}'::jsonb WHERE sequence=6"
    elif fault == "mixed-failure":
        change = "UPDATE progressive_remote_diagnostic_receipts SET receipt=jsonb_set(receipt,'{failureKind}','\"infrastructure\"') WHERE sequence=6"
    elif fault == "member": change = "DELETE FROM progressive_report_archive_members WHERE sequence=6"
    else: change = "UPDATE sim_jobs SET status='failed',engine_state='failed'"
    with _cancelled_diagnostic_transaction(peer, True, change) as query:
        hub, held = m["snapshot"](query, peer["pairs"], True, allow_unstaged_diagnostics=True)
        if held:
            assert hub == {} and set(held) == {job}
        else:
            assert hub[job][3][0].get("unstagedHardSolver") is not True or fault == "source"
            cloud = _cancelled_diagnostic_cloud(m, peer["data"], hub[job][3])
            assert cloud.get("error") and cloud["checked"] == 0


@pytest.mark.parametrize("fault", ["missing", "generation", "truncated"])
def test_cancelled_v1_v2_unstaged_hard_solver_requires_fresh_cloud_originals(cancelled_v2_hard_contract, fault):
    peer = cancelled_v2_hard_contract
    cloud = _cancelled_diagnostic_cloud(peer["module"], peer["data"], peer["hub"][peer["data"]["job"]][3], fault)
    assert cloud.get("error") and cloud["checked"] == 0 and not cloud.get("diagnostics")


def test_cancelled_v1_v2_unstaged_hard_solver_never_uses_unconfirmed_originals(cancelled_v2_hard_contract):
    import copy

    peer = cancelled_v2_hard_contract
    m, job = peer["module"], peer["data"]["job"]
    hub = copy.deepcopy(peer["hub"])
    for point in hub[job][3]:
        point.pop("verified")
    with _cancelled_diagnostic_transaction(peer, False) as query:
        with pytest.raises(ValueError, match="unproved diagnostic copy inventory"):
            m["snapshot"](query, peer["pairs"], False, allow_unstaged_diagnostics=True,
                            authenticated_diagnostics=hub)


@pytest.mark.parametrize("fault", ["missing", "wrong-job", "wrong-state"])
def test_cancelled_v1_v2_unstaged_hard_solver_keeps_cancellation_fence(
        cancelled_v2_hard_contract, tmp_path, fault):
    from types import SimpleNamespace

    peer = cancelled_v2_hard_contract
    m, job = peer["module"], peer["data"]["job"]
    with _cancelled_diagnostic_transaction(peer, False) as query:
        worker, held = m["snapshot"](query, peer["pairs"], False, allow_unstaged_diagnostics=True,
                                     authenticated_diagnostics=peer["hub"])
        assert held == {}
        points = m["compare"](job, peer["hub"][job], worker[job], query, allow_unstaged_diagnostics=True)
        state = _cancelled_native_workspace(tmp_path,
            SimpleNamespace(module=m, data=peer["data"], points=points, count=2))
        marker = state.fence / ".submission-cancelled.json"
        if fault == "missing": marker.unlink()
        else: _write_json(marker, {"job_id": "00000000-0000-0000-0000-000000000001" if fault == "wrong-job" else job,
                                   "state": "accepted" if fault == "wrong-state" else "cancelled"})
        with pytest.raises((FileNotFoundError, ValueError)):
            m["retire"](*state.args, False, None, preservation=state.preservation)
        assert state.root.is_dir() and not (state.fence / m["JOURNAL"]).exists()


def test_cancelled_v1_v2_unstaged_hard_solver_passes_opt_in_through_hub_controller(
        cancelled_v2_hard_contract, monkeypatch):
    import ast
    from types import SimpleNamespace

    peer = cancelled_v2_hard_contract
    m, job = peer["module"], peer["data"]["job"]
    scope = m["inspect_group"].__globals__
    sent, preserved = [], []
    def transport(command, **options):
        assert command[0] == "isolated-fixture-transport"
        if not options["input"].startswith("# isolated transport fixture\n"):
            groups = json.loads(options["input"])
            assert groups == {job: [pin]}
            preserved.append(groups)
            return SimpleNamespace(returncode=0, stdout=json.dumps({job: terminal_cloud}))
        call = ast.parse(options["input"].splitlines()[-1]).body[0].value
        assert isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id == "remote"
        sent.append(json.loads(ast.literal_eval(call.args[0].value.args[0])))
        return SimpleNamespace(stdout=json.dumps({"ok": {}, "held": {job: "transport-only-fixture"}}))
    monkeypatch.setitem(m["N"], "ssh", lambda _: ["isolated-fixture-transport"])
    monkeypatch.setitem(scope, "cloud_check", lambda _: {job: peer["cloud"]})
    with _cancelled_diagnostic_transaction(peer, True) as query:
        pin = m["delivered_report_pins"](query, peer["pairs"])[job]
        terminal_cloud = _cancelled_diagnostic_cloud(m, peer["data"], [pin], script_name="TERMINAL_REPORT_CLOUD")
        m["validate_terminal_cloud"]([pin], terminal_cloud)
        monkeypatch.setattr(scope["subprocess"], "run", transport)
        result = m["inspect_group"](query, peer["pairs"], None, "# isolated transport fixture",
                                     allow_unstaged_diagnostics=True)
    assert result["ok"] == {} and set(result["held"]) == {job}
    assert preserved == [{job: [pin]}]
    assert len(sent) == 1 and sent[0][-1] is True
    assert all(point["unstagedHardSolver"] is True for point in sent[0][1][job][3])


@pytest.mark.parametrize("fields", [{"cl": 0}, {"converged": True}, {"images": {"p": "real.png"}},
    {"video": {"p": "real.mp4"}}, {"force_history": {"t": [0, 1], "cl": [0, 0], "cd": [0, 0]}},
    {"evidence_artifacts": [{"kind": "engine_bundle", "path": "a0/evidence/raw.tar.zst"}]}])
def test_cancelled_v1_v2_unstaged_hard_solver_refuses_signed_science_and_media(obsolete_attempt_database, fields):
    with _cancelled_diagnostic_peer(obsolete_attempt_database, **_cancelled_producer_defaults(),
            count=2, version=2, failureKind="hard_solver", noHubAttempts=True, cancelledHub=True,
            fullInitialReport=True, pointOverrides=[fields], compactHub=True) as peer:
        m, job = peer["module"], peer["data"]["job"]
        with _cancelled_diagnostic_transaction(peer, True) as query:
            hub, held = m["snapshot"](query, peer["pairs"], True, allow_unstaged_diagnostics=True)
            assert held == {}
            cloud = _cancelled_diagnostic_cloud(m, peer["data"], hub[job][3])
            assert cloud.get("error") and cloud["checked"] == 0 and not cloud.get("diagnostics")


@pytest.mark.parametrize("compacted_anchor", [False, True], ids=["raw-anchor", "compacted-anchor"])
def test_cancelled_v1_unstaged_raw_copies_require_explicit_flag(cancelled_unstaged_contract, tmp_path, compacted_anchor):
    from types import SimpleNamespace

    peer = cancelled_unstaged_contract
    m, job = peer["module"], peer["data"]["job"]
    retained = ["results", "result_attempts", "progressive_worker_reports",
                "progressive_worker_evidence_attempts", "progressive_worker_evidence_receipts",
                "progressive_worker_hub_receipts", "progressive_remote_diagnostic_receipts",
                "progressive_report_archive_bundles", "progressive_report_archive_members",
                "progressive_cfd_evidence", "solver_evidence_artifacts", "attempt_evidence_archives"]
    def evidence():
        return {schema: {table: peer["sql"](f"SELECT coalesce(jsonb_agg(item ORDER BY item::text),'[]'::jsonb) "
                    f"FROM (SELECT to_jsonb(x) item FROM {schema}.{table} x) stored") for table in retained}
                for schema in peer["schemas"]}
    before = evidence()
    change = peer["compact"] + " AND w.sequence=5" if compacted_anchor else ""
    with _cancelled_diagnostic_transaction(peer, False, change) as query:
        worker, held = m["snapshot"](query, peer["pairs"], False)
        assert worker == {} and set(held) == {job}
        worker, held = m["snapshot"](query, peer["pairs"], False, allow_unstaged_diagnostics=True)
        assert held == {} and len(worker[job][3]) == 8
        for point in worker[job][3]:
            assert point["seq"] == 3 and point["reportedSeq"] == 5
            assert [copy["seq"] for copy in point["copies"]] == [3, 4, 5]
            assert [copy["rawUnstaged"] for copy in point["copies"]] == [True, True, False]
            for raw in point["copies"][:2]:
                assert raw["staged"] is raw["member"] is raw["memberSize"] is None
            assert point["copies"][-1]["staged"] == point["copies"][-1]["report"]
        with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs"):
            m["compare"](job, peer["hub"][job], worker[job], query)
        points = m["compare"](job, peer["hub"][job], worker[job], query, allow_unstaged_diagnostics=True)
        authority = m["digest"]([peer["hub"][job], worker[job], peer["cloud"]])
        state = _cancelled_native_workspace(tmp_path, SimpleNamespace(module=m, data=peer["data"], points=points, count=8))
        args = (*state.args[:4], authority, *state.args[5:])
        plan = m["retire"](*args, False, None, preservation=state.preservation)
        assert m["retire"](*args, True, plan["plan"], preservation=state.preservation) == plan
        m["confirm_retirement"](tmp_path, job, plan)
        assert not state.root.exists()
    # No association, staging row, original report or scientific record is
    # manufactured, edited, compacted or removed by the optional proof.
    assert evidence() == before


@pytest.mark.parametrize("fault", [
    "original-missing", "middle-missing", "raw-body", "raw-point", "raw-total", "raw-signature",
    "raw-assignment", "raw-unacknowledged", "raw-compacted", "raw-science",
    "raw-staged", "raw-staged-mismatch", "raw-linked-without-staging", "wrong-attempt", "wrong-point",
    "anchor-link", "anchor-staging", "anchor-staging-mismatch", "anchor-member", "anchor-member-changed",
    "anchor-bundle", "anchor-body", "no-late-anchor", "anchor-not-final", "extra-earlier-copy",
    "extra-foreign-copy", "extra-empty-copy",
    "completed-total", "attempt-projection", "attempt-science", "receipt", "live-ingest-lease",
])
def test_cancelled_v1_unstaged_raw_copies_fail_closed(cancelled_unstaged_contract, fault):
    peer = cancelled_unstaged_contract
    m, job = peer["module"], peer["data"]["job"]
    point = peer["data"]["points"][0]
    if fault.endswith("-missing"):
        seq = 3 if fault == "original-missing" else 4
        change = f"DELETE FROM progressive_worker_reports WHERE sequence={seq}"
    elif fault in ("raw-body", "raw-total", "raw-point", "raw-science", "raw-assignment", "anchor-body"):
        path, value, seq = {
            "raw-body": ("result,mesh_recovery_version", "2", 4),
            "raw-total": ("status,total_cases", "9", 4),
            "raw-point": ("result,polars,0,attempts,0,error", '"changed original"', 4),
            "raw-science": ("result,polars,0,attempts,0,cl", "0.1", 4),
            "raw-assignment": ("assignmentSignature", '"' + "d" * 64 + '"', 4),
            "anchor-body": ("result,mesh_recovery_version", "2", 5),
        }[fault]
        change = f"UPDATE progressive_worker_reports SET report=jsonb_set(report,'{{{path}}}','{value}') WHERE sequence={seq}"
    elif fault == "raw-signature":
        change = "UPDATE progressive_worker_reports SET content_signature=repeat('d',64) WHERE sequence=4"
    elif fault == "raw-unacknowledged":
        change = "UPDATE progressive_worker_reports SET acknowledged_at=NULL WHERE sequence=4"
    elif fault == "raw-compacted":
        change = "UPDATE progressive_worker_reports SET report=progressive_report_compact_header(report) WHERE sequence=4"
    elif fault in ("raw-staged", "raw-staged-mismatch"):
        signature = "content_signature" if fault == "raw-staged" else "repeat('d',64)"
        change = f"""INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
            SELECT sim_job_id,sequence,{signature} FROM progressive_worker_reports WHERE sequence=4"""
    elif fault in ("raw-linked-without-staging", "wrong-attempt", "wrong-point"):
        attempt = "gen_random_uuid()" if fault == "wrong-attempt" else "result_attempt_id"
        signature = "repeat('d',64)" if fault == "wrong-point" else "point_content_signature"
        change = f"""INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
            SELECT sim_job_id,4,{attempt},{signature} FROM progressive_worker_hub_receipts
            WHERE point_content_signature='{point['signature']}'"""
    elif fault == "anchor-link":
        change = f"DELETE FROM progressive_worker_evidence_attempts WHERE point_content_signature='{point['signature']}'"
    elif fault == "anchor-staging":
        change = "DELETE FROM progressive_worker_evidence_receipts WHERE sequence=5"
    elif fault == "anchor-staging-mismatch":
        change = "UPDATE progressive_worker_evidence_receipts SET content_signature=repeat('d',64) WHERE sequence=5"
    elif fault == "anchor-member":
        change = "DELETE FROM progressive_report_archive_members WHERE sequence=5"
    elif fault == "anchor-member-changed":
        change = "UPDATE progressive_report_archive_members SET report_sha256=repeat('d',64) WHERE sequence=5"
    elif fault == "anchor-bundle":
        # Verification is NOT NULL in the migrated schema. Use a valid bundle
        # with inconsistent ownership rather than an impossible missing value.
        change = "UPDATE progressive_report_archive_bundles SET source_kind='remote'"
    elif fault == "no-late-anchor":
        change = "UPDATE progressive_worker_hub_receipts SET sequence=3"
    elif fault in ("anchor-not-final", "extra-earlier-copy", "extra-foreign-copy", "extra-empty-copy"):
        seq = 6 if fault == "anchor-not-final" else 2
        report = f"jsonb_set(report,'{{sequence}}','{seq}')"
        if fault == "extra-foreign-copy":
            report = f"""jsonb_set({report},'{{result,polars,0,attempts}}',jsonb_build_array(
                jsonb_set(report#>'{{result,polars,0,attempts,0}}','{{case_slug}}','"foreign"')))"""
        elif fault == "extra-empty-copy":
            report = f"jsonb_set({report},'{{result,polars,0,attempts}}','[]')"
        change = f"""INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,acknowledged_at)
            SELECT sim_job_id,{seq},repeat('d',64),{report},now()
            FROM progressive_worker_reports WHERE sequence=3"""
    elif fault == "completed-total":
        change = "UPDATE sim_jobs SET completed_cases=7"
    elif fault == "attempt-projection":
        change = "UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{error}','\"changed attempt\"')"
    elif fault == "attempt-science":
        change = "UPDATE result_attempts SET cl=0.1"
    elif fault == "live-ingest-lease":
        change = "UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid()"
    else:
        change = "UPDATE progressive_worker_hub_receipts SET receipt=jsonb_set(receipt,'{reportContentSignature}',to_jsonb(repeat('d',64)))"
    with _cancelled_diagnostic_transaction(peer, False, change) as query:
        worker, held = m["snapshot"](query, peer["pairs"], False, allow_unstaged_diagnostics=True)
        if held:
            assert worker == {} and set(held) == {job}
        else:
            with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs|diagnostic receipt|unproved worker report copy"):
                m["compare"](job, peer["hub"][job], worker[job], query, allow_unstaged_diagnostics=True)


@pytest.mark.parametrize("fault", ["missing", "generation", "truncated"])
def test_cancelled_v1_unstaged_raw_copies_still_require_fresh_original_custody(cancelled_unstaged_contract, fault):
    import copy

    peer = cancelled_unstaged_contract
    m, job = peer["module"], peer["data"]["job"]
    cloud = _cancelled_diagnostic_cloud(m, peer["data"], peer["hub"][job][3], fault)
    assert cloud.get("error") and cloud["checked"] == 0 and not cloud.get("diagnostics")
    hub = copy.deepcopy(peer["hub"][job])
    for point in hub[3]:
        point.pop("verified")
    with _cancelled_diagnostic_transaction(peer, False) as query:
        worker, held = m["snapshot"](query, peer["pairs"], False, allow_unstaged_diagnostics=True)
        assert held == {}
        with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs"):
            m["compare"](job, hub, worker[job], query, allow_unstaged_diagnostics=True)


@pytest.mark.parametrize("fault", ["expired-lease", "live-job", ".submission.lock", ".execute.lock", ".publication.lock",
                                   "local-science", "local-archive", "changed-plan"])
def test_cancelled_v1_unstaged_raw_copies_preserve_native_ownership_guards(cancelled_unstaged_contract, tmp_path, fault):
    import fcntl
    from types import SimpleNamespace

    peer = cancelled_unstaged_contract
    m, job = peer["module"], peer["data"]["job"]
    with _cancelled_diagnostic_transaction(peer, False) as query:
        worker, held = m["snapshot"](query, peer["pairs"], False, allow_unstaged_diagnostics=True)
        assert held == {}
        points = m["compare"](job, peer["hub"][job], worker[job], query, allow_unstaged_diagnostics=True)
        state = _cancelled_native_workspace(tmp_path, SimpleNamespace(module=m, data=peer["data"], points=points, count=8))
        plan = m["retire"](*state.args, False, None, preservation=state.preservation)
        args = list(state.args)
        with contextlib.ExitStack() as locks:
            if fault == "expired-lease":
                args[6] = lambda: False
            elif fault == "live-job":
                args[5] = {job}
            elif fault == "local-science":
                result = state.result
                result["polars"][0]["attempts"][0]["cl"] = 0.1
                _write_json(state.root / "result.json", result)
            elif fault == "local-archive":
                _write(state.root / "cases/condition/a0/evidence/engine_evidence.tar.zst", b"unpublished science")
            elif fault == "changed-plan":
                plan = {"plan": "d" * 64}
            else:
                path = (state.fence if fault == ".submission.lock" else state.root) / fault
                lock = locks.enter_context(path.open("rb"))
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with pytest.raises((ValueError, BlockingIOError)):
                m["retire"](*args, True, plan["plan"], preservation=state.preservation)
        assert state.root.is_dir() and not (state.fence / m["JOURNAL"]).exists()


def test_cancelled_v1_compacted_hub_and_worker_reports_keep_exact_raw_member_proof(
        cancelled_compacted_projection_contract):
    import copy

    peer = cancelled_compacted_projection_contract
    m, job = peer["module"], peer["data"]["job"]
    with _cancelled_diagnostic_transaction(peer, False, peer["compact"]) as query:
        worker, held = m["snapshot"](query, peer["pairs"], False)
        assert held == {}
        m["compare"](job, peer["hub"][job], worker[job], query)
        diagnostic = m["compare_diagnostic"](job, peer["hub"][job], worker[job], query)
        assert diagnostic["mismatchCount"] == 0, diagnostic
        missing_display_method = copy.deepcopy(peer["hub"])
        for point in missing_display_method[job][3]:
            point["method"] = None
        assert m["compare_diagnostic"](job, missing_display_method[job], worker[job], query)["mismatchCount"] == 0
        for local in worker[job][3]:
            signed = next(p for p in peer["hub"][job][3] if p["point"] == local["point"])
            assert [p["member"] for p in local["copies"]] == [p["member"] for p in signed["verified"]["copies"]]
            assert [p["memberSize"] for p in local["copies"]] == [p["memberSize"] for p in signed["verified"]["copies"]]
            assert any(h["reportBody"] != s["reportBody"]
                       for h, s in zip(signed["copies"], signed["verified"]["copies"]))

        changed = copy.deepcopy(peer["hub"])
        changed[job][3][0]["copies"][0]["reportBody"]["result"]["mesh_recovery_version"] = 99
        with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs"):
            m["compare"](job, changed[job], worker[job], query)

        changed = copy.deepcopy(peer["hub"])
        changed[job][3][0]["copies"][0]["member"] = "d" * 64
        with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs"):
            m["compare"](job, changed[job], worker[job], query)


def test_cancelled_diagnostic_marks_extra_copy_unverified_without_comparing_its_body():
    import runpy

    m = runpy.run_path(str(Path(__file__).parents[1] / "scripts/deploy/retire-cancelled-delivered-hz.py"))
    point, report = "a" * 64, "b" * 64
    member = "c" * 64
    extra_report, extra_member = "d" * 64, "e" * 64
    body = {"version": 1, "executionId": "00000000-0000-0000-0000-000000000001"}
    copy_row = {"seq": 3, "report": report, "member": member, "memberSize": 1, "reportBody": body}
    extra_row = {"seq": 4, "report": extra_report, "member": extra_member, "memberSize": 2,
                 "reportBody": {"unexpected": True}}
    hub_point = {
        "diagnostic": {"version": 1}, "point": point, "seq": 3,
        "report": report, "sourceCase": "condition", "sourceAlpha": 1, "method": None,
        "copies": [copy_row, extra_row],
        "verified": {"point": {"case_slug": "condition", "aoa_deg": 1, "method_key": "openfoam.rans"},
                     "report": body, "copies": [copy_row],
                     "projection": {"methodKey": "openfoam.rans"},
                     "attempt": {"projection": {"methodKey": "openfoam.rans"}}},
        "attempt": {"id": "attempt", "projection": {"methodKey": "openfoam.rans"}},
    }
    worker_point = {
        "case": "condition", "alpha": 1, "method": "openfoam.rans", "failure": "material_domain",
        "point": point, "seq": 3, "reportedSeq": 3, "report": report,
        "diagnostic": {"version": 1}, "attempt": {"projection": {"methodKey": "openfoam.rans"}},
        "copies": [{**copy_row, "staged": report}, {**extra_row, "staged": extra_report}],
    }
    result = m["compare_diagnostic"]("00000000-0000-0000-0000-000000000001",
        ["failed", 1, "p", [hub_point], None], ["failed", 1, "p", [worker_point], None], lambda _: [])
    assert result["mismatchCount"] == 1
    mismatch = result["mismatches"][0]
    assert {"copy-membership", "copy-signature", "unverified-copy"} <= set(mismatch["categories"])
    assert mismatch["bodyDifferences"] == []
    assert mismatch["unverifiedCopies"][0]["sequence"] == 4


@pytest.mark.parametrize("compacted", [False, True], ids=["inline", "compacted"])
def test_cancelled_v1_repeated_sequence_keeps_every_proof(cancelled_replay_contract, tmp_path, compacted):
    from types import SimpleNamespace

    peer = cancelled_replay_contract
    assert sum(r["stopProof"] is not None for r in peer["data"]["reports"]) == 1
    assert peer["sql"](f"SELECT count(*) FROM {peer['schemas'][1]}.progressive_worker_reports WHERE stopped_engine_job_id='{peer['data']['job']}'") == "1"
    worker, points = _cancelled_pattern_points(peer, compacted)
    for repeated in worker[3]:
        expected = [r["sequence"] for r in peer["data"]["reports"]
                    if r["sequence"] >= repeated["seq"]]
        assert repeated["seq"] == repeated["reportedSeq"] == expected[0]
        assert [p["seq"] for p in repeated["copies"]] == expected
        proof = next(p for p in peer["hub"][peer["data"]["job"]][3] if p["point"] == repeated["point"])
        assert [p["seq"] for p in proof["copies"]] == expected
        assert [p["seq"] for p in proof["verified"]["copies"]] == expected
        assert proof["attempt"]["id"] and repeated["attempt"]["id"]
    contract = SimpleNamespace(module=peer["module"], data=peer["data"], points=points, count=8)
    state = _cancelled_native_workspace(tmp_path, contract)
    plan = peer["module"]["retire"](*state.args, False, None, preservation=state.preservation)
    assert peer["module"]["retire"](*state.args, True, plan["plan"], preservation=state.preservation) == plan
    peer["module"]["confirm_retirement"](tmp_path, peer["data"]["job"], plan)
    for hub, schema in zip((True, False), peer["schemas"]):
        assert peer["sql"](f"SELECT count(*) FROM {schema}.result_attempts") == "8"
        assert peer["sql"](f"SELECT count(*) FROM {schema}.progressive_remote_diagnostic_receipts") == ("8" if hub else "0")


@pytest.mark.parametrize("compacted", [False, True], ids=["inline", "compacted"])
def test_cancelled_v1_multiple_catalogs_preserve_every_signed_copy(cancelled_multiple_catalog_contract, tmp_path, compacted):
    from types import SimpleNamespace

    peer = cancelled_multiple_catalog_contract
    job = peer["data"]["job"]
    worker, points = _cancelled_pattern_points(peer, compacted)
    assert len(peer["data"]["catalogs"]) in (2, 3)
    for point in peer["hub"][job][3]:
        assert {c["seq"] for c in point["verified"]["copies"]} == {c["seq"] for c in point["copies"]}
        assert all(c["archiveIdentity"]["generation"] for c in point["copies"])
    state = _cancelled_native_workspace(tmp_path, SimpleNamespace(module=peer["module"], data=peer["data"], points=points, count=8))
    plan = peer["module"]["retire"](*state.args, False, None, preservation=state.preservation)
    assert state.root.exists()
    assert peer["module"]["retire"](*state.args, True, plan["plan"], preservation=state.preservation) == plan
    peer["module"]["confirm_retirement"](tmp_path, job, plan)
    assert not state.root.exists()
    for schema in peer["schemas"]:
        assert peer["sql"](f"SELECT completed_cases FROM {schema}.sim_jobs WHERE id='{job}'") == "8"
        assert peer["sql"](f"SELECT count(*) FROM {schema}.result_attempts WHERE status='failed' AND valid_for_polar=false AND converged=false") == "8"
        assert peer["sql"](f"SELECT count(*) FROM {schema}.result_attempts WHERE evidence_payload->>'failure_disposition'='material_domain' AND error IS NOT NULL") == "8"
        assert peer["sql"](f"SELECT count(*) FROM {schema}.result_attempts WHERE status='done' OR valid_for_polar=true OR cl IS NOT NULL OR cd IS NOT NULL OR cm IS NOT NULL") == "0"
        assert peer["sql"](f"SELECT count(*) FROM {schema}.results WHERE status='done'") == "0"


@pytest.mark.parametrize("compacted", [False, True], ids=["inline", "compacted"])
def test_cancelled_v1_multiple_catalogs_heartbeats_preserve_all_sources(
        cancelled_heartbeat_catalog_contract, tmp_path, compacted):
    from types import SimpleNamespace

    peer = cancelled_heartbeat_catalog_contract
    m, job = peer["module"], peer["data"]["job"]
    worker, points = _cancelled_pattern_points(peer, compacted)
    total = len(peer["data"]["reports"])
    assert [c["archiveIdentity"]["memberCount"] for c in peer["data"]["catalogs"]] == [128, 128, total - 256]
    assert sum(r["result"] is None for r in peer["data"]["reports"]) == total - 7
    originals = sorted(peer["hub"][job][3], key=lambda p:p["sourceAlpha"])
    assert [len(p["verified"]["copies"]) for p in originals] == [7, 6, 5, 5, 4, 3, 2, 1]
    assert [len({c["archiveIdentity"]["objectKey"] for c in p["copies"]}) for p in originals] == [3, 3, 3, 3, 2, 2, 1, 1]
    assert all(p["attempt"] is None and p["diagnosticOnly"] is True for p in originals)
    assert all({c["seq"] for c in p["copies"]} == {c["seq"] for c in p["verified"]["copies"]} for p in originals)
    state = _cancelled_native_workspace(tmp_path, SimpleNamespace(module=m, data=peer["data"], points=points, count=8))
    plan = m["retire"](*state.args, False, None, preservation=state.preservation)
    assert state.root.exists() and state.result["polars"][0]["points"] == []
    assert m["retire"](*state.args, True, plan["plan"], preservation=state.preservation) == plan
    m["confirm_retirement"](tmp_path, job, plan)
    assert not state.root.exists()
    for hub, schema in zip((True, False), peer["schemas"]):
        assert peer["sql"](f"SELECT completed_cases FROM {schema}.sim_jobs WHERE id='{job}'") == "8"
        assert peer["sql"](f"SELECT count(*) FROM {schema}.progressive_remote_diagnostic_receipts") == ("8" if hub else "0")
        assert peer["sql"](f"SELECT count(*) FROM {schema}.result_attempts") == ("0" if hub else "8")
        assert peer["sql"](f"SELECT count(*) FROM {schema}.result_attempts WHERE status='done' OR valid_for_polar=true OR cl IS NOT NULL OR cd IS NOT NULL OR cm IS NOT NULL") == "0"
        assert peer["sql"](f"SELECT count(*) FROM {schema}.results WHERE status='done'") == "0"


@pytest.mark.parametrize("fault", ["missing", "generation", "truncated"])
def test_cancelled_v1_multiple_catalogs_heartbeats_refuse_late_corruption(cancelled_heartbeat_catalog_contract, fault):
    peer = cancelled_heartbeat_catalog_contract
    job = peer["data"]["job"]
    cloud = _cancelled_diagnostic_cloud(peer["module"], peer["data"], peer["hub"][job][3], fault)
    assert cloud["error"] == {"missing": "missing", "generation": "generation", "truncated": "diagnostic-archive"}[fault]
    # Every point uses the last catalog, even when its first exact source was
    # authenticated hundreds of heartbeat members earlier. Nothing may escape.
    assert cloud["checked"] == 0 and not cloud.get("diagnostics")
    assert "fixture/" not in json.dumps(cloud)


@pytest.mark.parametrize("fault", ["member-limit", "copy-limit", "byte-limit", "inventory", "hidden-member"])
def test_cancelled_v1_multiple_catalogs_heartbeats_keep_bounded_inventories(cancelled_heartbeat_catalog_contract, fault):
    import copy

    peer = cancelled_heartbeat_catalog_contract
    originals = sorted(peer["hub"][peer["data"]["job"]][3], key=lambda p:p["sourceAlpha"])
    point = copy.deepcopy(originals[0])
    catalogs = [point["archiveIdentity"], *(c["archiveIdentity"] for c in point["copies"])]
    if fault == "copy-limit":
        point["copies"] *= 19  # 133 references exceed the unchanged 128-copy cap.
    elif fault == "member-limit":
        for catalog in catalogs:
            catalog["memberCount"] = 129
    elif fault == "byte-limit":
        for catalog in catalogs:
            catalog["storedByteSize"] = 32 * 1024 * 1024
    elif fault == "inventory":
        for catalog in catalogs:
            if catalog["lastSequence"] == len(peer["data"]["reports"]):
                catalog["memberCount"] -= 1
    else:
        # A signed copy exists in a streamed catalog but is absent from the
        # declared copy inventory. Heartbeats must not hide that omission.
        point["copies"].pop(1)
    # All expected diagnostics must stay present for the disjoint authority;
    # mutate just this verifier request while retaining the other identities.
    entries = [point, *originals[1:]]
    cloud = _cancelled_diagnostic_cloud(peer["module"], peer["data"], entries)
    assert cloud["error"] == {"member-limit": "diagnostic-member-limit", "copy-limit": "diagnostic-copy-limit",
        "byte-limit": "diagnostic-byte-limit", "inventory": "diagnostic-member-limit", "hidden-member": "diagnostic"}[fault]
    assert point["point"] not in cloud.get("diagnostics", {})
    assert "fixture/" not in json.dumps({"error": cloud["error"]})


def test_cancelled_v1_multiple_catalogs_mixed_infrastructure_hard_solver_stays_held_in_unstaged_mode(
        obsolete_attempt_database, monkeypatch):
    # Complete archives and eight originals do not authorize a new mixed
    # hard-solver policy in the explicit mode used for this cancelled cohort.
    # Ordinary v2 discovery has a separate, unchanged proof path.
    with _cancelled_diagnostic_peer(obsolete_attempt_database, **_cancelled_producer_defaults(),
            version=2, failureKind="hard_solver", noHubAttempts=True, singleSource=True,
            pointOverrides=[{"failure_disposition": "infrastructure"}], compactHub=True) as peer:
        m, job = peer["module"], peer["data"]["job"]
        def unexpected_cloud(*_args):
            pytest.fail("Mixed hard-solver scope must hold before external transport")
        monkeypatch.setitem(m["inspect_group"].__globals__, "cloud_check", unexpected_cloud)
        with _cancelled_diagnostic_transaction(peer, True) as query:
            result = m["inspect_group"](query, peer["pairs"], None, "# no worker transport",
                                        allow_unstaged_diagnostics=True)
        assert result["ok"] == {} and result["held"] == {job: "hub-archives"}
        detail = result["diagnostics"][job]
        assert detail["scope"] == {"v1Overlap": False, "disjoint": False}
        assert detail["counts"]["qualifiedDiagnostics"] == 1
        assert "isolated material-domain rejection" not in json.dumps(result)


@pytest.mark.parametrize("fault", ["missing", "generation", "truncated"])
def test_cancelled_v1_multiple_catalogs_refuse_unverified_later_stream(cancelled_multiple_catalog_contract, fault):
    peer = cancelled_multiple_catalog_contract
    job = peer["data"]["job"]
    result = _cancelled_diagnostic_cloud(peer["module"], peer["data"], peer["hub"][job][3], fault)
    assert result.get("error")
    # This point is repeated through the final catalog. No first-catalog proof
    # may escape when a later generation/member/tail cannot be authenticated.
    first = peer["data"]["points"][0]["signature"]
    assert first not in result.get("diagnostics", {})


@pytest.mark.parametrize("hub,fault", [(True,"missing-member"),(False,"missing-member"),
    (True,"unverified"),(False,"unverified"),(False,"missing-stage")])
def test_cancelled_v1_multiple_catalogs_keep_copy_authority_guards(cancelled_multiple_catalog_contract, hub, fault):
    peer = cancelled_multiple_catalog_contract
    seq = peer["data"]["reports"][-1]["sequence"]
    if fault == "missing-member":
        change = f"DELETE FROM progressive_report_archive_members WHERE sequence={seq}"
    elif fault == "unverified":
        change = f"ALTER TABLE progressive_report_archive_bundles ALTER COLUMN verified_at DROP NOT NULL; UPDATE progressive_report_archive_bundles SET verified_at=NULL WHERE last_sequence={seq}"
    else:
        change = f"DELETE FROM progressive_worker_evidence_receipts WHERE sequence={seq}"
    job = peer["data"]["job"]
    with _cancelled_diagnostic_transaction(peer, hub, change) as query:
        ready, held = peer["module"]["snapshot"](query, peer["pairs"], hub)
        if held:
            assert ready == {} and set(held) == {job}
        else:
            assert not hub
            with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs"):
                peer["module"]["compare"](job, peer["hub"][job], ready[job], query)


@pytest.mark.parametrize("fault", ["missing-member", "unverified", "completed-count"])
def test_cancelled_v1_multiple_catalogs_hub_holds_report_bounded_counts(cancelled_multiple_catalog_contract, monkeypatch, fault):
    peer = cancelled_multiple_catalog_contract
    m, job = peer["module"], peer["data"]["job"]
    seq = peer["data"]["reports"][-1]["sequence"]
    with _cancelled_diagnostic_transaction(peer, True) as query:
        before = m["hub_scope_diagnostic"](query, job, peer["pairs"][0][1])
    assert before["scope"] == {"v1Overlap": True, "disjoint": False}
    assert before["counts"]["qualifiedDiagnostics"] == before["counts"]["completedCases"] == 8
    assert before["counts"]["sourceCopies"] == before["counts"]["verifiedCopyMembers"]
    if fault == "missing-member":
        change = f"DELETE FROM progressive_report_archive_members WHERE sequence={seq}"
    elif fault == "unverified":
        change = f"ALTER TABLE progressive_report_archive_bundles ALTER COLUMN verified_at DROP NOT NULL; UPDATE progressive_report_archive_bundles SET verified_at=NULL WHERE last_sequence={seq}"
    else:
        change = "UPDATE sim_jobs SET completed_cases=9"
    def unexpected_cloud(*_args):
        pytest.fail("Held Hub scope must not reach cloud or worker transport")
    monkeypatch.setitem(m["inspect_group"].__globals__, "cloud_check", unexpected_cloud)
    with _cancelled_diagnostic_transaction(peer, True, change) as query:
        # A counter mismatch loses job authority before archive discovery.
        # Inspect counts explicitly without changing that earlier refusal.
        if fault == "completed-count":
            detail = m["hub_scope_diagnostic"](query, job, peer["pairs"][0][1])
        # No worker transport can run when the Hub's own inventory is held.
        result = m["inspect_group"](query, peer["pairs"], None, "# no worker transport")
    assert result["ok"] == {}
    assert result["held"] == {job: "hub-owner" if fault == "completed-count" else "hub-archives"}
    if fault != "completed-count":
        detail = result["diagnostics"][job]
    assert detail["kind"] == "hub-readback"
    if fault == "completed-count":
        assert detail["counts"]["completedCases"] == 9 and detail["counts"]["qualifiedDiagnostics"] == 0
        assert detail["scope"] == {"v1Overlap": False, "disjoint": False}
    else:
        assert detail["counts"]["sourceCopies"] > detail["counts"]["verifiedCopyMembers"]
        assert detail["counts"]["qualifiedDiagnostics"] == 0
    serialized = json.dumps(detail)
    assert len(serialized) < 2048 and "isolated material-domain rejection" not in serialized
    assert "reportBody" not in serialized and "evidencePayload" not in serialized and "objectKey" not in serialized


def test_cancelled_v1_single_catalog_still_holds_unstaged_infrastructure_copies(obsolete_attempt_database):
    with _cancelled_diagnostic_peer(obsolete_attempt_database, **_cancelled_producer_defaults(),
            version=2, failureKind="infrastructure", noHubAttempts=True,
            fullInitialReport=True, repeatCount=2, receiptAtFirst=True, cumulativeCopies=True) as raw:
        peer = _cancelled_checked_pattern(raw)
        job = peer["data"]["job"]
        worker, _ = _cancelled_pattern_points(peer)
        with _cancelled_diagnostic_transaction(peer, False) as query:
            assert peer["module"]["compare_diagnostic"](job, peer["hub"][job], worker, query)["mismatchCount"] == 0
            import copy
            different = copy.deepcopy(worker)
            different[3][0]["attempt"]["projection"]["error"] = "private-diagnostic-payload-must-not-leak"
            detail = peer["module"]["compare_diagnostic"](job, peer["hub"][job], different, query)
            assert detail["mismatchCount"] == 1 and detail["mismatches"][0]["projectionFields"] == ["error"]
            assert "private-diagnostic-payload-must-not-leak" not in json.dumps(detail)
            with pytest.raises(ValueError, match="source or attempt differs"):
                peer["module"]["compare"](job, peer["hub"][job], different, query)
        first = peer["data"]["reports"][0]["sequence"]
        with _cancelled_diagnostic_transaction(peer, False,
                f"DELETE FROM progressive_worker_evidence_receipts WHERE sequence>{first}") as query:
            ready, held = peer["module"]["snapshot"](query, peer["pairs"], False)
            if held:
                assert ready == {} and held == {job: "worker-archives"}
            else:
                with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs"):
                    peer["module"]["compare"](job, peer["hub"][job], ready[job], query)


@pytest.mark.parametrize("compacted", [False, True], ids=["inline", "compacted"])
def test_cancelled_v1_staged_infrastructure_middle_receipt_preview_apply_preserves_failure(
        cancelled_staged_infrastructure_contract, tmp_path, compacted):
    from types import SimpleNamespace

    peer = cancelled_staged_infrastructure_contract
    m, job = peer["module"], peer["data"]["job"]
    worker, points = _cancelled_pattern_points(peer, compacted)
    assert sum(len(point["copies"]) for point in worker[3]) == 36
    middle = [point for point in worker[3] if point["reportedSeq"] != point["seq"]]
    assert len(middle) == 1 and middle[0]["seq"] == 8 and middle[0]["reportedSeq"] == 9
    assert middle[0]["diagnostic"]["sequence"] == 8
    assert all(point["method"] == "openfoam.urans" and point["metadataOnly"] is True for point in worker[3])
    with _cancelled_diagnostic_transaction(peer, False, peer["compact"] if compacted else "") as query:
        assert m["compare_diagnostic"](job, peer["hub"][job], worker, query)["mismatchCount"] == 0
    state = _cancelled_native_workspace(tmp_path, SimpleNamespace(module=m, data=peer["data"], points=points, count=8))
    plan = m["retire"](*state.args, False, None, preservation=state.preservation)
    assert state.root.exists()
    assert m["retire"](*state.args, True, plan["plan"], preservation=state.preservation) == plan
    m["confirm_retirement"](tmp_path, job, plan)
    for hub, schema in zip((True, False), peer["schemas"]):
        assert peer["sql"](f"SELECT completed_cases FROM {schema}.sim_jobs WHERE id='{job}'") == "8"
        assert peer["sql"](f"SELECT count(*) FROM {schema}.result_attempts") == ("0" if hub else "8")
        assert peer["sql"](f"SELECT count(*) FROM {schema}.result_attempts WHERE status='failed' AND valid_for_polar=false AND converged=false AND evidence_payload->>'failure_disposition'='infrastructure'") == ("0" if hub else "8")
        assert peer["sql"](f"SELECT count(*) FROM {schema}.result_attempts WHERE valid_for_polar=true OR status='done' OR cl IS NOT NULL OR cd IS NOT NULL OR cm IS NOT NULL") == "0"
        assert peer["sql"](f"SELECT count(*) FROM {schema}.results WHERE status='done'") == "0"


@pytest.mark.parametrize("fault", ["missing-stage", "missing-member", "unverified", "missing-link",
    "wrong-point", "unacknowledged", "assignment", "body", "unique-history", "unique-coefficients",
    "extra-result-report", "missing-stop", "changed-counter", "missing-signed-copy", "hub-overlap", "hub-class"])
def test_cancelled_v1_staged_infrastructure_middle_receipt_refuses_incomplete_proof(
        cancelled_staged_infrastructure_contract, fault):
    import copy

    peer = cancelled_staged_infrastructure_contract
    m, job = peer["module"], peer["data"]["job"]
    point = next(point for point in peer["data"]["points"] if point["sequence"] == 8)
    changes = {
        "missing-stage": "DELETE FROM progressive_worker_evidence_receipts WHERE sequence=9",
        "missing-member": "DELETE FROM progressive_report_archive_members WHERE sequence=9",
        "unverified": "ALTER TABLE progressive_report_archive_bundles ALTER COLUMN verified_at DROP NOT NULL; UPDATE progressive_report_archive_bundles SET verified_at=NULL",
        "missing-link": f"DELETE FROM progressive_worker_evidence_attempts WHERE sequence=10 AND point_content_signature='{point['signature']}'",
        "wrong-point": f"UPDATE progressive_worker_evidence_attempts SET point_content_signature=repeat('d',64) WHERE sequence=10 AND point_content_signature='{point['signature']}'",
        "unacknowledged": "UPDATE progressive_worker_reports SET acknowledged_at=NULL WHERE sequence=9",
        "assignment": "UPDATE progressive_worker_reports SET report=jsonb_set(report,'{assignmentSignature}',to_jsonb(repeat('d',64))) WHERE sequence=9",
        "body": "UPDATE progressive_worker_reports SET report=jsonb_set(report,'{result,mesh_recovery_version}','99') WHERE sequence=9",
        "unique-history": "UPDATE result_attempts SET evidence_payload=evidence_payload||'{\"force_history\":[[0,1]]}'::jsonb",
        "unique-coefficients": "UPDATE result_attempts SET cl=0.1",
        "extra-result-report": """INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,acknowledged_at)
            SELECT sim_job_id,6,repeat('d',64),jsonb_set(report,'{sequence}','6'),now()
            FROM progressive_worker_reports WHERE sequence=4""",
        "missing-stop": "UPDATE progressive_worker_reports SET report=jsonb_set(report,'{stopProof}','null') WHERE sequence=18",
        "changed-counter": "UPDATE progressive_worker_reports SET report=jsonb_set(report,'{status,completed_cases}','7') WHERE sequence=18",
    }
    hub = copy.deepcopy(peer["hub"][job])
    if fault == "missing-signed-copy":
        hub[3][0]["verified"]["copies"] = [c for c in hub[3][0]["verified"]["copies"] if c["seq"] != 18]
    elif fault == "hub-overlap":
        hub[3][0]["attempt"] = {"id": "ambiguous owner"}
    elif fault == "hub-class":
        hub[3][0]["diagnostic"]["failureKind"] = "hard_solver"
    with _cancelled_diagnostic_transaction(peer, False, changes.get(fault, "")) as query:
        ready, held = m["snapshot"](query, peer["pairs"], False)
        if held:
            assert ready == {} and set(held) == {job}
        else:
            with pytest.raises(ValueError, match="diagnostic source or attempt differs|unproved (staged infrastructure|worker report copy)"):
                m["compare"](job, hub, ready[job], query)


@pytest.mark.parametrize("compacted", [False, True], ids=["inline", "compacted"])
def test_cancelled_v1_sparse_cumulative_replay_proves_released_warning(cancelled_released_cell_contract, tmp_path, compacted):
    from types import SimpleNamespace

    peer = cancelled_released_cell_contract
    worker, points = _cancelled_pattern_points(peer, compacted)
    expected_warnings = ["source warning 1", "source warning 2",
                         "released-cell failure quarantined: cell was failed under another job at ingest; canonical row not changed"]
    for repeated in worker[3]:
        expected = [r["sequence"] for r in peer["data"]["reports"]
                    if r["sequence"] >= repeated["seq"]]
        assert repeated["seq"] == repeated["reportedSeq"] == expected[0]
        assert [p["seq"] for p in repeated["copies"]] == expected
        assert repeated["releasedCell"] == {"status": "failed", "underAnotherJob": True}
        assert repeated["attempt"]["projection"]["qualityWarnings"] == expected_warnings
    with _cancelled_diagnostic_transaction(peer, False, peer["compact"] if compacted else "") as query:
        detail = peer["module"]["compare_diagnostic"](peer["data"]["job"], peer["hub"][peer["data"]["job"]], worker, query)
        assert detail["mismatchCount"] == 0
    state = _cancelled_native_workspace(tmp_path, SimpleNamespace(module=peer["module"], data=peer["data"],
                                                                    points=points, count=8))
    plan = peer["module"]["retire"](*state.args, False, None, preservation=state.preservation)
    assert peer["module"]["retire"](*state.args, True, plan["plan"], preservation=state.preservation) == plan
    peer["module"]["confirm_retirement"](tmp_path, peer["data"]["job"], plan)
    assert not state.root.exists()
    for hub, schema in zip((True, False), peer["schemas"]):
        expected = 0 if hub and peer["data"]["diagnosticProofs"][0].get("diagnosticOnly") else 8
        assert peer["sql"](f"SELECT count(*) FROM {schema}.result_attempts") == str(expected)
        assert peer["sql"](f"SELECT count(*) FROM {schema}.result_attempts WHERE status='done' OR valid_for_polar=true") == "0"


@pytest.mark.parametrize("fault", ["warning", "canonical-owner", "canonical-status", "canonical-current",
    "canonical-released", "prefix", "prefix-order", "suffix", "suffix-position", "suffix-duplicate",
    "payload-warnings", "raw-warnings"])
def test_cancelled_v1_released_warning_requires_exact_noncanonical_row(cancelled_released_cell_contract, fault):
    peer = cancelled_released_cell_contract
    job = peer["data"]["job"]
    if fault == "warning":
        change = "UPDATE result_attempts SET quality_warnings=ARRAY['source warning 1','source warning 2','unknown warning']"
    elif fault == "canonical-owner":
        change = f"UPDATE results SET sim_job_id='{job}'"
    elif fault == "canonical-status":
        change = "UPDATE results SET status='done'"
    elif fault == "canonical-current":
        change = "UPDATE results r SET current_result_attempt_id=a.id FROM result_attempts a WHERE a.result_id=r.id"
    elif fault == "canonical-released":
        change = "UPDATE results SET sim_job_id=NULL"
    elif fault == "payload-warnings":
        change = """UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,
          '{quality_warnings}','["changed signed warning"]')"""
    elif fault == "raw-warnings":
        change = """UPDATE progressive_worker_reports SET report=jsonb_set(report,
          '{result,polars,0,attempts,0,quality_warnings}','["changed raw warning"]')"""
    else:
        marker = "released-cell failure quarantined: cell was failed under another job at ingest; canonical row not changed"
        warnings = {
            "prefix": ["changed source warning", "source warning 2", marker],
            "prefix-order": ["source warning 2", "source warning 1", marker],
            "suffix": ["source warning 1", "source warning 2", marker + " extra"],
            "suffix-position": [marker, "source warning 1", "source warning 2"],
            "suffix-duplicate": ["source warning 1", "source warning 2", marker, marker],
        }[fault]
        change = "UPDATE result_attempts SET quality_warnings=ARRAY[" + ",".join("'" + w + "'" for w in warnings) + "]"
    with _cancelled_diagnostic_transaction(peer, False, change) as query:
        worker, held = peer["module"]["snapshot"](
            query, peer["pairs"], False)
        if held:
            assert worker == {} and held == {job: "worker-archives"}
        else:
            assert len(worker[job][3]) == 8
            with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs"):
                peer["module"]["compare"](job, peer["hub"][job], worker[job], query)


@pytest.mark.parametrize("fault", [
    "signed-link", "reported-link", "middle-link", "signed-staged", "reported-staged",
    "signed-ack", "reported-ack", "signed-assignment", "reported-assignment",
    "signed-body", "reported-body", "receipt-sequence", "receipt-signature", "other-attempt", "other-point", "v2-replay", "multiple-stops",
])
def test_cancelled_v1_repeated_sequence_refuses_incomplete_or_different_copies(cancelled_replay_contract, fault):
    peer = cancelled_replay_contract
    job, point = peer["data"]["job"], peer["data"]["points"][-1]
    first, last = point["sequence"], peer["data"]["reports"][-1]["sequence"]
    seq = first if fault.startswith("signed-") else last
    if fault == "middle-link" and last - first < 2:
        seq = first
    elif fault == "middle-link":
        seq = first + 1
    if fault.endswith("-link"):
        change = f"DELETE FROM progressive_worker_evidence_attempts WHERE sequence={seq} AND point_content_signature='{point['signature']}'"
    elif fault.endswith("-staged"):
        change = f"UPDATE progressive_worker_evidence_receipts SET content_signature=repeat('d',64) WHERE sequence={seq}"
    elif fault.endswith("-ack"):
        change = f"UPDATE progressive_worker_reports SET acknowledged_at=NULL WHERE sequence={seq}"
    elif fault.endswith("-assignment"):
        change = f"UPDATE progressive_worker_reports SET report=jsonb_set(report,'{{assignmentSignature}}',to_jsonb(repeat('d',64))) WHERE sequence={seq}"
    elif fault.endswith("-body"):
        change = f"UPDATE progressive_worker_reports SET report=jsonb_set(report,'{{result,mesh_recovery_version}}','2') WHERE sequence={seq}"
    elif fault == "receipt-sequence":
        change = f"UPDATE progressive_worker_hub_receipts SET receipt=jsonb_set(receipt,'{{sequence}}',to_jsonb({last})) WHERE point_content_signature='{point['signature']}'"
    elif fault == "receipt-signature":
        change = f"UPDATE progressive_worker_hub_receipts SET receipt=jsonb_set(receipt,'{{reportContentSignature}}',to_jsonb(repeat('d',64))) WHERE point_content_signature='{point['signature']}'"
    elif fault == "other-attempt":
        change = f"UPDATE progressive_worker_evidence_attempts SET result_attempt_id=gen_random_uuid() WHERE sequence={last} AND point_content_signature='{point['signature']}'"
    elif fault == "v2-replay":
        change = f"""UPDATE progressive_worker_hub_receipts SET receipt=jsonb_set(receipt,'{{version}}','2')||
          '{{"failureKind":"infrastructure"}}'::jsonb WHERE point_content_signature='{point['signature']}';
          UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{{failure_disposition}}','"infrastructure"')
          WHERE aoa_deg={point['point']['aoa_deg']}"""
    elif fault == "multiple-stops":
        change = f"""UPDATE progressive_worker_reports SET report=jsonb_set(jsonb_set(report,
          '{{status,state}}','"failed"'),'{{result,state}}','"failed"')||jsonb_build_object('stopProof',
          (SELECT report->'stopProof' FROM progressive_worker_reports WHERE sequence={last})) WHERE sequence={first}"""
    else:
        change = f"UPDATE progressive_worker_evidence_attempts SET point_content_signature=repeat('d',64) WHERE sequence={last} AND point_content_signature='{point['signature']}'"
    with _cancelled_diagnostic_transaction(peer, False, change) as query:
        worker, held = peer["module"]["snapshot"](query, peer["pairs"], False)
        if fault == "v2-replay":
            assert worker != {} and held == {}
            with pytest.raises(ValueError, match="diagnostic receipt"):
                peer["module"]["compare"](job, peer["hub"][job], worker[job], query)
            return
        if fault == "multiple-stops":
            assert worker == {} and set(held) == {job}
            return
        if not held:
            with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs"):
                peer["module"]["compare"](job, peer["hub"][job], worker[job], query)
        else:
            assert worker == {} and set(held) == {job}


@pytest.mark.parametrize("fault", [
    "hub-source", "hub-member", "hub-body", "worker-link", "worker-staged", "worker-body",
    "worker-receipt-sequence",
])
def test_cancelled_v1_split_scope_requires_every_hub_and_worker_copy_member(cancelled_replay_contract, fault):
    peer = cancelled_replay_contract
    job = peer["data"]["job"]
    point = peer["data"]["points"][0]
    sequence = point["sequence"] + 1
    if fault == "hub-source":
        change = (f"DELETE FROM progressive_remote_report_sources WHERE sequence={sequence} "
                  f"AND point_content_signature='{point['signature']}'")
    elif fault == "hub-member":
        change = f"DELETE FROM progressive_report_archive_members WHERE sequence={sequence}"
    elif fault == "hub-body":
        change = (f"UPDATE progressive_remote_reports SET report=report||'{{\"changed\":true}}'::jsonb "
                  f"WHERE sequence={sequence}")
    elif fault == "worker-link":
        change = (f"DELETE FROM progressive_worker_evidence_attempts WHERE sequence={sequence} "
                  f"AND point_content_signature='{point['signature']}'")
    elif fault == "worker-staged":
        change = f"UPDATE progressive_worker_evidence_receipts SET content_signature=repeat('d',64) WHERE sequence={sequence}"
    elif fault == "worker-receipt-sequence":
        change = (f"UPDATE progressive_worker_hub_receipts SET sequence={sequence} "
                  f"WHERE point_content_signature='{point['signature']}'")
    else:
        change = (f"UPDATE progressive_worker_reports SET report=report||'{{\"changed\":true}}'::jsonb "
                  f"WHERE sequence={sequence}")

    if fault.startswith("hub-"):
        with _cancelled_diagnostic_transaction(peer, True, change) as hub_query:
            hub, hub_held = peer["module"]["snapshot"](hub_query, peer["pairs"], True)
            if hub_held:
                assert hub == {} and set(hub_held) == {job}
                return
            with _cancelled_diagnostic_transaction(peer, False) as worker_query:
                worker, worker_held = peer["module"]["snapshot"](worker_query, peer["pairs"], False)
                assert worker_held == {}
                with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs"):
                    peer["module"]["compare"](job, hub[job], worker[job], worker_query)
    else:
        with _cancelled_diagnostic_transaction(peer, False, change) as worker_query:
            worker, worker_held = peer["module"]["snapshot"](worker_query, peer["pairs"], False)
            if worker_held:
                assert worker == {} and set(worker_held) == {job}
                return
            with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs"):
                peer["module"]["compare"](job, peer["hub"][job], worker[job], worker_query)


@pytest.mark.parametrize("fault", ["mesh", "point"])
def test_cancelled_v1_repeated_archive_checks_each_original_member(cancelled_replay_contract, fault):
    peer, m = cancelled_replay_contract, cancelled_replay_contract["module"]
    data = _cancelled_diagnostic_node(m, {"op": "fixture", "solver": m["N"]["SOLVER"],
        "epoch": m["N"]["CURRENT"], "generation": m["GENERATION"],
        "firstSequence": 3, "repeatCount": 1, "repeatFault": fault, **_cancelled_producer_defaults()})
    result = _cancelled_diagnostic_cloud(m, data, data["diagnosticProofs"])
    assert result.get("error") and not result.get("diagnostics") and result["checked"] == 0


@pytest.mark.parametrize("compacted", [False, True], ids=["inline", "compacted"])
def test_cancelled_v1_disjoint_mixed_diagnostics_have_full_custody(cancelled_disjoint_contract, tmp_path, compacted):
    from types import SimpleNamespace

    peer = cancelled_disjoint_contract
    job = peer["data"]["job"]
    worker, points = _cancelled_pattern_points(peer, compacted)
    assert [p["diagnostic"]["version"] for p in sorted(peer["hub"][job][3], key=lambda p:p["seq"])] == [1, 1, 2, 2, 2, 2, 2, 2]
    assert all(p["attempt"] is None and p["diagnosticOnly"] is True for p in peer["hub"][job][3])
    assert all(p["metadataOnly"] is True and p["attempt"]["id"] for p in worker[3])
    assert len(peer["data"]["reports"]) == 8 and all(len(r["result"]["polars"][0]["attempts"]) == 1 for r in peer["data"]["reports"])
    state = _cancelled_native_workspace(tmp_path, SimpleNamespace(module=peer["module"], data=peer["data"], points=points, count=8))
    plan = peer["module"]["retire"](*state.args, False, None, preservation=state.preservation)
    assert peer["module"]["retire"](*state.args, True, plan["plan"], preservation=state.preservation) == plan
    peer["module"]["confirm_retirement"](tmp_path, job, plan)
    for hub, schema in zip((True, False), peer["schemas"]):
        assert peer["sql"](f"SELECT count(*) FROM {schema}.result_attempts") == ("0" if hub else "8")
        assert peer["sql"](f"SELECT count(*) FROM {schema}.progressive_remote_diagnostic_receipts") == ("8" if hub else "0")
        assert peer["sql"](f"SELECT count(*) FROM {schema}.progressive_report_archive_members") == "8"


@pytest.mark.parametrize("fault", ["hub-attempt", "hub-result", "hub-artifact", "hub-engine-artifact",
    "missing-receipt", "unsupported-version", "wrong-failure", "missing-source", "ambiguous-source",
    "missing-member", "unverified", "case-count"])
def test_cancelled_v1_disjoint_path_never_absorbs_hub_evidence_or_missing_proofs(cancelled_disjoint_contract, fault):
    peer = cancelled_disjoint_contract
    job, schema = peer["data"]["job"], peer["schemas"][1]
    if fault == "hub-attempt":
        change = f"INSERT INTO result_attempts SELECT * FROM {schema}.result_attempts WHERE aoa_deg=-2"
    elif fault == "hub-result":
        change = f"INSERT INTO results SELECT * FROM {schema}.results WHERE aoa_deg=-2"
    elif fault.startswith("hub-"):
        owner = f"'{job}',NULL" if fault == "hub-artifact" else f"NULL,'{job}'"
        change = f"""INSERT INTO solver_evidence_artifacts(airfoil_id,sim_job_id,engine_job_id,kind,storage_key,mime_type,sha256,byte_size)
            SELECT airfoil_id,{owner},'manifest','isolated-retained','application/json',repeat('a',64),1 FROM sim_jobs"""
    elif fault == "missing-receipt": change = "DELETE FROM progressive_remote_diagnostic_receipts WHERE sequence=1"
    elif fault == "unsupported-version": change = "UPDATE progressive_remote_diagnostic_receipts SET receipt=jsonb_set(receipt,'{version}','3') WHERE sequence=1"
    elif fault == "wrong-failure": change = "UPDATE progressive_remote_diagnostic_receipts SET receipt=jsonb_set(receipt,'{failureKind}','\"hard_solver\"') WHERE sequence=3"
    elif fault == "missing-source":
        change = """DO $$DECLARE fk record; BEGIN FOR fk IN SELECT conname FROM pg_constraint
          WHERE conrelid='progressive_remote_diagnostic_receipts'::regclass AND contype='f' LOOP
          EXECUTE format('ALTER TABLE progressive_remote_diagnostic_receipts DROP CONSTRAINT %I',fk.conname);
          END LOOP; END$$; DELETE FROM progressive_remote_report_sources WHERE sequence=1"""
    elif fault == "ambiguous-source":
        change = """DO $$DECLARE fk record; BEGIN FOR fk IN SELECT conname FROM pg_constraint
          WHERE conrelid='progressive_remote_diagnostic_receipts'::regclass AND contype='f' LOOP
          EXECUTE format('ALTER TABLE progressive_remote_diagnostic_receipts DROP CONSTRAINT %I',fk.conname);
          END LOOP; END$$; ALTER TABLE progressive_remote_report_sources DROP CONSTRAINT progressive_remote_report_sources_pkey;
          INSERT INTO progressive_remote_report_sources SELECT * FROM progressive_remote_report_sources WHERE sequence=1"""
    elif fault == "missing-member": change = "DELETE FROM progressive_report_archive_members WHERE sequence=1"
    elif fault == "unverified": change = "ALTER TABLE progressive_report_archive_bundles ALTER COLUMN verified_at DROP NOT NULL; UPDATE progressive_report_archive_bundles SET verified_at=NULL"
    else: change = "UPDATE sim_jobs SET completed_cases=7"
    ready, held = _cancelled_diagnostic_snapshot(peer, True, change)
    assert ready == {} and set(held) == {job}


@pytest.mark.parametrize("fault", ["coefficient", "payload", "case", "archive-member", "staged", "receipt", "foreign-point"])
@pytest.mark.parametrize("sequence", [1, 3], ids=["v1-material", "v2-infrastructure"])
def test_cancelled_v1_disjoint_both_versions_require_exact_worker_and_archive_proof(cancelled_disjoint_contract, fault, sequence):
    import copy

    peer = cancelled_disjoint_contract
    job = peer["data"]["job"]
    angle = sequence - 3
    changes = {"coefficient": f"UPDATE result_attempts SET cl=0 WHERE aoa_deg={angle}",
        "payload": f"UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{{error}}','\"changed original\"') WHERE aoa_deg={angle}",
        "case": f"UPDATE result_attempts SET engine_case_slug='other' WHERE aoa_deg={angle}",
        "archive-member": peer["compact"] + f";DELETE FROM progressive_report_archive_members WHERE sequence={sequence}",
        "staged": f"UPDATE progressive_worker_evidence_receipts SET content_signature=repeat('d',64) WHERE sequence={sequence}",
        "receipt": f"UPDATE progressive_worker_hub_receipts SET receipt=jsonb_set(receipt,'{{failureKind}}','\"hard_solver\"') WHERE sequence={sequence}"}
    if fault == "foreign-point":
        proofs = copy.deepcopy(peer["hub"][job][3])
        proofs.pop()
        cloud = _cancelled_diagnostic_cloud(peer["module"], peer["data"], proofs)
        assert cloud.get("error") and cloud["checked"] == 0 and not cloud.get("diagnostics")
        return
    with _cancelled_diagnostic_transaction(peer, False, changes[fault]) as query:
        worker, held = peer["module"]["snapshot"](query, peer["pairs"], False)
        if held:
            assert worker == {} and set(held) == {job}
        else:
            with pytest.raises(ValueError, match="diagnostic receipt|v1 diagnostic source or attempt differs"):
                peer["module"]["compare"](job, peer["hub"][job], worker[job], query)


@pytest.mark.parametrize("accounting", [False, True], ids=["legacy-no-accounting", "terminal-hub-accounting"])
@pytest.mark.parametrize("compacted", [False, True], ids=["inline-worker-report", "compacted-worker-report"])
def test_cancelled_v1_overlap_proves_real_reports_attempts_and_journal(cancelled_diagnostic_contract,
        cancelled_diagnostic_verified_hub, tmp_path, monkeypatch, accounting, compacted):
    import copy

    peer = cancelled_diagnostic_contract
    m, data = peer["module"], peer["data"]
    job = data["job"]
    accounting_rows = lambda schema: peer["sql"](f"""SELECT coalesce(jsonb_agg(to_jsonb(x)
      ORDER BY x.attempt_token,x.result_attempt_id),'[]'::jsonb) FROM {schema}.progressive_cfd_evidence x""")
    original_accounting = {schema: accounting_rows(schema) for schema in peer["schemas"]}
    hub, held = _cancelled_diagnostic_snapshot(peer, True, "" if accounting else "DELETE FROM progressive_cfd_evidence")
    assert held == {} and len(hub[job][3]) == 8
    assert len({p["seq"] for p in hub[job][3]}) == 7
    checked = cancelled_diagnostic_verified_hub[1]
    assert len(checked["verified"]) == len(checked["rejected"]) == 8
    for point in hub[job][3]:
        point["verified"] = checked["verified"][point["point"]]
    with _cancelled_diagnostic_transaction(peer, False, peer["compact"] if compacted else "") as query:
        worker, worker_held = m["snapshot"](query, peer["pairs"], False)
        assert worker_held == {} and len(worker[job][3]) == 8
        points = m["compare"](job, hub[job], worker[job], query)
        for section in ("reportBody", "attempt"):
            changed = copy.deepcopy(worker[job])
            if section == "reportBody":
                changed[3][0][section]["result"]["mesh_recovery_version"] = 2
            else:
                changed[3][0][section]["projection"]["evidencePayload"]["error"] = "different original"
            with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs"):
                m["compare"](job, hub[job], changed, query)
    root, sub = tmp_path / "jobs" / job, tmp_path / "submissions" / job
    _write_json(sub / ".submission-accepted.json", {"state": "accepted", "execution_id": job})
    _write(sub / ".submission.lock", b"")
    _write(root / ".execute.lock", b"")
    _write_json(root / "request.json", {"execution_id": job})
    _write_json(root / "status.json", {"job_id": job, "state": "failed", "active_pids": [], "completed_cases": 8})
    _write_json(root / "result.json", data["localResult"])
    assert m["scientific"](root, "failed", points) == set()
    preservation = _cancelled_delivered_preservation(m, job, data["localResult"], data["envelope"]["contentSignature"])
    args = (tmp_path, job, "failed", points, "a" * 64, set(), lambda: True)
    plan = m["retire"](*args, False, None, preservation=preservation)
    # Any unreported raw evidence or different local signed point still holds
    # the whole job; the v1 proof cannot broaden the filesystem remover.
    artifact = _write(root / "cases/condition/a0/evidence/engine_evidence.tar.zst", b"unpublished")
    _assert_workspace_preservation_hold(m, root,
        lambda: m['retire'](*args, True, plan['plan'], preservation=preservation),
        ['cases/condition/a0/evidence/engine_evidence.tar.zst'])
    assert artifact.is_file()
    shutil.rmtree(root / "cases")
    plan = m["retire"](*args, False, None, preservation=preservation)
    def interrupted(*_args):
        raise InterruptedError("after retained journal")
    with monkeypatch.context() as patch:
        patch.setitem(m["N"], "detach", interrupted)
        with pytest.raises(InterruptedError):
            m["retire"](*args, True, plan["plan"], preservation=preservation)
    assert (sub / m["JOURNAL"]).is_file() and root.is_dir()
    assert m["retire"](*args, True, plan["plan"], preservation=preservation) == plan
    assert not root.exists() and (sub / m["JOURNAL"]).is_file()
    assert m["retire"](*args, True, plan["plan"], preservation=preservation) == plan
    m["confirm_retirement"](tmp_path, job, plan)
    assert not (sub / m["JOURNAL"]).exists()
    for hub, schema in zip((True, False), peer["schemas"]):
        assert peer["sql"](f"SELECT count(*) FROM {schema}.result_attempts WHERE sim_job_id='{job}'") == "8"
        assert peer["sql"](f"SELECT count(*) FROM {schema}.progressive_remote_diagnostic_receipts WHERE sim_job_id='{job}'") == ("8" if hub else "0")
        assert peer["sql"](f"SELECT count(*) FROM {schema}.progressive_cfd_attempts WHERE sim_job_id='{job}'") == "8"
        assert accounting_rows(schema) == original_accounting[schema]
    assert peer["sql"](f"SELECT count(*) FROM {peer['schemas'][0]}.progressive_cfd_evidence") == "8"
    assert peer["sql"](f"SELECT count(*) FROM {peer['schemas'][1]}.progressive_cfd_evidence") == "0"


def test_cancelled_v1_cloud_wrapper_requires_original_generation_and_full_upload(cancelled_diagnostic_contract):
    peer = cancelled_diagnostic_contract
    m, data = peer["module"], peer["data"]
    hub, held = _cancelled_diagnostic_snapshot(peer, True)
    assert held == {}
    # Replace only the credentialled transport; the actual cloud wrapper,
    # full archive reader and diagnostic proof run unchanged.
    for mode in ("present", "missing", "generation", "truncated"):
        result = _cancelled_diagnostic_cloud(m, data, hub[data["job"]][3], mode)
        if mode == "present":
            assert not result.get("error"), result.get("error")
            assert result["checked"] == len(result["diagnostics"]) == 8
            assert result["bytes"] == 8 * data["archiveIdentity"]["storedByteSize"]
        else:
            assert result.get("error") and result["checked"] == result["bytes"] == 0
            assert not result.get("diagnostics")


@pytest.mark.parametrize("change,hub", [
    ("UPDATE result_attempts SET cl=0 WHERE aoa_deg=-2", True),
    ("UPDATE result_attempts SET evidence_archive_id=gen_random_uuid(),evidence_storage_event_id=gen_random_uuid(),evidence_payload=NULL WHERE aoa_deg=-2", True),
    ("UPDATE result_attempts SET sim_job_id=gen_random_uuid() WHERE aoa_deg=-2", True),
    ("UPDATE result_attempts SET airfoil_id=gen_random_uuid() WHERE aoa_deg=-2", True),
    ("UPDATE result_attempts SET aoa_deg=-1 WHERE aoa_deg=-2", True),
    ("UPDATE progressive_remote_diagnostic_receipts SET receipt=jsonb_set(receipt,'{version}','2') WHERE point_content_signature=(SELECT point_content_signature FROM progressive_remote_report_sources WHERE sequence=7 AND aoa_deg=5)", True),
    ("DELETE FROM progressive_report_archive_members WHERE sequence=1", True),
    ("DELETE FROM progressive_report_archive_members", True),
    ("DELETE FROM progressive_worker_evidence_attempts WHERE sequence=1", False),
    ("UPDATE progressive_worker_evidence_receipts SET content_signature=repeat('d',64) WHERE sequence=1", False),
    ("UPDATE progressive_cfd_evidence SET attempt_token=gen_random_uuid() "
     "WHERE result_attempt_id=(SELECT id FROM result_attempts WHERE aoa_deg=-2)", True),
    ("UPDATE progressive_cfd_attempts SET sim_job_id=gen_random_uuid()", True),
    ("UPDATE progressive_cfd_attempts SET sim_job_id=NULL", True),
    ("UPDATE progressive_cfd_attempts SET outcome='running'", True),
    ("UPDATE progressive_cfd_attempts SET outcome='complete'", True),
    ("UPDATE progressive_cfd_attempts SET outcome='expired'", True),
    ("UPDATE progressive_cfd_attempts SET outcome='cancelled'", True),
    ("UPDATE progressive_cfd_attempts SET finished_at=NULL WHERE token="
     "(SELECT attempt_token FROM progressive_cfd_evidence ORDER BY result_attempt_id LIMIT 1)", True),
    ("UPDATE progressive_cfd_attempts SET active_seconds=1", True),
    ("UPDATE progressive_cfd_evidence SET solver_active_seconds=1 "
     "WHERE result_attempt_id=(SELECT id FROM result_attempts WHERE aoa_deg=-2)", True),
    ("UPDATE progressive_cfd_evidence SET budget_guard_exhausted=true "
     "WHERE result_attempt_id=(SELECT id FROM result_attempts WHERE aoa_deg=-2)", True),
    ("ALTER TABLE progressive_cfd_evidence ALTER COLUMN budget_guard_exhausted DROP NOT NULL; "
     "UPDATE progressive_cfd_evidence SET budget_guard_exhausted=NULL", True),
    ("ALTER TABLE progressive_cfd_evidence DROP CONSTRAINT progressive_cfd_evidence_evidence_signature_check; "
     "UPDATE progressive_cfd_evidence SET evidence_signature=repeat('g',64)", True),
    ("ALTER TABLE progressive_cfd_evidence ALTER COLUMN evidence_signature DROP NOT NULL; "
     "UPDATE progressive_cfd_evidence SET evidence_signature=NULL", True),
    ("INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature,solver_active_seconds) "
     "SELECT token,(SELECT id FROM result_attempts ORDER BY id LIMIT 1),repeat('a',64),active_seconds "
     "FROM progressive_cfd_attempts ORDER BY token LIMIT 1", False),
])
def test_cancelled_v1_overlap_holds_missing_ambiguous_or_scientific_data(cancelled_diagnostic_contract, change, hub):
    peer = cancelled_diagnostic_contract
    ready, held = _cancelled_diagnostic_snapshot(peer, hub, change)
    assert ready == {} and set(held) == {peer["data"]["job"]}


@pytest.mark.parametrize("change", [
    "UPDATE progressive_worker_reports SET report=jsonb_set(report,'{status,state}','\"running\"') WHERE sequence=7",
    "UPDATE progressive_worker_reports SET report=report||'{\"unreported\":true}'::jsonb WHERE sequence=1",
    "UPDATE progressive_worker_reports SET archive_bundle_id=NULL WHERE sequence=1",
    "UPDATE progressive_worker_reports SET archived_at=NULL WHERE sequence=1",
    "UPDATE progressive_report_archive_bundles SET source_kind='remote'",
    "ALTER TABLE progressive_report_archive_bundles ALTER COLUMN verified_at DROP NOT NULL; "
      "UPDATE progressive_report_archive_bundles SET verified_at=NULL",
    "DELETE FROM progressive_report_archive_members WHERE sequence=1",
    "UPDATE progressive_report_archive_members SET member_kind='conflict' WHERE sequence=1",
    "UPDATE progressive_report_archive_members SET content_signature=repeat('d',64) WHERE sequence=1",
    "UPDATE progressive_report_archive_members SET sequence=99 WHERE sequence=1",
])
def test_cancelled_v1_compacted_worker_report_requires_exact_original_and_custody(
        cancelled_diagnostic_contract, cancelled_diagnostic_verified_hub, change):
    peer = cancelled_diagnostic_contract
    job = peer["data"]["job"]
    hub = cancelled_diagnostic_verified_hub[0]
    with _cancelled_diagnostic_transaction(peer, False, peer["compact"] + ";" + change) as query:
        worker, held = peer["module"]["snapshot"](query, peer["pairs"], False)
        assert held == {}  # Only the exact original/custody comparison may admit a compacted source.
        with pytest.raises(ValueError, match="v1 diagnostic source or attempt differs"):
            peer["module"]["compare"](job, hub[job], worker[job], query)


@pytest.fixture(scope="module", params=[
    (version, failure, count) for version, failure in
    [(1, "material_domain"), (2, "infrastructure"), (2, "hard_solver")] for count in (2, 3, 8)
], ids=lambda p: f"v{p[0]}-{p[1]}-{p[2]}-attempts")
def cancelled_native_contract(request):
    import runpy
    from types import SimpleNamespace
    from airfoilfoam.models import EngineRuntimeIdentity, PolarPoint

    version, failure, count = request.param
    module = runpy.run_path(str(Path(__file__).parents[1] / "scripts/deploy/retire-cancelled-delivered-hz.py"))
    # Use the actual producer's complete point fields, including explicit nulls.
    defaults = PolarPoint(aoa_deg=0, unsteady=False, fidelity="rans").model_dump(mode="json")
    source = {"op": "fixture", "solver": module["N"]["SOLVER"], "epoch": module["N"]["CURRENT"],
              "generation": module["GENERATION"], "version": version, "failureKind": failure,
              "count": count, "pointDefaults": defaults,
              "engineDefaults": EngineRuntimeIdentity.model_construct().model_dump(mode="json")}
    data = _cancelled_diagnostic_node(module, source)
    proofs = data["diagnosticProofs"]
    cloud = _cancelled_diagnostic_cloud(module, data, proofs)
    assert not cloud.get("error"), cloud.get("error")
    assert cloud["checked"] == count and cloud["bytes"] == count * data["archiveIdentity"]["storedByteSize"]
    assert set(cloud["diagnostics"]) == {p["point"] for p in proofs}
    points = {(p["sourceCase"], p["sourceAlpha"]): {**p, "verified": cloud["diagnostics"][p["point"]]} for p in proofs}
    return SimpleNamespace(module=module, data=data, points=points, count=count, source=source)


def _cancelled_native_workspace(tmp_path, contract):
    from types import SimpleNamespace
    from airfoilfoam.models import JobResult
    from airfoilfoam.storage import JobStore
    from airfoilfoam.execution_stop import record_execution_owner

    job = contract.data["job"]
    terminal_state = contract.data["localResult"]["state"]
    root, fence = tmp_path / "jobs" / job, tmp_path / "submissions" / job
    _write_json(fence / ".submission-accepted.json", {"state": "accepted", "execution_id": job})
    if terminal_state == "cancelled":
        _write_json(fence / ".submission-cancelled.json", {"state": "cancelled", "job_id": job})
    _write(fence / ".submission.lock", b"")
    _write(root / ".execute.lock", b"")
    _write_json(root / "request.json", {"execution_id": job})
    _write_json(root / "status.json", {"job_id": job, "state": terminal_state, "active_pids": [],
                                      "completed_cases": contract.count, "total_cases": contract.count})
    # Exercise genuine JobStore publication and continuation sidecar names,
    # without reading environment configuration or contacting any runtime.
    store = JobStore(SimpleNamespace(data_dir=tmp_path, job_dir=lambda name: tmp_path / "jobs" / name))
    record_execution_owner(store, job)
    store.write_result(JobResult.model_validate(contract.data["localResult"]))
    result = json.loads((root / "result.json").read_text())
    args = (tmp_path, job, terminal_state, contract.points, "b" * 64, set(), lambda: True)
    preservation = _cancelled_delivered_preservation(contract.module, job, result,
        contract.data['envelope']['contentSignature'], count=contract.count)
    return SimpleNamespace(root=root, fence=fence, result=result, args=args, preservation=preservation)


def test_cancelled_v1_v2_native_empty_useful_points_retains_all_signed_attempts(cancelled_native_contract, tmp_path):
    peer = cancelled_native_contract
    state = _cancelled_native_workspace(tmp_path, peer)
    polar = state.result["polars"][0]
    assert polar["points"] == [] and len(polar["attempts"]) == peer.count
    assert (state.root / ".publication.lock").read_bytes() == b""
    assert len(list((state.root / "continuation-metadata").glob("*.json"))) == 1
    assert peer.module["scientific"](state.root, "failed", peer.points) == set()
    with pytest.raises(ValueError, match="delivered terminal report preservation missing"):
        peer.module["retire"](*state.args, False, None)
    plan = peer.module["retire"](*state.args, False, None, preservation=state.preservation)
    assert peer.module["retire"](*state.args, True, plan["plan"], preservation=state.preservation) == plan
    assert not state.root.exists() and (state.fence / ".submission-accepted.json").is_file()
    peer.module["confirm_retirement"](tmp_path, peer.data["job"], plan)
    assert not (state.fence / peer.module["JOURNAL"]).exists()


@pytest.mark.parametrize("fault,reason", [
    ("omitted", "unreported angle"), ("duplicate", "additional scientific attempt"),
    ("ordinary-extra", "additional scientific attempt"), ("ordinary-proof", "additional point data"),
    ("partial-useful", "additional point data"), ("points-not-list", "additional point data"),
    ("unknown-field", "unknown diagnostic point fields"), ("changed-error", "diagnostic local result differs"),
    ("changed-method", "productive or media-bearing angle"), ("changed-physical", "diagnostic local result differs"),
    ("changed-engine", "diagnostic local result differs"), ("changed-mesh", "diagnostic local result differs"),
    ("coefficient", "scientific output"), ("strouhal", "scientific output"),
    ("history", "scientific output"), ("frames", "scientific output"), ("archive", "scientific output"),
    ("media", "productive or media-bearing angle"), ("missing-verified", "diagnostic local result differs"),
    ("unsupported-receipt", "unsupported diagnostic receipt"), ("duplicate-json", "duplicate scientific field"),
])
def test_cancelled_v1_v2_native_empty_useful_points_refuses_changed_or_unmatched_evidence(
        cancelled_native_contract, tmp_path, fault, reason):
    import copy

    peer = cancelled_native_contract
    state = _cancelled_native_workspace(tmp_path, peer)
    result, points = state.result, copy.deepcopy(peer.points)
    polar = result["polars"][0]
    attempt = polar["attempts"][0]
    key = (attempt["case_slug"], attempt["aoa_deg"])
    if fault == "omitted": polar["attempts"].pop()
    elif fault == "duplicate": polar["attempts"].append(copy.deepcopy(attempt))
    elif fault == "ordinary-extra": polar["attempts"].append({**attempt, "aoa_deg": 100, "cl": 0.1})
    elif fault == "ordinary-proof": points[key].pop("diagnostic")
    elif fault == "partial-useful": polar["points"] = [copy.deepcopy(attempt)]
    elif fault == "points-not-list": polar["points"] = None
    elif fault == "unknown-field": attempt["unknown_raw_data"] = None
    elif fault == "changed-error": attempt["error"] = "different original failure"
    elif fault == "changed-method": attempt["method_key"] = "another.solver"
    elif fault == "changed-physical": polar["reynolds"] += 1
    elif fault == "changed-engine": result["engine"]["build_id"] = "different-engine"
    elif fault == "changed-mesh": result["mesh_recovery_version"] += 1
    elif fault == "coefficient": attempt["cl"] = 0
    elif fault == "strouhal": attempt["strouhal"] = 0
    elif fault == "history": attempt["force_history"] = {"cl": [0.1]}
    elif fault == "frames": attempt["frame_track"] = {"missing": False}
    elif fault == "archive": attempt["evidence_artifacts"] = [{"kind": "engine_bundle"}]
    elif fault == "media": attempt["images"] = {"p": "unarchived.png"}
    elif fault == "missing-verified": points[key].pop("verified")
    elif fault == "unsupported-receipt": points[key]["diagnostic"]["version"] = 3
    _write_json(state.root / "result.json", result)
    if fault == "duplicate-json":
        text = (state.root / "result.json").read_text()
        (state.root / "result.json").write_text(text.replace('"points": []', '"points": [], "points": []', 1))
    args = (*state.args[:3], points, *state.args[4:])
    with pytest.raises(ValueError, match=reason):
        peer.module["retire"](*args, False, None, preservation=state.preservation)
    assert state.root.is_dir() and not (state.fence / peer.module["JOURNAL"]).exists()


@pytest.mark.parametrize("fault,reason", [
    ("false-count", "unsettled engine"), ("boolean-count", "unsettled engine"),
    ("unexpected-file", "unknown top-level source"), ("partial-publication", "unknown top-level source"),
    ("raw-file", "local archive"), ("publication-marker", "publication lock changed"),
])
def test_cancelled_v1_v2_native_producer_files_keep_independent_guards(cancelled_native_contract, tmp_path, fault, reason):
    peer = cancelled_native_contract
    state = _cancelled_native_workspace(tmp_path, peer)
    if fault in ("false-count", "boolean-count"):
        status = json.loads((state.root / "status.json").read_text())
        status["completed_cases"] = peer.count - 1 if fault == "false-count" else True
        _write_json(state.root / "status.json", status)
    elif fault == "unexpected-file": _write(state.root / "unreviewed.json", b"{}")
    elif fault == "partial-publication": _write(state.root / ".result.json.interrupted.tmp", b"{}")
    elif fault == "raw-file": _write(state.root / "cases/condition/a0/evidence/engine_evidence.tar.zst", b"retained raw")
    elif fault == "publication-marker": _write(state.root / ".publication.lock", b"not an empty lock")
    if fault == 'raw-file':
        _assert_workspace_preservation_hold(peer.module, state.root,
            lambda: peer.module['retire'](*state.args, False, None, preservation=state.preservation),
            ['cases/condition/a0/evidence/engine_evidence.tar.zst'])
    else:
        with pytest.raises(ValueError, match=reason):
            peer.module['retire'](*state.args, False, None, preservation=state.preservation)
    assert state.root.is_dir() and not (state.fence / peer.module["JOURNAL"]).exists()


def test_cancelled_v1_v2_native_refuses_sidecar_changes_after_preview(cancelled_native_contract, tmp_path):
    peer = cancelled_native_contract
    state = _cancelled_native_workspace(tmp_path, peer)
    plan = peer.module["retire"](*state.args, False, None, preservation=state.preservation)
    sidecar, = (state.root / "continuation-metadata").glob("*.json")
    sidecar.write_bytes(sidecar.read_bytes() + b"\n")
    with pytest.raises(ValueError, match="workspace changed since preview"):
        peer.module["retire"](*state.args, True, plan["plan"], preservation=state.preservation)
    assert sidecar.is_file() and state.root.is_dir()
    assert not (state.fence / peer.module["JOURNAL"]).exists()


_RETIREMENT_MODES = ("--include-aborted", "--historical-working-files", "--include-unstaged-diagnostics",
                     "--include-historical-aliases")


@pytest.mark.parametrize("flags", [
    flags
    for size in range(2, len(_RETIREMENT_MODES) + 3)
    for flags in combinations(("--discard", "--confirm-removed", *_RETIREMENT_MODES), size)
    if "--confirm-removed" in flags or sum(mode in flags for mode in _RETIREMENT_MODES) > 1
])
def test_cancelled_discard_cli_rejects_mixed_modes_before_input(flags):
    """The real operator rejects every ambiguous combination before any I/O."""
    import subprocess
    import sys

    script = Path(__file__).parents[1] / "scripts/deploy/retire-cancelled-delivered-hz.py"
    arguments = []
    for flag in flags:
        arguments.append(flag)
        if flag in ("--discard", "--confirm-removed"):
            arguments.append("a" * 64)
    # Invalid JSON also stops a regressed parser before operational access.
    result = subprocess.run([sys.executable, "-B", str(script), *arguments], input="not JSON",
                            capture_output=True, text=True, timeout=10)
    assert result.returncode == 2, result.stderr
    assert "not allowed with argument" in result.stderr or "cannot be combined" in result.stderr
    assert "Traceback" not in result.stderr and result.stdout == ""


@pytest.fixture
def cancelled_historical_job(tmp_path):
    """Real original bundles, HZ-only attempts and duplicate solver fields; no remote transport."""
    import gzip
    import runpy
    from airfoilfoam.evidence_store import create_tar_zst

    repo = Path(__file__).parents[1]
    h = runpy.run_path(str(repo / 'scripts/deploy/cancelled_historical_receipts.py'))
    n = runpy.run_path(str(repo / 'scripts/deploy/retire-cancelled-delivered-hz.py'))
    job = 'e07a1045-dfa6-4b93-b06a-67498a801328'
    assignment = 'b' * 64
    stop = dict(version=1, job_id=job, execution_stopped=True, producer_stopped=True,
                namespace_verified=True, remaining=[], error=None, fence='cancel_marker',
                observed_at='2026-12-18T00:00:00Z')
    terminal = dict(sequence=2, signature='e'*64, stop=stop)
    root = tmp_path / 'jobs' / job
    for name in ('.execute.lock', '.publication.lock'):
        _write(root / name, b'')
    _write_json(root / 'request.json', {'execution_id': job})
    _write_json(root / 'status.json', {'job_id': job, 'state': 'cancelled', 'active_pids': [], 'completed_cases': 2})
    signed, local, polars, working = [], [], [], []
    for index in (1, 2):
        case = root / 'cases' / f'c{index}'
        post = case / 'transient_a0'
        directory = f'cases/c{index}/a0/evidence'
        folder = root / directory
        members = {
            'openfoam/constant/polyMesh/faces': b'retained original mesh\n',
            'openfoam/postProcessing/forceCoeffs.dat': b'1 0.4 0.03 0\n',
            'openfoam/logs/transient_a0/log.pimpleFoam': b'retained measured solver history\n',
            'openfoam/logs/transient_a0/log.pimpleFoam.gz': gzip.compress(b'retained earlier solver history\n', mtime=0),
            'time_directories/1/U': b'first measured velocity ' + str(index).encode(),
            'time_directories/1/p': b'first measured pressure ' + str(index).encode(),
            'time_directories/2/U': b'last measured velocity ' + str(index).encode(),
            'time_directories/2/p': b'last measured pressure ' + str(index).encode(),
        }
        for name, body in members.items():
            _write(folder / name, body)
            if name.startswith('time_directories/'):
                working.append(_write(post / name.removeprefix('time_directories/'), body))
        _write(post / 'postProcessing/forceCoeffs.dat', members['openfoam/postProcessing/forceCoeffs.dat'])
        _write(post / 'log.pimpleFoam', members['openfoam/logs/transient_a0/log.pimpleFoam'])
        mf = _write_json(folder / 'evidence_manifest.json', {
            'casePath': str(case), 'postPath': str(post), 'aoaDeg': index,
            'methodKey': 'openfoam.urans', 'unsteady': True, 'bundleExcludes': ['frames'],
            'files': [{'path': name, 'byteSize': len(body), 'sha256': hashlib.sha256(body).hexdigest()}
                      for name, body in members.items()], 'media': {}})
        archive = folder / 'engine_evidence.tar.zst'
        record = create_tar_zst(folder, archive, level=10)
        hraw = dict(sim_job_id=job, sequence=index, point_content_signature=str(index)*64,
                    report_signature='c'*64, solver_id=n['N']['SOLVER'], source_instance_id='isolated-fixture',
                    promise_id=job, assignment_signature=assignment, stop_signature='d'*64,
                    stored_sha256=record.stored_sha256, stored_bytes=record.stored_size,
                    tar_sha256=record.tar_sha256, tar_bytes=record.tar_size,
                    manifest_sha256=hashlib.sha256(mf.read_bytes()).hexdigest(), manifest_bytes=mf.stat().st_size,
                    bundled_file_count=len(members), zstd_level=10, bucket='fixture',
                    object_key=f'solver-evidence/v1/sha256/{record.stored_sha256[:2]}/{record.stored_sha256}.tar.zst',
                    generation=str(2**64-index), crc32c='AAAAAA==', verified_at='2026-12-18T00:00:00Z')
        member_set = [(name, hashlib.sha256(body).hexdigest(), len(body)) for name, body in members.items()]
        member_set.append(('evidence_manifest.json', hraw['manifest_sha256'], hraw['manifest_bytes']))
        hraw['manifest_set_sha256'] = hashlib.sha256(''.join(f'{name}\0{sha}\0{size}\n' for name, sha, size in sorted(member_set)).encode()).hexdigest()
        artifacts = [dict(kind='manifest', path='a0/evidence/evidence_manifest.json', sha256=hraw['manifest_sha256'], byte_size=hraw['manifest_bytes'],
                          mime_type='application/json', metadata={'evidenceBase': 'a0/evidence'}),
                     dict(kind='engine_bundle', path='a0/evidence/engine_evidence.tar.zst', sha256=record.stored_sha256, byte_size=record.stored_size,
                          mime_type='application/zstd',
                          metadata=dict(uncompressedTarSha256=record.tar_sha256, uncompressedTarByteSize=record.tar_size,
                                        bundledFileCount=len(members), zstdLevel=10, evidenceBase='a0/evidence',
                                        archiveFormat='tar+zstd', compression='zstd', storageBackend='volume', localEvidenceDisposition='volume'))]
        artifacts += [dict(kind='force_coefficients' if 'forceCoeffs' in name else 'field_data', path='a0/evidence/' + name,
                           sha256=hashlib.sha256(body).hexdigest(), byte_size=len(body)) for name, body in members.items()]
        point = dict(case_slug=f'c{index}', aoa_deg=index, method_key='openfoam.urans', converged=False,
                     error='retained failed solve', evidence_artifacts=artifacts, force_history={'retained': [0.4, 0.03]})
        polar = dict(chord=1, speed=20, reynolds=1000000, mach=None)
        signed.append(dict(historicalRaw=hraw, case=f'c{index}', alpha=index, signedPoint=point, polar=polar,
                           stop=stop, terminal=terminal))
        local.append(dict(attempt=job[:-1]+str(index), result=None, case=f'c{index}', alpha=index, method='openfoam.urans',
                          point=hraw['point_content_signature'], seq=index, report=hraw['report_signature'], terminal=terminal,
                          artifacts=[dict(kind=a['kind'], storage_key=f'jobs/{job}/cases/c{index}/'+a['path'],
                                          sha256=a['sha256'], byte_size=a['byte_size'], mime_type=a.get('mime_type'), metadata=a.get('metadata')) for a in artifacts]))
        polars.append(dict(polar, points=[point], attempts=[point]))
    _write_json(root / 'result.json', dict(job_id=job, state='cancelled', polars=polars))
    _write(root / 'meshes/shared/constant/polyMesh/faces', b'retained shared mesh')
    hub = ['failed', 2, job, signed]
    worker = ['cancelled', 2, job, local]
    proofs = h['match'](job, assignment, hub, worker)
    dependencies = {name: hashlib.sha256((repo / 'src/airfoilfoam' / name).read_bytes()).hexdigest() for name in h['DEPENDENCIES']}
    locks = {name: [st.st_dev, st.st_ino] for name in ('.execute.lock', '.publication.lock') for st in [(root / name).stat()]}
    def invoke(expected=None):
        return h['native'](root, 'cancelled', proofs, 'f'*64, expected, dependencies, locks, lambda _: True)
    return dict(h=h, n=n, root=root, proofs=proofs, hub=hub, worker=worker, assignment=assignment,
                job=job, working=working, invoke=invoke, dependencies=dependencies, locks=locks)


def test_cancelled_historical_working_retirement_preserves_originals_and_recovers(cancelled_historical_job, monkeypatch):
    p = cancelled_historical_job
    root, h, working = p['root'], p['h'], set(p['working'])
    preserved = {path: path.read_bytes() for path in root.rglob('*') if path.is_file() and path not in working}
    plan = p['invoke']()
    assert plan['files'] == 8 and all(path.exists() for path in working)
    assert not (root / h['INTENT']).exists()
    unlink = Path.unlink
    unlinked = []
    def interrupt(path, *args, **kwargs):
        if path in working:
            if unlinked:
                raise InterruptedError('fixture interruption after first field')
            unlinked.append(path)
        return unlink(path, *args, **kwargs)
    with monkeypatch.context() as interrupted:
        interrupted.setattr(Path, 'unlink', interrupt)
        with pytest.raises(InterruptedError, match='first field'):
            p['invoke'](plan['plan'])
    assert (root / h['INTENT']).is_file() and len(unlinked) == 1
    assert p['invoke']() == plan
    assert p['invoke'](plan['plan']) == plan
    assert p['invoke'](plan['plan']) == plan
    assert all(not path.exists() for path in working)
    assert {path: path.read_bytes() for path in preserved} == preserved
    assert json.loads((root / h['DONE']).read_bytes()) == dict(plan, state='complete')


def _cancelled_historical_directory_fixture(p):
    """The real remaining-file shape: only archived raw bytes and metadata, no time-field copies."""
    import runpy
    root = p['root']
    for path in p['working']:
        path.unlink()
    _write(root / 'meshes/shared/constant/polyMesh/faces', b'retained original mesh\n')
    _write(root / 'cancelled', b'cancelled')
    result = json.loads((root / 'result.json').read_bytes())
    # These are transport stubs for already-verified Google report content, not
    # independent custody proof. The operator boundary separately requires the
    # actual immutable archived report members and fresh generation readbacks.
    for collection in (p['proofs'], p['hub'][3]):
        for item in collection:
            item.update(reportsGcsVerified=True,
                        resultHeader={k: v for k, v in result.items() if k != 'polars'},
                        polarHeader=dict(item['polar']))
    for polar in result['polars']:
        case = polar['points'][0]['case_slug']
        _write_json(root / 'continuation-metadata' / (hashlib.sha256(case.encode()).hexdigest() + '.json'),
                    dict(schema_version=1, job_id=p['job'], case_slug=case, requested_engine=None,
                         engine=None, polars=[polar]))
    sub = root.parent.parent / 'submissions' / p['job']
    _write(sub / '.submission.lock', b'')
    _write_json(sub / '.submission-accepted.json', dict(job_id=p['job'], state='accepted'))
    _write_json(sub / '.submission-cancelled.json', dict(job_id=p['job'], state='cancelled'))
    directory = runpy.run_path(str(Path(__file__).parents[1] / 'scripts/deploy/cancelled_historical_directory.py'),
                              init_globals={'H': p['h']})
    dependencies = dict(p['dependencies'])
    for name in directory['EXTRA_DEPENDENCIES']:
        dependencies[name] = hashlib.sha256((Path(__file__).parents[1] / 'src/airfoilfoam' / name).read_bytes()).hexdigest()
    return dict(p, d=directory, dependencies=dependencies, sub=sub, working=[])


@pytest.fixture
def cancelled_historical_directory_job(cancelled_historical_job):
    return _cancelled_historical_directory_fixture(cancelled_historical_job)


def _release_historical_directory(p, expected=None, guard=None):
    import time
    return p['d']['native'](p['root'], 'cancelled', p['proofs'], 'f'*64, expected, p['dependencies'],
                            guard=guard or (lambda _: True), guard_deadline=lambda:time.monotonic()+5)


@pytest.mark.parametrize('publication', [True, False])
def test_cancelled_historical_directory_releases_without_local_result_copies(cancelled_historical_directory_job, publication):
    p = cancelled_historical_directory_job
    assert p['invoke']()['files'] == 0
    if not publication:
        (p['root'] / '.publication.lock').unlink()
    before = _inventory_snapshot(p['root'].parent.parent)
    plan = _release_historical_directory(p)
    assert _inventory_snapshot(p['root'].parent.parent) == before
    assert plan['files'] > 0 and set(plan) == {'version', 'basis', 'job', 'authority', 'inventory',
                                               'files', 'allocatedBytes', 'workingFiles', 'plan'}
    tombstones = {path.name: path.read_bytes() for path in p['sub'].iterdir()}
    assert _release_historical_directory(p, plan['plan']) == plan
    assert not p['root'].exists()
    assert set(os.listdir(p['sub'])) == set(tombstones) | {p['d']['JOURNAL']}
    journal = (p['sub'] / p['d']['JOURNAL']).read_bytes()
    assert b'force_history' not in journal and b'polars' not in journal and b'signedPoint' not in journal
    assert {name: (p['sub'] / name).read_bytes() for name in tombstones} == tombstones
    assert _release_historical_directory(p, plan['plan']) == plan
    assert (p['sub'] / p['d']['JOURNAL']).is_file()
    p['d']['confirm_removal'](p['root'], plan)
    p['d']['confirm_removal'](p['root'], plan)
    assert set(os.listdir(p['sub'])) == set(tombstones)
    assert not list(p['root'].parent.parent.rglob('result.json'))
    assert not list(p['root'].parent.parent.rglob('continuation-metadata'))


def test_cancelled_historical_directory_holds_native_barriers_until_removal(cancelled_historical_directory_job):
    import subprocess
    import sys
    p = cancelled_historical_directory_job
    plan = _release_historical_directory(p)
    def guard(_):
        for path in (p['sub'] / '.submission.lock', p['root'] / '.execute.lock', p['root'] / '.publication.lock'):
            process = subprocess.run([sys.executable, '-c',
                'import fcntl,sys; f=open(sys.argv[1]); fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)', str(path)],
                capture_output=True, timeout=5)
            assert process.returncode != 0, path.name + ' was not owned by the unlink process'
        return True
    assert _release_historical_directory(p, plan['plan'], guard) == plan
    assert not p['root'].exists()


@pytest.mark.parametrize(('fault', 'reason', 'reads'), [
    ('terminal-inline', 'terminal history is not durably archived in Google', []),
    ('attempt-inline', 'attempt history is not durably archived in Google', ['terminal']),
    ('terminal-readback', 'terminal Google readback failed', ['terminal']),
    ('attempt-readback', 'attempt Google readback failed', ['terminal', 'attempt']),
    ('verified', 'raw archive read reached', ['terminal', 'attempt']),
    ('working-inline', 'raw archive read reached', []),
    ('working-archived', 'raw archive read reached', ['terminal', 'attempt']),
    ('equal-terminal', 'raw archive read reached', ['terminal']),
    ('equal-terminal-signature', 'attempt report owner or bytes changed', ['terminal']),
    ('equal-terminal-point', 'attempt report point changed', ['terminal']),
    ('attempt-bytes', 'attempt report owner or bytes changed', ['terminal']),
    ('attempt-result', 'attempt report owner or bytes changed', ['terminal']),
    ('attempt-point', 'attempt report point changed', ['terminal']),
    ('source-signature', 'attempt report point changed', ['terminal']),
    ('source-point', 'attempt report point changed', ['terminal']),
    ('source-polar', 'attempt report point changed', ['terminal']),
    ('missing-point', 'reported point is not unique', ['terminal']),
    ('competing-point', 'reported point is not unique', ['terminal']),
    ('attempt-resolve', 'attempt report restore failed', ['terminal']),
    ('terminal-bytes', 'terminal report bytes changed', []),
    ('terminal-count', 'terminal report bytes changed', []),
] + [
    (role + '-row-' + field, role + ' report owner changed', [] if role == 'terminal' else ['terminal'])
    for role in ('terminal', 'attempt') for field in ('missing', 'job', 'sequence', 'signature')
] + [
    (role + '-owner-' + field,
     'terminal report owner changed' if role == 'terminal' else 'attempt report owner or bytes changed',
     [] if role == 'terminal' else ['terminal'])
    for role in ('terminal', 'attempt')
    for field in ('executionId', 'solverId', 'promiseId', 'assignmentSignature', 'sequence')
] + [
    (role + '-member-' + field, role + ' archived report member changed', [] if role == 'terminal' else ['terminal'])
    for role in ('terminal', 'attempt')
    for field in ('sourceKind', 'memberKind', 'executionId', 'sequence', 'signature')
])
def test_cancelled_historical_google_report_gate(cancelled_historical_job, fault, reason, reads):
    """Exercise the actual hub custody script with offline transport stubs.

    Only exact restored originals enter the WeakMap. Both validation and
    preparation return unpinned clones, as the real database helpers do.
    This covers report admission before raw archive download; native archive
    verification and the held worker commit are exercised in the journey below.
    No credentials, real Google client, or production endpoint is used.
    """
    import subprocess
    p = cancelled_historical_job
    entry = p['hub'][3][0]
    payload = dict(groups={p['job']: p['hub']}, requireGcsReports=not fault.startswith('working-'))
    result = json.loads((p['root'] / 'result.json').read_bytes())
    setup = f"""
import {{createHash}} from 'node:crypto';
const payload={json.dumps(payload)}, fault={json.dumps(fault)}, savedResult={json.dumps(result)};
const entry=Object.values(payload.groups)[0][3][0], h=entry.historicalRaw, reads=[], restored=[];
const job=Object.keys(payload.groups)[0];
const process={{env:{{AIRFOILFOAM_EVIDENCE_BUCKET:'fixture',AIRFOILFOAM_DEPLOYMENT_ROLE:'hub'}}}};
const readFileSync=()=>JSON.stringify(payload);
const analysisContentHash=value=>createHash('sha256').update(JSON.stringify(value,(_key,v)=>
 v && typeof v==='object' && !Array.isArray(v)
 ? Object.fromEntries(Object.keys(v).sort().map(key=>[key,v[key]])) : v)).digest('hex');
const resolveProgressiveReportedPoint=(result,selector)=>{{
 const candidates=new Map();
 for(const polar of result.polars) for(const point of [...polar.points,...(polar.attempts??[])]) {{
  if(polar.speed!==selector.speed || polar.chord!==selector.chord || point.aoa_deg!==selector.alpha ||
   (point.case_slug??null)!==selector.caseSlug) continue;
  const contentSignature=analysisContentHash({{kind:'progressive-reported-point-v1',executionId:result.job_id,
   chord:polar.chord,speed:polar.speed,reynolds:polar.reynolds,mach:polar.mach??null,point}});
  candidates.set(contentSignature,{{point,polar,contentSignature}});
 }}
 if(candidates.size!==1)throw Error('reported point is not unique');
 return [...candidates.values()][0];
}};
const owner={{executionId:job,solverId:h.solver_id,promiseId:h.promise_id,assignmentSignature:h.assignment_signature}};
const terminalReport={{...owner,sequence:entry.terminal.sequence,status:{{completed_cases:2}},
 stopProof:entry.stop,result:structuredClone(savedResult)}};
const attemptReport={{...owner,sequence:h.sequence,status:{{completed_cases:1}},
 stopProof:entry.stop,result:structuredClone(savedResult)}};
const equalTerminal=fault.startsWith('equal-terminal');
if(equalTerminal) h.sequence=terminalReport.sequence;
const requiredReport=equalTerminal?terminalReport:attemptReport;
const selector={{alpha:entry.alpha,caseSlug:entry.case,speed:entry.polar.speed,chord:entry.polar.chord}};
const preparedPoint=structuredClone(resolveProgressiveReportedPoint(requiredReport.result,selector));
const preparedReport=structuredClone(requiredReport);
h.stop_signature=analysisContentHash(entry.stop);
h.point_content_signature=preparedPoint.contentSignature;
entry.terminal.signature=analysisContentHash(terminalReport);
h.report_signature=analysisContentHash(requiredReport);
const row=(report,signature)=>({{sim_job_id:job,sequence:String(report.sequence),content_signature:signature,
 report:{{archivedReport:true,...owner,sequence:report.sequence}}}});
const terminalRow=row(terminalReport,entry.terminal.signature), attemptRow=row(attemptReport,h.report_signature);
const archivedMembers=new WeakMap();
for(const [role,report,stored] of [['terminal',terminalReport,terminalRow],['attempt',attemptReport,attemptRow]]) {{
 if(fault===role+'-inline' || fault==='working-inline')continue;
 const identity={{role,sourceKind:'remote',memberKind:'report',executionId:job,
  sequence:report.sequence,signature:stored.content_signature}};
 for(const key of ['sourceKind','memberKind','executionId','sequence','signature'])
  if(fault===role+'-member-'+key)identity[key]=key==='sequence'?999:'foreign';
 archivedMembers.set(report,{{identity}});
}}
for(const [role,report,stored] of [['terminal',terminalReport,terminalRow],['attempt',attemptReport,attemptRow]]) {{
 for(const key of ['executionId','solverId','promiseId','assignmentSignature','sequence'])
  if(fault===role+'-owner-'+key)report[key]=key==='sequence'?999:'foreign';
 if(fault===role+'-row-job')stored.sim_job_id='foreign';
 if(fault===role+'-row-sequence')stored.sequence='999';
 if(fault===role+'-row-signature')stored.content_signature='foreign';
 if(fault===role+'-bytes')report.result.state='different';
}}
if(fault==='terminal-count')terminalReport.status.completed_cases=999;
if(fault==='attempt-result')attemptReport.result=null;
if(fault==='equal-terminal-signature')h.report_signature='f'.repeat(64);
if(fault==='equal-terminal-point')h.point_content_signature='f'.repeat(64);
if(fault==='source-signature')preparedPoint.contentSignature='f'.repeat(64);
if(fault==='source-point')preparedPoint.point.force_history={{retained:[999]}};
if(fault==='source-polar')preparedPoint.polar.reynolds=999;
if(['attempt-point','missing-point','competing-point'].includes(fault)) {{
 const polar=attemptReport.result.polars[0];
 if(fault==='attempt-point') {{
  for(const point of [...polar.points,...polar.attempts])point.force_history={{retained:[999]}};
 }}
 if(fault==='missing-point') {{polar.points=[];polar.attempts=[];}}
 if(fault==='competing-point')polar.attempts.push({{...structuredClone(polar.points[0]),error:'competing attempt'}});
 h.report_signature=attemptRow.content_signature=analysisContentHash(attemptReport);
 archivedMembers.get(attemptReport).identity.signature=h.report_signature;
}}
const querySql=(parts,...params)=>({{text:parts.join('?'),params}}), installApiReportArchiveReader=async()=>{{}};
const db={{execute:async query=>{{
 const role=query.text.includes('ORDER BY sequence DESC LIMIT 1')?'terminal':'attempt';
 if(query.params[0]!==job || (role==='attempt' && (query.params.length!==2 || query.params[1]!==h.sequence)))
  throw Error('query did not select the exact report');
 return fault===role+'-row-missing'?[]:[role==='terminal'?terminalRow:attemptRow];
}}}};
const createClient=()=>({{db,sql:{{end:async()=>{{}}}}}});
const validateProgressiveRemoteReport=report=>({{report:structuredClone(report),contentSignature:analysisContentHash(report)}});
const prepareProgressiveRemoteEvidence=async()=>{{
 const report=structuredClone(preparedReport);
 if(archivedMembers.has(report) || archivedMembers.has(validateProgressiveRemoteReport(terminalReport).report))
  throw Error('validated clone unexpectedly has an archive pin');
 return {{envelope:{{...owner,contentSignature:h.assignment_signature,
  request:{{speeds:[selector.speed],chord_lengths:[selector.chord]}}}},report,...structuredClone(preparedPoint)}};
}};
const resolveStoredProgressiveReport=async(connection,kind,stored,executionId)=>{{
 if(connection!==db || kind!=='remote' || executionId!==job)throw Error('report resolver owner changed');
 const role=stored===terminalRow?'terminal':stored===attemptRow?'attempt':null;
 if(!role)throw Error('report resolver did not receive the stored row');
 restored.push(role);
 if(fault===role+'-resolve')throw Error(role+' report restore failed');
 return role==='terminal'?terminalReport:attemptReport;
}};
const validateProgressiveExecutionStopProof=()=>{{}};
const verifiedProgressiveReportMember=report=>archivedMembers.get(report);
const verifyRetainedReportGeneration=async identity=>{{
 reads.push(identity.role);
 if(fault===identity.role+'-readback')throw Error(identity.role+' Google readback failed');
}};
const brokerArchiveStorage=()=>({{bucket:()=>({{file:()=>({{}})}})}});
const pinExactGcsGeneration=()=>{{throw Error('raw archive read reached')}};
const stageBrokerArchive=()=>{{throw Error('unexpected archive staging')}};
"""
    source = '\n'.join(line for line in p['h']['AUTHORITY'].splitlines() if not line.startswith('import '))
    script = setup + '\nasync function verify(){\n' + source + '\n}\n' + """
try {await verify();throw Error('unexpected success');}
catch(error) {console.log(JSON.stringify({error:error.message,reads,restored}));}
"""
    checked = subprocess.run(['node', '--input-type=module', '-e', script],
                             capture_output=True, text=True, timeout=15, check=True)
    actual = json.loads(checked.stdout)
    assert actual['error'] == reason, actual
    assert actual['reads'] == reads, actual
    if fault in ('verified', 'working-inline', 'working-archived'):
        assert actual['restored'] == ['terminal', 'attempt'], actual
    if fault.startswith('equal-terminal'):
        assert actual['restored'] == ['terminal'], actual


@pytest.mark.parametrize('fault', ['rank', 'unknown', 'missing-archive', 'corrupt-archive', 'hardlink',
                                 'symlink', 'metadata', 'missing-execution', 'uncovered-history',
                                 'unarchived-report', 'result-extra', 'polar-extra', 'result-force-history',
                                 'sidecar-extra', 'legacy-retained-copy'])
def test_cancelled_historical_directory_refuses_every_unproved_source(cancelled_historical_directory_job, fault):
    p = cancelled_historical_directory_job
    root = p['root']
    if fault == 'rank':
        _write(root / 'cases/c1/transient_a0/processor7/3/U', b'unarchived rank seven')
    elif fault == 'unknown':
        _write(root / 'operator-notes.txt', b'valuable unregistered data')
    elif fault == 'missing-archive':
        (root / p['proofs'][-1]['directory'] / 'engine_evidence.tar.zst').unlink()
    elif fault == 'corrupt-archive':
        path = root / p['proofs'][-1]['directory'] / 'engine_evidence.tar.zst'
        raw = path.read_bytes(); path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
    elif fault == 'hardlink':
        os.link(root / 'cases/c1/a0/evidence/time_directories/2/U', root.parent / 'dependent')
    elif fault == 'symlink':
        (root / 'cases/c1/transient_a0/linked').symlink_to(root.parent)
    elif fault == 'metadata':
        path = next((root / 'continuation-metadata').iterdir())
        data = json.loads(path.read_bytes()); data['polars'][0]['attempts'][0]['force_history'] = {'lost': True}
        _write_json(path, data)
    elif fault == 'missing-execution':
        (root / '.execute.lock').unlink()
    elif fault == 'unarchived-report':
        p['proofs'][0].pop('reportsGcsVerified')
    elif fault in ('result-extra', 'polar-extra', 'result-force-history'):
        data = json.loads((root / 'result.json').read_bytes())
        target = {'result-extra': data, 'polar-extra': data['polars'][0],
                  'result-force-history': data['polars'][0]['attempts'][0]}[fault]
        target['force_history'] = {'irreplaceable': [7, 8, 9]}
        _write_json(root / 'result.json', data)
    elif fault == 'sidecar-extra':
        path = next((root / 'continuation-metadata').iterdir())
        data = json.loads(path.read_bytes()); data['extra_history'] = [7, 8, 9]
        _write_json(path, data)
    elif fault == 'legacy-retained-copy':
        _write(p['sub'] / 'retained-cancelled-historical-directory-v1/result.json', b'old retained history')
    else:
        _write(root / 'cases/c1/transient_a0/processor0/log.pimpleFoam', b'additional force history')
    before = {path: path.read_bytes() for path in root.rglob('*') if path.is_file()}
    with pytest.raises((ValueError, JobRetentionRefused, FileNotFoundError)):
        _release_historical_directory(p)
    assert root.is_dir()
    assert not (p['sub'] / p['d']['JOURNAL']).exists()
    assert {path: path.read_bytes() for path in before} == before


@pytest.mark.parametrize('fault', ['added-file', 'replaced-file', 'lost-fence', 'expired', 'denied'])
def test_cancelled_historical_directory_rechecks_until_removal(cancelled_historical_directory_job, monkeypatch, fault):
    import time
    p = cancelled_historical_directory_job
    plan = _release_historical_directory(p)
    def guard(_):
        if fault == 'added-file':
            _write(p['root'] / 'cases/c2/transient_a0/processor9/4/U', b'late field')
        elif fault == 'replaced-file':
            path = p['root'] / 'cases/c2/a0/evidence/time_directories/2/p'
            path.unlink(); path.write_bytes(b'changed original')
        elif fault == 'lost-fence':
            _write_json(p['sub'] / '.submission-cancelled.json', dict(job_id=p['job'], state='accepted'))
        elif fault == 'expired':
            monkeypatch.setitem(p['d']['native'].__globals__, 'time', type('Clock', (), {'monotonic': staticmethod(lambda:time.monotonic()+6)}))
        return fault != 'denied'
    with pytest.raises((ValueError, JobRetentionRefused)):
        _release_historical_directory(p, plan['plan'], guard)
    assert p['root'].is_dir()
    assert (p['sub'] / p['d']['JOURNAL']).is_file()


def test_cancelled_historical_directory_recovers_created_publication_before_unlink(cancelled_historical_directory_job, monkeypatch):
    p = cancelled_historical_directory_job
    (p['root'] / '.publication.lock').unlink()
    plan = _release_historical_directory(p)
    unlink = Path.unlink
    def interrupt(path, *args, **kwargs):
        if path.is_relative_to(p['root']):
            raise InterruptedError('before first unlink')
        return unlink(path, *args, **kwargs)
    with monkeypatch.context() as interrupted:
        interrupted.setattr(Path, 'unlink', interrupt)
        with pytest.raises(InterruptedError, match='before first unlink'):
            _release_historical_directory(p, plan['plan'])
    assert p['root'].is_dir() and (p['root'] / '.publication.lock').stat().st_size == 0
    assert _release_historical_directory(p) == plan
    assert _release_historical_directory(p, plan['plan']) == plan
    assert not p['root'].exists()


def test_cancelled_historical_directory_retries_interruption_before_journal(cancelled_historical_directory_job, monkeypatch):
    from airfoilfoam import worker_retirement
    p = cancelled_historical_directory_job
    (p['root'] / '.publication.lock').unlink()
    plan = _release_historical_directory(p)
    def interrupt(*_):
        raise InterruptedError('before journal publication')
    with monkeypatch.context() as interrupted:
        interrupted.setattr(worker_retirement, '_publish_journal', interrupt)
        with pytest.raises(InterruptedError, match='journal publication'):
            _release_historical_directory(p, plan['plan'])
    assert not (p['sub'] / p['d']['JOURNAL']).exists()
    assert _release_historical_directory(p) == plan
    assert _release_historical_directory(p, plan['plan']) == plan


@pytest.mark.parametrize('unknown', [False, True])
def test_cancelled_historical_directory_recovers_only_sealed_survivors(cancelled_historical_directory_job, monkeypatch, unknown):
    p = cancelled_historical_directory_job
    plan = _release_historical_directory(p)
    unlink = Path.unlink
    calls = []
    def interrupt(path, *args, **kwargs):
        if path.is_relative_to(p['root']):
            if calls:
                raise InterruptedError('after first sealed unlink')
            calls.append(path)
        return unlink(path, *args, **kwargs)
    with monkeypatch.context() as interrupted:
        interrupted.setattr(Path, 'unlink', interrupt)
        with pytest.raises(InterruptedError, match='first sealed unlink'):
            _release_historical_directory(p, plan['plan'])
    assert p['root'].is_dir()
    assert set(os.listdir(p['sub'])) == {'.submission.lock', '.submission-accepted.json',
                                        '.submission-cancelled.json', p['d']['JOURNAL']}
    if unknown:
        extra = _write(p['root'] / 'unexpected', b'retain on doubt')
        with pytest.raises(ValueError, match='unverified entry during removal'):
            _release_historical_directory(p, plan['plan'])
        assert extra.read_bytes() == b'retain on doubt'
    else:
        assert _release_historical_directory(p, plan['plan']) == plan
        assert not p['root'].exists()


@pytest.mark.parametrize('boundary', ['.publication.lock', '.execute.lock', 'root'])
def test_cancelled_historical_directory_retries_final_empty_lock_removal(cancelled_historical_directory_job, monkeypatch, boundary):
    p = cancelled_historical_directory_job
    plan = _release_historical_directory(p)
    unlink, rmdir = Path.unlink, Path.rmdir
    def interrupt_unlink(path, *args, **kwargs):
        value = unlink(path, *args, **kwargs)
        if path == p['root'] / boundary:
            raise InterruptedError('after final lock unlink')
        return value
    def interrupt_rmdir(path, *args, **kwargs):
        if path == p['root'] and boundary == 'root':
            raise InterruptedError('before final root removal')
        return rmdir(path, *args, **kwargs)
    with monkeypatch.context() as interrupted:
        interrupted.setattr(Path, 'unlink', interrupt_unlink)
        interrupted.setattr(Path, 'rmdir', interrupt_rmdir)
        with pytest.raises(InterruptedError, match='final'):
            _release_historical_directory(p, plan['plan'])
    assert p['root'].is_dir() and set(os.listdir(p['root'])) <= {'.execute.lock', '.publication.lock'}
    before = _inventory_snapshot(p['root'].parent.parent)
    assert _release_historical_directory(p) == plan
    assert _inventory_snapshot(p['root'].parent.parent) == before
    assert _release_historical_directory(p, plan['plan']) == plan
    assert not p['root'].exists()


@pytest.mark.parametrize('fault', ['corrupt-later-archive', 'missing-archive', 'extra-archive',
    'extra-archive-alias', 'extra-archive-zip', 'unregistered-evidence',
    'unlisted-raw', 'changed-raw', 'changed-field', 'shared-field', 'media', 'different-report', 'missing-attempt',
    'member-set', 'source-version', 'lock', 'live-engine'])
def test_cancelled_historical_refuses_whole_job_before_unlink(cancelled_historical_job, fault):
    from airfoilfoam.evidence_store import EvidenceStoreError
    p = cancelled_historical_job
    root, proofs = p['root'], p['proofs']
    plan = p['invoke']()
    later = root / proofs[-1]['directory']
    if fault == 'corrupt-later-archive':
        (later / 'engine_evidence.tar.zst').write_bytes(b'corrupt terminal packaging')
    elif fault == 'missing-archive':
        (later / 'engine_evidence.tar.zst').unlink()
    elif fault.startswith('extra-archive'):
        suffix = {'extra-archive': '.tar.zst', 'extra-archive-alias': '.TGZ', 'extra-archive-zip': '.zip'}[fault]
        _write(root / ('cases/c2/unregistered' + suffix), b'unregistered')
    elif fault == 'unregistered-evidence':
        _write_json(root / 'cases/c2/a1/evidence/evidence_manifest.json', {'files': []})
    elif fault == 'unlisted-raw':
        _write(later / 'openfoam/unknown', b'unregistered scientific data')
    elif fault == 'changed-raw':
        (later / 'time_directories/1/U').write_bytes(b'changed original')
    elif fault == 'changed-field':
        p['working'][-1].write_bytes(b'changed working field')
    elif fault == 'shared-field':
        (root.parent / 'shared').hardlink_to(p['working'][-1])
    elif fault == 'media':
        _write(root / 'cases/c2/a0/images/pressure.png', b'real separate media fixture')
    elif fault == 'different-report':
        proofs[-1]['signedPoint'] = dict(proofs[-1]['signedPoint'], error='different signed point')
    elif fault == 'missing-attempt':
        proofs.pop()
    elif fault == 'member-set':
        proofs[-1]['historicalRaw']['manifest_set_sha256'] = '0'*64
    elif fault == 'source-version':
        p['dependencies']['evidence_store.py'] = '0'*64
    elif fault == 'lock':
        p['locks']['.execute.lock'] = [0, 0]
    elif fault == 'live-engine':
        _write_json(root / 'status.json', dict(job_id=p['job'], state='cancelled', active_pids=[12345], completed_cases=2))
    before = {path: path.read_bytes() for path in p['working']}
    with pytest.raises((ValueError, KeyError, OSError, JobRetentionRefused, EvidenceStoreError)) as refused:
        p['invoke'](plan['plan'])
    assert 'preview changed' not in str(refused.value)
    assert {path: path.read_bytes() for path in before} == before
    assert not (root / p['h']['INTENT']).exists() and not (root / p['h']['DONE']).exists()


@pytest.mark.parametrize('fault', ['sequence', 'assignment', 'manifest', 'archive', 'metadata', 'unknown-attempt',
    'terminal-signature', 'terminal-sequence', 'terminal-stop'])
def test_cancelled_historical_matches_hz_only_attempts_without_inventing_hub_results(cancelled_historical_job, fault):
    import copy
    p = cancelled_historical_job
    worker, hub = copy.deepcopy(p['worker']), copy.deepcopy(p['hub'])
    if fault == 'sequence':
        worker[3][-1]['seq'] += 1
    elif fault == 'assignment':
        hub[3][-1]['historicalRaw']['assignment_signature'] = '0'*64
    elif fault == 'manifest':
        worker[3][-1]['artifacts'][0]['sha256'] = '0'*64
    elif fault == 'archive':
        worker[3][-1]['artifacts'][1]['storage_key'] += '.other'
    elif fault == 'metadata':
        worker[3][-1]['artifacts'][1]['metadata']['uncompressedTarSha256'] = '0'*64
    elif fault == 'terminal-signature':
        worker[3][-1]['terminal']['signature'] = '0'*64
    elif fault == 'terminal-sequence':
        worker[3][-1]['terminal']['sequence'] += 1
    elif fault == 'terminal-stop':
        worker[3][-1]['terminal']['stop']['producer_stopped'] = False
    else:
        worker[3][-1]['point'] = '0'*64
    with pytest.raises(ValueError):
        p['h']['match'](p['job'], p['assignment'], hub, worker)
    assert all('resultId' not in proof for proof in p['proofs'])
    assert all(path.is_file() for path in p['working'])



def test_cancelled_historical_preserves_first_stop_when_terminal_observation_repeats(cancelled_historical_job):
    import copy
    p = cancelled_historical_job
    hub = copy.deepcopy(p['hub'])
    for entry in hub[3]:
        entry['stop'] = dict(entry['stop'], observed_at='2026-12-17T23:59:00Z')
        entry['historicalRaw']['stop_signature'] = p['h']['digest'](entry['stop'])
    proofs = p['h']['match'](p['job'], p['assignment'], hub, p['worker'])
    assert len(proofs) == 2
    assert all(proof['historicalRaw']['stop_signature'] != 'd'*64 for proof in proofs)
    assert all(path.exists() for path in p['working'])


def test_cancelled_historical_requires_fresh_registered_guard(cancelled_historical_job):
    p = cancelled_historical_job
    plan = p['invoke']()
    before = {path: path.read_bytes() for path in p['working']}
    with pytest.raises(ValueError, match='registered authority'):
        p['h']['native'](p['root'], 'cancelled', p['proofs'], 'f'*64, plan['plan'], p['dependencies'], p['locks'], lambda _: False)
    assert {path: path.read_bytes() for path in before} == before
    assert not (p['root'] / p['h']['INTENT']).exists()


@pytest.mark.parametrize('hub,status,engine', [
    (True, 'cancelled', 'cancelled'), (True, 'cancelled', 'failed'),
    (False, 'cancelled', 'cancelled'), (False, 'cancelled', 'failed'),
])
def test_cancelled_historical_ownership_guards_against_governed_schema(
    obsolete_attempt_database, cancelled_historical_job, hub, status, engine,
):
    p = cancelled_historical_job
    h, n, job, assignment = p['h'], p['n'], p['job'], p['assignment']
    pairs = [[job, assignment]]
    # Execute the production queries against PostgreSQL's migrated column
    # types. Temporary relations separate the two instances and let each
    # contradictory custody state be tested without disabling real triggers
    # or changing existing immutable evidence.
    tables = h['relations'](hub)
    setup = 'BEGIN;\n' + '\n'.join(f'CREATE TEMP TABLE {table} AS SELECT * FROM public.{table} WHERE false;'
                                    for table in tables)
    # Compile both read boundaries against the real public schema first.
    for query in (h['owner_sql'](n, pairs, hub), h['rows_sql'](n, pairs, hub)):
        assert obsolete_attempt_database('BEGIN;\n' + query + ';\nROLLBACK;') == ''
    scope = dict(executionId=job, epochId=n['N']['CURRENT'], generationId=n['GENERATION'])
    payload = json.dumps(dict(remoteSolver=True, upstreamBaseUrl='https://hub.invalid', syncPromiseId=job,
                              remoteProgressiveExecution=dict(contentSignature=assignment, scope=scope)))
    setup += f""";
      INSERT INTO sim_jobs(id,engine_job_id,status,engine_state,completed_cases,campaign_id,
        request_payload,"finishedAt","ingestedAt") VALUES
        ('{job}','{job}','{status}','{engine}',2,'{n['N']['CAMPAIGN']}','{payload}',now(),{'NULL' if hub else 'now()'});
      INSERT INTO sync_sweep_promises(id,registered_solver_id,status,source_base_url)
        VALUES('{job}','{n['N']['SOLVER']}','cancelled','https://hub.invalid');
      """
    if hub:
        stop = dict(version=1, job_id=job, execution_stopped=True, producer_stopped=True,
                    namespace_verified=True, remaining=[], error=None, fence='cancel_marker',
                    observed_at='2026-12-18T00:00:00Z')
        setup += f"""
          INSERT INTO calculation_epochs(id,current) VALUES('{n['N']['CURRENT']}',true);
          INSERT INTO progressive_generations(id,campaign_id,epoch_id,status,benchmark_only)
            VALUES('{n['GENERATION']}','{n['N']['CAMPAIGN']}','{n['N']['CURRENT']}','active',false);
          INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,content_signature,envelope)
            VALUES('{job}','{job}','{n['N']['SOLVER']}','{assignment}','{json.dumps(dict(scope=scope))}');
          INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at,acknowledged_at)
            VALUES('{job}','{job}','{n['N']['CURRENT']}','{json.dumps(stop)}','{'d'*64}',now(),now());
          """
        for item in p['hub'][3]:
            raw = item['historicalRaw']
            # Repeated valid observations do not rewrite the original ACK.
            latest_stop = dict(stop, observed_at='2026-12-18T00:01:00Z')
            report = dict(executionId=job, assignmentSignature=assignment, promiseId=job, solverId=n['N']['SOLVER'],
                          status=dict(state=engine, completed_cases=2), stopProof=latest_stop)
            setup += f"""
              INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
                VALUES('{job}',{raw['sequence']},'{raw['report_signature']}','{json.dumps(report)}');
              INSERT INTO progressive_remote_progress_receipts(sim_job_id,sequence,content_signature)
                VALUES('{job}',{raw['sequence']},'{raw['report_signature']}');
              INSERT INTO progressive_remote_report_inventories(sim_job_id,sequence,report_content_signature,source_count)
                VALUES('{job}',{raw['sequence']},'{raw['report_signature']}',1);
              INSERT INTO progressive_remote_report_sources(sim_job_id,sequence,point_content_signature)
                VALUES('{job}',{raw['sequence']},'{raw['point_content_signature']}');
              INSERT INTO progressive_historical_raw_archives(sim_job_id,point_content_signature,assignment_signature)
                VALUES('{job}','{raw['point_content_signature']}','{assignment}');
              """
    else:
        setup += f"""
          INSERT INTO sync_api_settings(id,remote_solver_registered_id,upstream_base_url)
            VALUES(1,'{n['N']['SOLVER']}','https://hub.invalid');
          INSERT INTO progressive_worker_submission_intents(sim_job_id,assignment_signature)
            VALUES('{job}','{assignment}');
          INSERT INTO progressive_worker_reports(sim_job_id,sequence,assignment_signature,stopped_engine_job_id,acknowledged_at)
            VALUES('{job}',1,'{assignment}',NULL,now()),('{job}',2,'{assignment}','{job}',now());
          """
        for item in p['worker'][3]:
            setup += f"""INSERT INTO result_attempts(id,sim_job_id,engine_job_id,engine_case_slug,aoa_deg,status,valid_for_polar)
              VALUES('{item['attempt']}','{job}','{job}','{item['case']}',{item['alpha']},'failed',false);\n"""
    eligible = f"SELECT count(*) FROM ({h['owner_sql'](n, pairs, hub)}) eligible;\n"
    other = '00000000-0000-4000-8000-000000000001'
    faults = [
        f"INSERT INTO results(id,sim_job_id,engine_job_id) VALUES('{job}','{job}','{job}')",
        f"INSERT INTO results(id,sim_job_id,engine_job_id) VALUES('{job}','{other}','{job}')",
        f"INSERT INTO result_attempts(sim_job_id,engine_job_id) VALUES('{job}','{job}')",
        f"UPDATE sim_jobs SET ingest_lease_expires_at=now()+interval '1 hour' WHERE id='{job}'",
        f"UPDATE sim_jobs SET \"finishedAt\"=NULL WHERE id='{job}'",
        f"UPDATE sim_jobs SET ingest_lease_token='{other}' WHERE id='{job}'",
        f"INSERT INTO sync_sweep_promise_points(promise_id,status) VALUES('{job}','active')",
        f"INSERT INTO result_media(storage_key) VALUES('jobs/{job}/cases/c1/pressure.png')",
        f"INSERT INTO solver_evidence_incomplete_quarantines(sim_job_id) VALUES('{job}')",
        f"INSERT INTO sim_jobs(id,parent_job_id,status) VALUES('{other}','{job}','pending')",
        f"INSERT INTO progressive_cfd_attempts(sim_job_id,outcome) VALUES('{job}','running')",
        f"INSERT INTO progressive_cfd_budget_extensions(source_engine_job_id,state) VALUES('{job}','offered')",
        f"INSERT INTO progressive_cfd_budget_extensions(source_engine_job_id,state) VALUES('{job}','consumed')",
        f"INSERT INTO progressive_cfd_budget_extensions(source_engine_job_id,state) VALUES('{job}','exhausted')",
    ]
    if hub:
        faults += [
            f"INSERT INTO sync_brokered_evidence_uploads(engine_job_id,state,claim_expires_at) VALUES('{job}','verifying',now()+interval '1 hour')",
            f"UPDATE calculation_epochs SET current=false",
            f"UPDATE progressive_remote_dispatches SET content_signature='{'0'*64}'",
            "UPDATE sim_jobs SET status='failed'",
            'UPDATE sim_jobs SET "ingestedAt"=now()',
            "UPDATE progressive_cfd_execution_stops SET acknowledged_at=NULL",
            "UPDATE progressive_cfd_execution_stops SET proof=jsonb_set(proof,'{producer_stopped}','false')",
            "UPDATE progressive_remote_reports SET report=jsonb_set(report,'{status,state}','\"running\"')",
            "UPDATE progressive_remote_reports SET report=jsonb_set(report,'{stopProof,producer_stopped}','false')",
            "UPDATE progressive_remote_reports SET report=jsonb_set(report,'{stopProof,remaining}','[123]')",
            "DELETE FROM progressive_remote_progress_receipts WHERE sequence=1",
            "UPDATE progressive_remote_report_inventories SET source_count=2 WHERE sequence=1",
            "DELETE FROM progressive_remote_reports WHERE sequence=1",
        ]
    else:
        faults += [
            f"UPDATE progressive_worker_reports SET acknowledged_at=NULL",
            f"INSERT INTO progressive_worker_evidence_delivery_claims(sim_job_id,claim_expires_at) VALUES('{job}',now()+interval '1 hour')",
            f"UPDATE result_attempts SET engine_job_id='{other}'",
            f"UPDATE result_attempts SET result_id='{other}'",
        ]
    script = setup + ';\n' + eligible
    for fault in faults:
        script += 'SAVEPOINT fault;\n' + fault + ';\n' + eligible + 'ROLLBACK TO fault;\n'
    if not hub:
        item = p['worker'][3][0]
        # A known result binding is allowed and retained; a missing or orphan
        # owner above never inherits another attempt's proof.
        script += f"""INSERT INTO results(id,sim_job_id,engine_job_id,engine_case_slug,aoa_deg)
          VALUES('{job}','{job}','{job}','{item['case']}',{item['alpha']});
          UPDATE result_attempts SET result_id='{job}' WHERE id='{item['attempt']}';\n""" + eligible
    actual = obsolete_attempt_database(script + 'ROLLBACK;')
    assert actual.splitlines() == ['1'] + ['0'] * len(faults) + ([] if hub else ['1'])


def test_cancelled_historical_selects_original_report_when_stop_repeats_attempt(obsolete_attempt_database, cancelled_historical_job):
    p = cancelled_historical_job
    h, n, job, assignment = p['h'], p['n'], p['job'], p['assignment']
    attempt = p['worker'][3][0]['attempt']
    point = p['worker'][3][0]['point']
    # Isolate only this read-model boundary. The preceding test compiles all
    # ownership queries against the real migrated schema; these temporary
    # relations model the same attempt repeated in two immutable reports.
    setup = 'BEGIN;\n' + '\n'.join(f'CREATE TEMP TABLE {table} AS SELECT * FROM public.{table} WHERE false;'
        for table in ('result_attempts', 'progressive_worker_evidence_attempts', 'progressive_worker_reports', 'solver_evidence_artifacts'))
    setup += f"""
      INSERT INTO result_attempts(id,sim_job_id,engine_job_id,engine_case_slug,aoa_deg,method_key)
        VALUES('{attempt}','{job}','{job}','c1',1,'openfoam.urans');
      INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,assignment_signature,acknowledged_at)
        VALUES('{job}',1,'{'c'*64}','{assignment}',now()),('{job}',2,'{'d'*64}','{assignment}',now());
      INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
        VALUES('{job}',1,'{attempt}','{point}'),('{job}',2,'{attempt}','{point}');
      """
    pairs = [[job, assignment]]
    all_reports = h['rows_sql'](n, pairs, False)
    original = h['rows_sql'](n, pairs, False, {job: ['failed', 1, job, [p['hub'][3][0]]]})
    result = obsolete_attempt_database(setup + f"SELECT count(*) FROM ({all_reports}) reports;\nSELECT count(*) FROM ({original}) reports;\nROLLBACK;")
    assert result.splitlines() == ['2', '1']



@pytest.fixture
def historical_database_session(obsolete_attempt_database):
    """A second real connection on the Coordinator-owned disposable schema."""
    import contextlib
    import select
    import subprocess
    import uuid

    @contextlib.contextmanager
    def connect():
        proc = subprocess.Popen(['psql', '-X', '-qAtw', '-v', 'ON_ERROR_STOP=1'],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0)
        def query(text):
            marker = str(uuid.uuid4())
            proc.stdin.write((text + ";\nSELECT '" + marker + "';\n").encode())
            rows = []
            while True:
                assert select.select([proc.stdout], [], [], 6)[0], 'fixture database response deadline'
                row = proc.stdout.readline()
                if not row:
                    raise ValueError(proc.stderr.read(1000).decode())
                row = row.decode().rstrip('\n')
                if row == marker:
                    return rows
                rows.append(row)
        try:
            query("SET statement_timeout='3s'; SET lock_timeout='150ms'; BEGIN")
            yield query
        finally:
            if proc.poll() is None:
                proc.communicate(b'ROLLBACK;\n', timeout=6)
            else:
                proc.wait(timeout=6)
    return connect


@pytest.mark.parametrize("hub", [False, True])
def test_cancelled_historical_read_only_rehearsal_allows_campaign_and_solver_telemetry_updates(
    obsolete_attempt_database, cancelled_historical_job, historical_database_session, hub,
):
    import threading
    import uuid

    p = cancelled_historical_job
    h, n, sql = p["h"], p["n"], obsolete_attempt_database
    campaign, solver = str(uuid.uuid4()), str(uuid.uuid4())
    sql(f"""INSERT INTO sim_campaigns(id,slug,name,idempotency_key)
      VALUES('{campaign}','read-only-rehearsal-{campaign}','Read-only rehearsal','{campaign}');
      INSERT INTO registered_remote_solvers(id,instance_id,instance_name)
      VALUES('{solver}','read-only-rehearsal-{solver}','Read-only rehearsal');""")
    try:
        entered, release = threading.Event(), threading.Event()
        errors, result = [], []
        pairs = [[p["job"], p["assignment"]]]
        assert "FOR UPDATE OF j NOWAIT" not in h["owner_sql"](n, pairs, hub)
        with historical_database_session() as reader:
            # The fixture session starts in a transaction. The production helper
            # owns the repeatable-read, read-only snapshot boundary itself.
            reader("ROLLBACK")
            def gated(text):
                rows = reader(text)
                if "ORDER BY j.id" in text:
                    entered.set()
                    if not release.wait(5):
                        raise AssertionError("read-only rehearsal did not release its gate")
                return rows
            def rehearse():
                try:
                    result.append(h["read_only_snapshot"](n, gated, pairs, hub))
                except BaseException as exc:
                    errors.append(exc)
            thread = threading.Thread(target=rehearse)
            thread.start()
            assert entered.wait(5), "read-only rehearsal did not reach its database snapshot"
            with historical_database_session() as writer:
                writer(f"""UPDATE sim_campaigns SET status='attention' WHERE id='{campaign}';
                  UPDATE registered_remote_solvers SET last_heartbeat_at=clock_timestamp()
                    WHERE id='{solver}';
                  COMMIT;""")
            release.set()
            thread.join(10)
        if thread.is_alive():
            release.set()
            thread.join(2)
            raise AssertionError("read-only rehearsal remained open")
        if errors:
            raise errors[0]
        assert result and result[0][0] == {}
        assert sql(f"SELECT status FROM sim_campaigns WHERE id='{campaign}'") == "attention"
        assert sql(f"SELECT last_heartbeat_at IS NOT NULL FROM registered_remote_solvers WHERE id='{solver}'") == "t"
    finally:
        sql(f"DELETE FROM registered_remote_solvers WHERE id='{solver}'; DELETE FROM sim_campaigns WHERE id='{campaign}';")


@pytest.fixture
def historical_fence_artifacts(obsolete_attempt_peer):
    """Each artifact exercises exactly one ownership path, plus an unrelated sibling."""
    import uuid

    p = obsolete_attempt_peer
    owners = {
        'job': (p['job'], None, None),
        'engine': (None, p['job'], None),
        'attempt': (None, None, p['attempt']),
        'unrelated': (p['fresh'], p['fresh'], p['sibling']),
    }
    ids = {key: str(uuid.uuid4()) for key in owners}
    rows = []
    for key, columns in owners.items():
        job, engine, attempt = (f"'{value}'" if value else 'NULL' for value in columns)
        result = f"'{p['result']}'" if columns[2] else 'NULL'
        item = ids[key]
        rows.append(f"""('{item}', '{p['airfoil']}', {job}, {engine}, {attempt}, {result},
                         'manifest', 'isolated-lock/{item}', 'application/json', repeat('a',64), 1)""")
    p['sql'](f"""INSERT INTO solver_evidence_artifacts
        (id,airfoil_id,sim_job_id,engine_job_id,result_attempt_id,result_id,kind,storage_key,mime_type,sha256,byte_size)
        VALUES {','.join(rows)}""")
    try:
        yield ids
    finally:
        p['sql'](f"DELETE FROM solver_evidence_artifacts WHERE id=ANY({p['module']['ids'](list(ids.values()))})")


@pytest.mark.parametrize('hub', [False, True])
def test_cancelled_historical_exact_key_locks_allow_unrelated_writer(
    obsolete_attempt_peer, cancelled_historical_job, historical_database_session, historical_fence_artifacts, hub,
):
    p, peer = cancelled_historical_job, obsolete_attempt_peer
    h, n, sql = p['h'], p['n'], peer['sql']
    pairs = [[peer['job'], 'a' * 64]]
    # Check the real migrated FK tuples, including composite ownership keys.
    h['require_foreign_keys'](lambda text: sql(text).splitlines(), hub)
    with historical_database_session() as query:
        counts = []

        def lock_query(statement):
            rows = query(statement)
            if 'FROM solver_evidence_artifacts r WHERE' in statement:
                counts.extend(rows)
            return rows

        h['fence'](n, lock_query, pairs, hub)
        assert counts == ['3']
        for key, artifact in historical_fence_artifacts.items():
            probe = f"BEGIN; SELECT id FROM solver_evidence_artifacts WHERE id='{artifact}' FOR UPDATE NOWAIT; ROLLBACK;"
            if key == 'unrelated':
                assert sql(probe) == artifact
            else:
                with pytest.raises(ValueError, match='lock'):
                    sql(probe)
        with pytest.raises(ValueError, match='lock'):
            sql(f"BEGIN; SELECT id FROM sim_jobs WHERE id='{peer['job']}' FOR UPDATE NOWAIT; ROLLBACK;")
        with pytest.raises(ValueError, match='lock'):
            sql(f"BEGIN; SELECT id FROM result_attempts WHERE id='{peer['attempt']}' FOR UPDATE NOWAIT; ROLLBACK;")
        # An FK insertion really takes a referenced-key lock; a new continuation
        # cannot pass the protected parent's UPDATE lock, even with no child yet.
        with pytest.raises(ValueError, match='lock timeout'):
            sql(f"""BEGIN; SET LOCAL lock_timeout='150ms';
              INSERT INTO sim_jobs(id,parent_job_id,airfoil_id,bc_ids,reference_chord_m,status)
              VALUES(gen_random_uuid(),'{peer['job']}','{peer['airfoil']}','[]',1,'pending'); COMMIT;""")
        # The old table SHARE fence fails both operations. This is the actual
        # migrated solver-attempt relation and an unrelated persisted job.
        assert sql(f"""BEGIN; SET LOCAL lock_timeout='150ms';
          UPDATE progressive_cfd_attempts SET error=error WHERE false;
          UPDATE sim_jobs SET "polledAt"=now() WHERE id='{peer['fresh']}' RETURNING id;
          SELECT id FROM result_attempts WHERE id='{peer['sibling']}' FOR UPDATE NOWAIT;
          ROLLBACK;""").splitlines() == [peer['fresh'], peer['sibling']]
    assert sql(f"SELECT count(*) FROM result_attempts WHERE result_id='{peer['result']}'") == '2'


@pytest.mark.parametrize('busy', ['job', 'attempt', 'result'])
def test_cancelled_historical_row_owner_refuses_nowait(
    obsolete_attempt_peer, cancelled_historical_job, historical_database_session, busy,
):
    peer, p = obsolete_attempt_peer, cancelled_historical_job
    table, key = {'job': ('sim_jobs', peer['job']), 'attempt': ('result_attempts', peer['attempt']),
                  'result': ('results', peer['result'])}[busy]
    with historical_database_session() as writer:
        writer(f"SELECT id FROM {table} WHERE id='{key}' FOR UPDATE")
        with historical_database_session() as guard:
            with pytest.raises(ValueError, match='lock'):
                p['h']['fence'](p['n'], guard, [[peer['job'], 'a' * 64]], False)
    assert all(path.exists() for path in p['working'])
    assert not (p['root'] / p['h']['INTENT']).exists()


def test_cancelled_historical_requires_real_fk_lock_contract(
    cancelled_historical_job, historical_database_session,
):
    p = cancelled_historical_job
    with historical_database_session() as query:
        query("""ALTER TABLE progressive_cfd_attempts ALTER CONSTRAINT
          progressive_cfd_attempts_sim_job_id_fkey DEFERRABLE""")
        with pytest.raises(ValueError, match='referenced-key contract'):
            p['h']['require_foreign_keys'](query, False)
    assert all(path.exists() for path in p['working'])


@pytest.mark.parametrize('directory_mode', [False, True])
def test_cancelled_historical_gate_rechecks_late_working_reference(
    obsolete_attempt_peer, cancelled_historical_job, historical_database_session, directory_mode,
):
    import uuid
    peer, p = obsolete_attempt_peer, cancelled_historical_job
    h, n, sql = p['h'], p['n'], peer['sql']
    key = 'jobs/' + peer['job'] + '/cases/c1/transient_a0/1/U'
    check = h['working_paths_sql'](peer['job'], ['cases/c1/transient_a0/1/U'])
    if directory_mode:
        import runpy
        directory = runpy.run_path(str(Path(__file__).parents[1] / 'scripts/deploy/cancelled_historical_directory.py'),
                                  init_globals={'H': h})
        check = directory['directory_references_sql'](peer['job'])
    result = str(uuid.uuid4())
    sql(f"""INSERT INTO results(id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id,status)
      VALUES('{result}','{peer['airfoil']}','{peer['bc']}',127.654321,'{peer['fresh']}','{peer['fresh']}','pending');""")
    with historical_database_session() as guard:
        h['fence'](n, guard, [[peer['job'], 'a' * 64]], False)
        assert guard(check) == ['f']
        # An unowned cached path has no FK to our execution. It can arrive
        # during verification, and must be rejected before the first unlink.
        sql(f"""INSERT INTO field_render_cache(result_id,params_hash,params,field,kind,
          storage_key,mime_type,sha256,byte_size)
          VALUES('{result}','historical-gate-fixture','{{}}','U','image',
            '{key}','image/png','{'e'*64}',1)""")
        h['commit_fence'](guard)
        assert guard(check) == ['t']
    sql(f"DELETE FROM results WHERE id='{result}'")
    assert all(path.exists() for path in p['working'])


def test_cancelled_historical_native_barriers_exclude_real_writers(cancelled_historical_job):
    import subprocess
    import sys
    p = cancelled_historical_job
    root, h = p['root'], p['h']
    # The unlink-capable process holds the actual flock. A second writer must
    # fail independently of the observer's database or submission connection.
    with h['native_barriers'](root, p['locks']):
        for name in p['locks']:
            result = subprocess.run([sys.executable, '-c',
                'import fcntl,sys; f=open(sys.argv[1]); fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)',
                str(root / name)], capture_output=True, timeout=5)
            assert result.returncode != 0
    assert p['invoke']()['files'] == 8


def test_cancelled_historical_native_refuses_guard_time_replacement(cancelled_historical_job):
    p = cancelled_historical_job
    plan = p['invoke']()
    field = p['working'][0]
    original = field.read_bytes()
    def replaced(_):
        field.write_bytes(original + b'changed during final guard')
        return True
    with pytest.raises(ValueError, match='working field changed'):
        p['h']['native'](p['root'], 'cancelled', p['proofs'], 'f'*64, plan['plan'], p['dependencies'], p['locks'], replaced)
    assert all(path.exists() for path in p['working'])
    assert not (p['root'] / p['h']['DONE']).exists()


@pytest.mark.parametrize(('directory_mode', 'fault'),
    [(False, f) for f in (None, 'missing-publication', 'denied', 'hub-gone', 'late-reference', 'expired', 'verifier-unavailable')]
    + [(True, f) for f in (None, 'missing-publication', 'denied', 'hub-gone', 'late-reference', 'expired',
                          'verifier-unavailable', 'lost-commit', 'lost-confirmation')])
def test_cancelled_historical_local_native_commit_protocol(cancelled_historical_job, monkeypatch, capsys, fault, directory_mode):
    """Real native archive/lock/unlink process, with only external transports stubbed.

    SQL locking is exercised on migrated PostgreSQL by the preceding tests.
    This boundary covers the operator's two-way commit protocol, not SSH, the
    registered HTTP/GCS services, or a distributed database transaction.
    """
    import contextlib
    import copy
    import subprocess
    import sys
    import time
    from types import SimpleNamespace

    p = _cancelled_historical_directory_fixture(cancelled_historical_job) if directory_mode else cancelled_historical_job
    h, root = p['h'], p['root']
    globals_ = h['remote'].__globals__
    repo = Path(__file__).parents[1]
    code = (repo / 'scripts/deploy/cancelled_historical_receipts.py').read_text()
    directory_code = (repo / 'scripts/deploy/cancelled_historical_directory.py').read_text() if directory_mode else None
    sub = p['sub'] if directory_mode else root.parent / ('submission-' + p['job'])
    _write(sub / '.submission.lock', b'')
    _write_json(sub / '.submission-accepted.json', dict(job_id=p['job'], state='accepted'))
    _write_json(sub / '.submission-cancelled.json', dict(job_id=p['job'], state='cancelled'))
    events, clock_shift, committed, pending = [], [0], [], []
    @contextlib.contextmanager
    def database(_):
        def query(text):
            events.append(text)
            if "SELECT j.strip_report->'workerRetirement'" in text:
                return [json.dumps(committed[0])] if committed else []
            if text.endswith('COMMIT') and pending:
                committed[:] = pending[:]
                pending.clear()
                if fault == 'lost-commit':
                    raise ValueError('lost commit response')
            if 'txid_current' in text:
                return ['41']
            if 'WITH planned AS MATERIALIZED' in text:
                return ['t' if fault == 'late-reference' else 'f']
            if 'SELECT EXISTS(SELECT FROM result_media WHERE starts_with' in text:
                return ['t' if fault == 'late-reference' else 'f']
            if 'UPDATE sim_jobs SET strip_report' in text:
                if directory_mode:
                    import re
                    value = json.loads(re.search(r"jsonb_build_object\('workerRetirement','([^']+)'::jsonb", text)[1])
                    pending[:] = [dict(value, authorizedAt='fixture-commit', removedAt='fixture-commit')]
                return [p['job']]
            return []
        yield query
    class MountedInput:
        def __init__(self, stream):
            self.stream = stream
        def write(self, data):
            value = json.loads(data)
            if 'code' in value:
                value['root'] = str(root)
            return self.stream.write((json.dumps(value)+'\n').encode())
        def __getattr__(self, key):
            return getattr(self.stream, key)
    class LocalTransport:
        DEVNULL = subprocess.DEVNULL
        PIPE = subprocess.PIPE
        @staticmethod
        def check_output(command, **__):
            assert command[-1] == h['RETENTION_CONTAINER']
            return f"true|volume|{h['RETENTION_VOLUME']}|{root.parent.parent}|true"
        @staticmethod
        def run(command, **kwargs):
            assert command[-1] == h['WORKER_AUTHORITY']
            request = json.loads(kwargs['input'])
            assert request['assignment'] == p['assignment'] and (request['paths'] or directory_mode)
            assert not any('LOCK TABLE' in item for item in events)
            events.append('registered-owner-and-paths')
            return subprocess.CompletedProcess(command, 0, json.dumps(dict(assignment=p['assignment'], unreferenced=True)))
        @staticmethod
        def Popen(command, **kwargs):
            native_processes.append(command)
            assert command[:3] == ['docker', 'exec', '-i']
            assert command[3:6] == ['-w', '/app', h['RETENTION_CONTAINER']]
            assert command[6:9] == [h['RETENTION_PYTHON'], '-IB', '-c']
            boot = command[-1]
            source_path = repr(str(repo / 'src'))
            boot = boot.replace("Path('/app/src')", 'Path(' + source_path + ')')
            if fault == 'verifier-unavailable' and len(native_processes) > 1:
                boot = boot.replace('Path(' + source_path + ')', "Path('/missing/historical-retention-verifier')")
            boot = boot.replace("sys.path.insert(0,'/app/src')", 'sys.path.insert(0,' + repr(str(repo / 'src')) + ')')
            process = subprocess.Popen([sys.executable, '-IB', '-c', boot], **kwargs)
            process.stdin = MountedInput(process.stdin)
            return process
    monkeypatch.setitem(globals_, 'subprocess', LocalTransport)
    monkeypatch.setitem(globals_, 'snapshot', lambda *_, **__: ({p['job']: copy.deepcopy(p['worker'])}, {}))
    real_read = h['read_line']
    real_monotonic = time.monotonic
    native_processes = []
    monkeypatch.setitem(globals_, 'time', SimpleNamespace(monotonic=lambda: real_monotonic()+clock_shift[0]))
    if fault == 'missing-publication':
        (root / '.publication.lock').unlink()
    n = dict(p['n'], database=database, check_volume=lambda: None,
             position=lambda *_: (root, sub), VOLUME=root.parent.parent,
             N=dict(p['n']['N'], in_use=lambda _: set()))
    def read(stream, deadline):
        response = real_read(stream, deadline)
        if fault == 'expired' and stream is n['sys'].stdin.buffer:
            clock_shift[0] = 11
        return response
    monkeypatch.setitem(globals_, 'read_line', read)
    preserved = {path: path.read_bytes() for path in root.rglob('*') if path.is_file() and path not in p['working']}
    def invoke(plans):
        incoming, outgoing = os.pipe()
        with os.fdopen(incoming, 'rb', buffering=0) as stream:
            n['sys'] = SimpleNamespace(stdin=SimpleNamespace(buffer=stream))
            with os.fdopen(outgoing, 'wb', buffering=0) as reply:
                if plans is not None and fault != 'hub-gone':
                    reply.write((json.dumps(dict(job=p['job'], plan=plans[p['job']], authorized=fault!='denied'))+'\n').encode())
            h['remote'](n, code, p['dependencies'], [[p['job'],p['assignment']]], {p['job']:p['hub']}, plans,
                        directory_code=directory_code)
    preview_inventory = _inventory_snapshot(root)
    invoke(None)
    preview = json.loads(capsys.readouterr().out.splitlines()[-1])['result']['ok'][p['job']][0]
    assert all(path.exists() for path in p['working'])
    assert _inventory_snapshot(root) == preview_inventory
    assert events == ['BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY', 'ROLLBACK'] * 2
    if fault == 'missing-publication':
        assert not (root / '.publication.lock').exists()
    events.clear()
    if directory_mode and fault in ('lost-commit', 'lost-confirmation'):
        confirm = None
        if fault == 'lost-confirmation':
            # The remote loads its own copy of this module; fail only the exact
            # journal prune, after the database has committed its small receipt.
            confirm = Path.unlink
            def lost_confirmation(path, *args, **kwargs):
                if path == sub / p['d']['JOURNAL']:
                    raise InterruptedError('lost confirmation')
                return confirm(path, *args, **kwargs)
            monkeypatch.setattr(Path, 'unlink', lost_confirmation)
        with pytest.raises((ValueError, InterruptedError), match='lost'):
            invoke({p['job']: preview})
        assert committed and not root.exists() and (sub / p['d']['JOURNAL']).exists()
        if confirm is not None:
            monkeypatch.setattr(Path, 'unlink', confirm)
        capsys.readouterr()
        started = len(native_processes)
        invoke({p['job']: preview})
        assert len(native_processes) == started and not (sub / p['d']['JOURNAL']).exists()
        invoke({p['job']: preview})
        assert len(native_processes) == started
        return
    if fault in {'denied', 'hub-gone', 'late-reference', 'expired', 'verifier-unavailable'}:
        reason = {'denied':'hub authority not affirmed', 'hub-gone':'proof interrupted',
                  'late-reference':'directory acquired a reference' if directory_mode else 'working path acquired',
                  'expired':'commit lease expired',
                  'verifier-unavailable':'historical native verifier_unavailable'}[fault]
        with pytest.raises(ValueError, match=reason):
            invoke({p['job']: preview})
        assert root.is_dir() and all(path.exists() for path in p['working'])
        assert not (root / h['INTENT']).exists()
    else:
        invoke({p['job']: preview})
        frames = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
        assert frames[0] == dict(op='commit',job=p['job'],plan=preview)
        assert frames[-1]['result']['ok'][p['job']][0] == preview
        assert all(not path.exists() for path in p['working'])
        if fault == 'missing-publication' and not directory_mode:
            assert (root / '.publication.lock').is_file()
        if directory_mode:
            assert not root.exists() and not (sub / p['d']['JOURNAL']).exists()
            assert set(os.listdir(sub)) == {'.submission.lock', '.submission-accepted.json', '.submission-cancelled.json'}
            started = len(native_processes)
            invoke({p['job']: preview})
            assert len(native_processes) == started
            assert b'force_history' not in json.dumps(committed).encode()
        else:
            assert json.loads((root / h['DONE']).read_bytes())['state'] == 'complete'
        assert any('UPDATE sim_jobs SET strip_report' in item for item in events)
        assert any(item.endswith('COMMIT') for item in events)
    if root.exists():
        assert {path: path.read_bytes() for path in preserved} == preserved


def test_cancelled_historical_native_refuses_expired_commit_lease(cancelled_historical_job):
    import time
    p = cancelled_historical_job
    plan = p['invoke']()
    with pytest.raises(ValueError, match='deadline'):
        p['h']['native'](p['root'], 'cancelled', p['proofs'], 'f'*64, plan['plan'], p['dependencies'],
                         p['locks'], lambda _: True, guard_deadline=lambda:time.monotonic()-1)
    assert all(path.exists() for path in p['working'])
    assert not (p['root'] / p['h']['INTENT']).exists()

def test_cancelled_workspace_requires_no_results_and_exclusive_execution(tmp_path):
    import runpy

    module = runpy.run_path(str(Path(__file__).parents[1] / "scripts/deploy/retire-cancelled-hz-compute.py"))
    discard = module["retire"]
    job = "e07a1045-dfa6-4b93-b06a-67498a801328"
    pairs = [[job, "a" * 64]]
    with pytest.raises(ValueError):
        module["binding"](pairs * 2)
    assert module["binding"](pairs) != module["binding"]([[job, "b" * 64]])
    for hub in (True, False):
        sql = module["proof_sql"](pairs, hub)
        assert all(x in sql for x in ("j.status='cancelled'", "j.engine_state='cancelled'",
                   "FOR UPDATE OF j NOWAIT", "j.ingest_lease_token IS NULL", "j.completed_cases=0",
                   "result_attempts", "FROM results", "continue_from", "parent_job_id",
                   "sync_brokered_evidence_uploads" if hub else "stopped_engine_job_id"))
    root = tmp_path / "jobs" / job
    sub = tmp_path / "submissions" / job
    working = _write(root / "cases" / "condition" / "U", b"unfinished state")
    live = _write(tmp_path / "jobs" / "other" / "result.json", b"unrelated")
    (working.parent / "link").symlink_to(live)
    for name in ("accepted", "cancelled"):
        _write_json(sub / (".submission-" + name + ".json"), {"execution_id": job, "state": name})
    # Producers create empty flock files; _write's default is retained data.
    locks = [_write(p, b"") for p in (sub / ".submission.lock", root / ".execute.lock", root / ".publication.lock")]
    _write_json(root / "request.json", {"execution_id": job})
    state = {"job_id": job, "state": "cancelled", "active_pids": [], "completed_cases": 0}
    _write_json(root / "status.json", state)
    for apply in (False, True):
        with pytest.raises(ValueError, match="scientific or unknown"):
            discard(tmp_path, job, apply, set(), lambda: True)
    assert working.is_file()
    (working.parent / "link").unlink()
    working.unlink()
    for path in locks[1:]:
        path.write_bytes(b"unknown producer lock metadata")
        for apply in (False, True):
            with pytest.raises(ValueError, match="scientific or unknown"):
                discard(tmp_path, job, apply, set(), lambda: True)
            assert path.read_bytes() == b"unknown producer lock metadata" and root.is_dir()
            assert not (sub / module["STAGE"]).exists()
        path.write_bytes(b"")
    coefficients = b"# Time\tCd\tCs\tCl\tCmRoll\tCmPitch\tCmYaw\n0\t0.018\t0\t0.43\t0\t-0.03\t0\n"
    force = _write(working.parent / "postProcessing/forceCoeffs/0/coefficient.dat", coefficients)
    for apply in (False, True):
        with pytest.raises(ValueError, match="scientific or unknown"):
            discard(tmp_path, job, apply, set(), lambda: True)
        assert force.read_bytes() == coefficients and root.is_dir()
        assert not (sub / module["STAGE"]).exists()
    force.unlink()
    assert discard(tmp_path, job, False, set(), lambda: True) == "planned"
    for path in locks:
        with path.open("rb") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with pytest.raises(BlockingIOError):
                discard(tmp_path, job, True, set(), lambda: True)
    with pytest.raises(ValueError, match="active execution"):
        discard(tmp_path, job, True, {job}, lambda: True)
    with pytest.raises(ValueError, match="lost ownership"):
        discard(tmp_path, job, True, set(), lambda: False)
    for changed in ({"state": "completed"}, {"active_pids": [17]}, {"completed_cases": 1}):
        _write_json(root / "status.json", {**state, **changed})
        with pytest.raises(ValueError):
            discard(tmp_path, job, True, set(), lambda: True)
    _write_json(root / "status.json", state)
    _write_json(root / "result.json", {**state, "polars": [{"attempts": [{}]}]})
    with pytest.raises(ValueError, match="has results"):
        discard(tmp_path, job, True, set(), lambda: True)
    _write_json(root / "result.json", {"job_id": job, "state": "cancelled", "polars": []})
    (root / ".publication.lock").unlink()
    assert discard(tmp_path, job, False, set(), lambda: True) == "planned"
    assert not (root / ".publication.lock").exists()
    sequence = iter((True, False))
    with pytest.raises(ValueError, match="lost database transaction"):
        discard(tmp_path, job, True, set(), lambda: next(sequence))
    assert (sub / module["STAGE"] / ".publication.lock").is_file()
    staged_raw = _write(sub / module["STAGE"] / "meshes/held/points", b"old peer retained raw mesh")
    for apply in (False, True):
        with pytest.raises(ValueError, match="scientific or unknown"):
            discard(tmp_path, job, apply, set(), lambda: True)
        assert staged_raw.read_bytes() == b"old peer retained raw mesh"
    staged_raw.unlink()
    assert discard(tmp_path, job, False, set(), lambda: True) == "interrupted"
    assert discard(tmp_path, job, True, set(), lambda: True) == "removed"
    assert discard(tmp_path, job, True, set(), lambda: True) == "absent"
    assert not root.exists() and not (sub / module["STAGE"]).exists()
    assert live.read_bytes() == b"unrelated" and (sub / ".submission-cancelled.json").is_file()


def test_obsolete_generation_excludes_live_jobs_and_unrelated_paths(tmp_path):
    import gzip
    import runpy

    module = runpy.run_path(str(Path(__file__).parents[1] / "scripts/deploy/retire-obsolete-hz-generation.py"))
    discard = module["retire"]
    job = "e07a1045-dfa6-4b93-b06a-67498a801328"
    fresh = "15537271-da7f-4f3e-b546-6b82c79a479f"
    with pytest.raises(ValueError, match="roster changed"):
        module["roster"](job + "|not-the-authorized-assignment")
    with pytest.raises(ValueError, match="proof scope"):
        module["hub_proof"]([fresh])
    reports = runpy.run_path(str(Path(__file__).parents[1] / "scripts/deploy/retire-obsolete-hz-reports.py"))
    with pytest.raises(ValueError, match="unapproved proof class"):
        reports["bind_guard"]("results")
    with pytest.raises(ValueError, match="assignment digest"):
        reports["purge_sql"]([f"{job}|changed|{fresh}"], True)
    with pytest.raises(ValueError, match="invalid execution"):
        reports["purge_sql"]([f"{job}|{'0' * 64}|{job}"], True)
    with pytest.raises(ValueError, match="invalid batch"):
        reports["purge_sql"]([], True)
    # A rehearsal uses every scoped delete and restores the normal immutable
    # rules, then rolls back. The committed pass differs only at that boundary.
    sample = [f"{job}|{'0' * 64}|{fresh}"]
    rehearsal = reports["purge_sql"](sample, False)
    assert rehearsal.endswith("ROLLBACK;\n")
    assert rehearsal.removesuffix("ROLLBACK;\n") + "COMMIT;\n" == reports["purge_sql"](sample, True)
    assert "DISABLE TRIGGER" not in rehearsal and "TRUNCATE" not in rehearsal
    assert all("WHERE sim_job_id IN (SELECT id FROM pg_temp.old_ids)" in line
               for line in rehearsal.splitlines() if line.startswith("DELETE FROM public."))
    remove_intent = "DELETE FROM progressive_worker_submission_intents i USING old_ids o, retirement_input x"
    assert rehearsal.index(remove_intent) < rehearsal.index("DELETE FROM public.progressive_worker_reports ")
    assert "i.sim_job_id=o.id AND x.id=o.id AND i.assignment_signature=x.signature" in rehearsal
    assert "reservation survived" in rehearsal
    repair = reports["purge_sql"](sample, True, reservations_only=True)
    assert repair.index("reports remain on reservation") < repair.index(remove_intent)
    assert "DELETE FROM public.progressive_worker_reports " not in repair
    assert "CREATE OR REPLACE TRIGGER" not in repair
    assert "FOR UPDATE OF j,p SKIP LOCKED" in rehearsal
    assert "OLD.sim_job_id" in rehearsal and "TG_OP='DELETE'" in rehearsal
    assert "DROP FUNCTION public.hz_retire_90327c7b_report()" in rehearsal
    assert module["OLD"] in rehearsal and module["GENERATION"] in rehearsal
    assert "NOT EXISTS (SELECT FROM progressive_worker_hub_report_links" in rehearsal
    points = runpy.run_path(str(Path(__file__).parents[1] / "scripts/deploy/retire-obsolete-hz-results.py"))
    attempt = "12340000-1234-1234-1234-000000000001"
    other = "12340000-1234-1234-1234-000000000002"
    shared = "12340000-1234-1234-1234-000000000003"
    old = "12340000-1234-1234-1234-000000000004"
    bindings = {job: sample[0]}
    rows = [(attempt, job, old, job, "t"), (other, job, shared, job, "f")]
    groups, protected = points["families"](rows, bindings)
    assert set(groups) == {old} and protected == {shared}
    for changed in ((other, job, old, job, "f"), (other, fresh, old, job, "t"),
                    (other, job, old, fresh, "t"), (attempt, job, shared, job, "f")):
        with pytest.raises(ValueError):
            points["families"]([rows[0], changed], bindings)
    args = ([old], groups, bindings, {}, {old: "3" * 64})
    checked = points["protected_delete"](*args, False)
    assert checked.endswith("ROLLBACK;\n")
    assert checked.removesuffix("ROLLBACK;\n") + "COMMIT;\n" == points["protected_delete"](*args, True)
    assert old in checked and shared not in checked and "DISABLE TRIGGER" not in checked
    assert "another campaign contributed an attempt" in checked
    assert "another campaign contributed an artifact" in checked
    assert "FOR UPDATE OF r SKIP LOCKED" in checked
    assert "DELETE FROM public.results WHERE id IN (SELECT id FROM pg_temp.removed_points)" in checked
    assert "DELETE FROM public.sim_jobs" not in checked
    # Even a terminal local assignment is still eligible for observation
    # while its original mirror remains. Retire only the exact expired
    # promises before deleting exclusively owned calculation families.
    with pytest.raises(ValueError, match="assignment or expiry scope changed"):
        points["release_expired_assignments"](bindings, False)
    assert "NOT EXISTS (SELECT FROM sync_sweep_promises p WHERE p.id=t.promise)" in checked
    assert "remoteProgressiveExecution,contentSignature" in checked
    assert "remoteProgressiveExecution,scope,executionId" in checked
    with pytest.raises(ValueError, match="wrong or incomplete inventory"):
        manifest = tmp_path / "altered.gz"
        manifest.write_bytes(gzip.compress(b"incomplete"))
        points["read"](manifest, points["POINTS"])
    root = tmp_path / "jobs" / job
    current = _write(tmp_path / "jobs" / fresh / "original", b"live calculation")
    fence = tmp_path / "submissions" / job
    _write_json(fence / ".submission-accepted.json", {"job_id": job, "state": "accepted"})
    _write(fence / ".submission.lock", b"")
    lock = _write(root / ".execute.lock", b"")
    _write_json(root / "request.json", {"execution_id": job})
    state = {"job_id": job, "state": "cancelled", "active_pids": []}
    _write_json(root / "status.json", state)
    (root / "reference").symlink_to(current)
    (root / "alias").hardlink_to(current)
    assert discard(tmp_path, job, "cancelled", False, set(), lambda: True) == "planned"
    with lock.open("rb") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):
            discard(tmp_path, job, "cancelled", True, set(), lambda: True)
    with pytest.raises(ValueError, match="active"):
        discard(tmp_path, job, "cancelled", True, {job}, lambda: True)
    with pytest.raises(ValueError, match="exclusive"):
        discard(tmp_path, job, "cancelled", True, set(), lambda: False)
    _write_json(root / "status.json", {**state, "job_id": fresh})
    with pytest.raises(ValueError, match="unrelated"):
        discard(tmp_path, job, "cancelled", True, set(), lambda: True)
    _write_json(root / "status.json", {**state, "active_pids": [1]})
    with pytest.raises(ValueError, match="nonterminal"):
        discard(tmp_path, job, "cancelled", True, set(), lambda: True)
    _write_json(root / "status.json", state)
    assert root.exists() and current.read_bytes() == b"live calculation"
    checkpoints = iter([True, False])
    with pytest.raises(ValueError, match="lost database lease"):
        discard(tmp_path, job, "cancelled", True, set(), lambda: next(checkpoints))
    assert discard(tmp_path, job, "cancelled", False, set(), lambda: True) == "interrupted"
    assert discard(tmp_path, job, "cancelled", True, set(), lambda: True) == "removed"
    assert discard(tmp_path, job, "cancelled", True, set(), lambda: True) == "absent"
    assert not root.exists() and current.read_bytes() == b"live calculation"
    assert sorted(p.name for p in fence.iterdir()) == [".submission-accepted.json", ".submission.lock"]


def test_retire_before_registration_checks_proof_and_preserves_cancellation(tmp_path, monkeypatch):
    from uuid import uuid4

    import airfoilfoam.worker_retirement as retirement
    from airfoilfoam.models import JobPhase, JobState, JobStatus
    from airfoilfoam.openfoam.dialects import OPENCFD_2606_IDENTITY
    from airfoilfoam.storage import JobStore
    from airfoilfoam.submission import SubmissionError, fence_stable_submission

    job = str(uuid4())
    store = JobStore(Settings(data_dir=tmp_path))
    engine = OPENCFD_2606_IDENTITY
    packet = {"job": job, "engine": engine.model_dump(mode="json")}
    root = store.job_dir(job)
    submission = store.submission_dir(job)
    # Historical cancellations created these files before registration. New
    # cancellation fences deliberately leave the execution directory absent.
    _write(root / ".execute.lock", b"")
    _write(root / ".publication.lock", b"")
    _write(root / "cancelled", b"cancelled")
    _write_json(root / ".execution-not-started.json", {"version": 1, "job_id": job})
    store.write_status(JobStatus(job_id=job, state=JobState.cancelled, phase=JobPhase.cancelled,
                                requested_engine=engine, message="cancelled before registration"))
    _write(submission / ".submission.lock", b"")
    receipt = submission / ".submission-cancelled.json"
    _write_json(receipt, {"version": 1, "job_id": job, "state": "cancelled",
                          "requested_engine": packet["engine"], "recorded_at": "2026-12-01T00:00:00+00:00"})
    original = receipt.read_bytes()
    batch = {"preview": False, "owners": [packet]}
    def run():
        return retirement._cancelled_batch(tmp_path, batch)[0]["status"]

    assert retirement.discard_cancellation(tmp_path, packet, True)["status"] == "planned"
    assert root.exists()
    for name in ("request.json", "result.json", "unknown"):
        leaf = _write(root / name)
        assert run() == "held" and leaf.is_file()
        leaf.unlink()
    for lock in (root / ".execute.lock", root / ".publication.lock", submission / ".submission.lock"):
        with lock.open("a") as out:
            fcntl.flock(out, fcntl.LOCK_EX | fcntl.LOCK_NB)
            assert run() == "held" and root.exists()
    marker = root / ".execution-not-started.json"
    saved = marker.read_bytes()
    marker.write_text(json.dumps({"job_id": str(uuid4()), "version": 1}))
    assert run() == "held" and root.exists()
    marker.write_bytes(saved)
    external = tmp_path / "do-not-remove"
    os.link(marker, external)
    assert run() == "held"
    marker.unlink()
    marker.symlink_to(external)
    assert run() == "held"
    marker.unlink()
    marker.write_bytes(saved)
    work = root / "status.json"
    state = work.read_bytes()
    work.write_text(json.dumps({**json.loads(state), "completed_cases": 1}))
    assert run() == "held" and root.exists()
    work.write_bytes(state)
    assert retirement._cancelled_batch(tmp_path, {"preview": False, "owners": [
        {"job": job, "engine": {**packet["engine"], "version": "another"}}]})[0]["status"] == "held"

    # Interrupt the ordinary path between the atomic detach and last unlink.
    staged = submission / ".retiring-cancellation"
    unlink = Path.unlink
    def interrupt(path, *args, **kwargs):
        if path == staged / "cancelled":
            raise OSError("interrupted")
        return unlink(path, *args, **kwargs)
    with monkeypatch.context() as guard:
        guard.setattr(Path, "unlink", interrupt)
        assert run() == "held" and not root.exists() and staged.exists()
    foreign = _write(staged / "status.txt")
    assert run() == "held" and foreign.exists()
    foreign.unlink()
    assert run() == "removed"
    assert not root.exists() and not staged.exists() and receipt.read_bytes() == original
    assert external.read_bytes() == saved and run() == "absent"
    with pytest.raises(SubmissionError) as error:
        fence_stable_submission(store, job, engine)
    assert error.value.code == "execution_retired" and error.value.status_code == 410
    assert not root.exists()


def test_retire_before_registration_preserves_absent_root_cancellation(tmp_path):
    from uuid import uuid4

    import airfoilfoam.worker_retirement as retirement
    from airfoilfoam.openfoam.dialects import OPENCFD_2606_IDENTITY
    from airfoilfoam.storage import JobStore
    from airfoilfoam.submission import SubmissionError, fence_stable_submission

    # Retirement operates on an initialized jobs volume, even when this exact
    # execution has never had a directory or any solver artifacts.
    (tmp_path / "jobs").mkdir()
    store = JobStore(Settings(data_dir=tmp_path))
    job = str(uuid4())
    engine = OPENCFD_2606_IDENTITY
    assert fence_stable_submission(store, job, engine) == engine
    root = store.job_dir(job)
    submission = store.submission_dir(job)
    receipt = submission / ".submission-cancelled.json"
    original = receipt.read_bytes()
    assert json.loads(original)["never_started"] is True
    assert not root.exists() and store.read_status(job) is None
    assert store.read_request(job) is None and store.read_result(job) is None
    owner = {"job": job, "engine": engine.model_dump(mode="json")}
    batch = {"preview": False, "owners": [owner]}
    with (submission / ".submission.lock").open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert retirement._cancelled_batch(tmp_path, batch)[0]["status"] == "held"
    wrong_engine = {**owner, "engine": {**owner["engine"], "version": "another"}}
    assert retirement._cancelled_batch(tmp_path, {**batch, "owners": [wrong_engine]})[0]["status"] == "held"
    for preview in (True, False, False):
        assert retirement._cancelled_batch(tmp_path, {"preview": preview, "owners": [owner]}) == [
            {"job": job, "status": "absent", "files": 0, "allocatedBytes": 0}]
        assert not root.exists() and not (submission / ".retiring-cancellation").exists()
        assert receipt.read_bytes() == original and store.is_cancelled(job)
    assert fence_stable_submission(store, job, engine) == engine
    with pytest.raises(SubmissionError) as error:
        fence_stable_submission(store, job, engine.model_copy(update={"version": "another"}))
    assert error.value.code == "execution_identity_conflict"
    assert receipt.read_bytes() == original and not root.exists()


@pytest.fixture
def cancelled_discard_alias_job(cancelled_historical_job, monkeypatch):
    """Extend the real historical bundle fixture with registered custody aliases."""
    import runpy
    import uuid
    p = cancelled_historical_job
    n = p['n']['retire'].__globals__
    a = runpy.run_path(str(Path(__file__).parents[1] / 'scripts/deploy/cancelled_delivered_aliases.py'))
    root, job = p['root'], p['job']
    (root / '.publication.lock').unlink()
    sub = root.parents[1] / 'submissions' / job
    _write(sub / '.submission.lock', b'')
    _write_json(sub / '.submission-accepted.json', dict(job_id=job, state='accepted'))
    _write_json(sub / '.submission-cancelled.json', dict(job_id=job, state='cancelled'))
    result = json.loads((root / 'result.json').read_text())
    hub_points, worker_points = [], []
    for index, original in enumerate(p['hub'][3], 1):
        raw = original['historicalRaw']
        def uid(label):
            return str(uuid.uuid5(uuid.NAMESPACE_URL, f'cancelled-alias/{job}/{index}/{label}'))
        point = dict(id=uid('hub-attempt'), remote=uid('worker-attempt'), rid=uid('worker-result'),
            seq=index+1, point=raw['point_content_signature'], case=original['case'], alpha=original['alpha'],
            method='openfoam.urans', upload=uid('upload'), archive=uid('archive'), artifact=uid('artifact'),
            result=uid('hub-result'), bucket=raw['bucket'], key=raw['object_key'], generation=raw['generation'],
            crc=raw['crc32c'], size=raw['stored_bytes'], sha=raw['stored_sha256'], tarSize=raw['tar_bytes'],
            tarSha=raw['tar_sha256'], manifest=raw['manifest_sha256'], manifestSize=raw['manifest_bytes'],
            members=raw['bundled_file_count'], history=None, alias=raw)
        receipt = dict(schemaVersion=1, kind='hub-progressive-evidence-custody', brokeredUploadId=point['upload'],
            canonical={k: point[v] for k, v in [('resultId','result'), ('resultAttemptId','id'),
                                               ('archiveId','archive'), ('artifactId','artifact')]},
            remote={k: point[v] for k, v in [('bucket','bucket'), ('objectKey','key'), ('generation','generation'),
                ('crc32c','crc'), ('storedSha256','sha'), ('storedByteSize','size'), ('tarSha256','tarSha'),
                ('tarByteSize','tarSize'), ('manifestSha256','manifest'), ('manifestByteSize','manifestSize'),
                ('bundledFileCount','members')]},
            source=dict(engineJobId=job, engineCaseSlug=point['case'], aoaDeg=point['alpha'],
                remoteResultAttemptId=point['remote'], remoteResultId=point['rid'], promiseId=job,
                solverId=n['N']['SOLVER'], progressiveEvidence=dict(pointContentSignature=point['point'],
                    sequence=point['seq'], reportContentSignature=raw['report_signature'])))
        receipt['remote']['zstdLevel'] = raw['zstd_level']
        hub_points.append(point)
        worker_points.append({**{k: point[k] for k in ('id','remote','rid','seq','point','case','alpha','method','upload')},
                              'receipt': receipt, 'hmac': 'e'*64})
        for item in result['polars'][index-1]['attempts']:
            item['force_history'] = None
        result['polars'][index-1]['points'] = result['polars'][index-1]['attempts']
    _write_json(root / 'result.json', result)
    # This alias fixture's mesh is an exact archived member; the historical
    # working-file fixture intentionally keeps a different original mesh.
    _write(root / 'meshes/shared/constant/polyMesh/faces', b'retained original mesh\n')
    def retained(value):
        report = dict(executionId=job, assignmentSignature=p['assignment'], sequence=3,
                      solverId=n['N']['SOLVER'], promiseId=job,
                      status=dict(state='cancelled', completed_cases=sum(len(polar['attempts']) for polar in value['polars'])),
                      result=value)
        text = json.dumps(report, separators=(',', ':'), allow_nan=False)
        sha = hashlib.sha256(text.encode()).hexdigest()
        pin = dict(sourceKind='remote', sequence=3, contentSignature='c'*64,
                   member=sha, memberSize=len(text.encode()), assignmentSignature=p['assignment'],
                   solverId=n['N']['SOLVER'], promiseId=job, preserveOriginalText=True,
                   archiveIdentity=dict(storedSha256=sha, storedByteSize=len(text.encode()),
                                        reportSha256=sha, reportByteSize=len(text.encode())))
        receipt = {key: pin[key] for key in ('sourceKind', 'archiveIdentity', 'member', 'memberSize',
                                            'sequence', 'contentSignature')}
        return dict(pin=pin, cloud=dict(checked=1, bytes=len(text.encode()),
                    reports=[dict(originalText=text)], receipts=[receipt], projections=[dict(sourceKind='remote')]))
    preservation = retained(result)
    monkeypatch.setitem(n, 'delivered_report_pins', lambda query, pairs, **kwargs: {job: preservation['pin']})
    monkeypatch.setitem(n, 'terminal_cloud_check', lambda groups: {job: preservation['cloud']})
    def verify(local_root, folder, sha):
        assert local_root == root
        manifest = (folder / 'evidence_manifest.json').read_bytes()
        assert hashlib.sha256(manifest).hexdigest() == sha
        from airfoilfoam.evidence_store import verify_local_archive_manifest_members
        from airfoilfoam.evidence_store import EvidenceStoreError
        try:
            record, count = verify_local_archive_manifest_members(folder / 'engine_evidence.tar.zst', expected_manifest=manifest)
        except EvidenceStoreError as error:
            raise ValueError('unverified interrupted archive') from error
        return [record.stored_sha256, record.stored_size, record.tar_sha256, record.tar_size, count]
    monkeypatch.setitem(n, 'verify_aborted_bundle', verify)
    hub = ['cancelled', 2, job, hub_points, None]
    worker = ['cancelled', 2, job, worker_points, None]
    def invoke(expected=None, guard=None):
        points = n['compare'](job, json.loads(n['encode'](hub)), worker)
        return n['retire'](root.parents[1], job, 'cancelled', points, 'f'*64, set(), lambda: True,
                           expected is not None, expected, alias_mode=a, final_guard=guard,
                           preservation=preservation)
    return dict(**{k: p[k] for k in ('job','root','assignment','h')}, n=n, a=a, hub=hub, worker=worker,
                pairs=[[job,p['assignment']]], invoke=invoke, sub=sub, result=result,
                preservation=preservation, retained=retained)


@pytest.fixture
def cancelled_discard_alias_database(cancelled_discard_alias_job, obsolete_attempt_database, historical_database_session):
    """Two disposable typed instances, with real unique/FK barriers for the final gate.

    Like the adjacent historical and diagnostic acceptance fixtures, tables use
    migrated column types. Incident mutations affect only these fixture copies.
    All public FK relationships between copied tables are restored and validated.
    """
    import uuid
    p, sql = cancelled_discard_alias_job, obsolete_attempt_database
    n, a, job = p['n'], p['a'], p['job']
    tables = sorted(set(p['h']['relations'](True) + p['h']['relations'](False) + [
        'solver_evidence_archives', 'solver_evidence_blobs', 'attempt_evidence_archives']))
    schemas = ['cancelled_alias_' + uuid.uuid4().hex for _ in range(2)]
    def literal(value):
        if value is None: return 'NULL'
        if type(value) is bool: return 'true' if value else 'false'
        if type(value) in (int, float): return str(value)
        if type(value) in (dict, list): return "'" + json.dumps(value).replace("'", "''") + "'::jsonb"
        return "'" + value.replace("'", "''") + "'"
    def insert(table, **values):
        return 'INSERT INTO ' + table + '(' + ','.join('"'+k+'"' for k in values) + ') VALUES(' + \
               ','.join(literal(v) for v in values.values()) + ');'
    try:
        for hub, schema in zip((True, False), schemas):
            # First compile the actual proof against the governed migrated schema.
            for statement in (a['owner_sql'](n, p['pairs'], hub), n['points_sql'](p['pairs'], hub),
                              n['points_sql'](p['pairs'], hub, historical_aliases=True),
                              a['aliases_sql'](n, p['pairs']),
                              n['delivered_report_sql'](p['pairs'], lock=True)):
                sql('BEGIN; ' + statement + '; ROLLBACK;')
            setup = f'CREATE SCHEMA {schema}; SET search_path={schema},public;' + ''.join(
                f'CREATE TABLE {table} AS SELECT * FROM public.{table} WITH NO DATA;' for table in tables)
            scope = dict(executionId=job, epochId=n['N']['CURRENT'], generationId=n['GENERATION'])
            envelope = dict(contentSignature=p['assignment'], scope=scope, solverId=n['N']['SOLVER'], promiseId=job)
            request = dict(remoteSolver=True, upstreamBaseUrl='https://hub.invalid/api/sync/v1', syncPromiseId=job,
                           remoteProgressiveExecution=envelope)
            setup += insert('sim_jobs', id=job, engine_job_id=job, status='cancelled', engine_state='cancelled',
                completed_cases=2, campaign_id=n['N']['CAMPAIGN'], request_payload=request,
                finishedAt='2026-12-18T00:00:00Z', ingestedAt='2026-12-18T00:00:00Z')
            setup += insert('sim_campaigns', id=n['N']['CAMPAIGN'])
            promise = dict(id=job, registered_solver_id=n['N']['SOLVER'],
                status='cancelled' if hub else 'expired', expiresAt='2026-12-18T00:00:00Z',
                source_base_url='https://hub.invalid/api/sync/v1', source_instance_id='isolated-fixture')
            promise['cancelledAt' if hub else 'expiredAt'] = '2026-12-18T00:00:00Z'
            setup += insert('sync_sweep_promises', **promise)
            setup += insert('registered_remote_solvers', id=n['N']['SOLVER'], instance_id='isolated-fixture')
            setup += insert('sync_api_settings', id=1, remote_solver_registered_id=n['N']['SOLVER'], upstream_base_url='https://hub.invalid/api/sync/v1')
            setup += insert('calculation_epochs', id=n['N']['CURRENT'], current=True)
            setup += insert('progressive_generations', id=n['GENERATION'], epoch_id=n['N']['CURRENT'],
                campaign_id=n['N']['CAMPAIGN'], status='active', benchmark_only=False)
            setup += insert('progressive_remote_dispatches', sim_job_id=job, promise_id=job,
                solver_id=n['N']['SOLVER'], content_signature=p['assignment'], envelope=envelope)
            setup += insert('progressive_worker_submission_intents', sim_job_id=job, assignment_signature=p['assignment'])
            for point, local in zip(p['hub'][3], p['worker'][3]):
                raw, seq = point['alias'], point['seq']
                aid, rid = (point['id'], point['result']) if hub else (point['remote'], point['rid'])
                setup += insert('results', id=rid, sim_job_id=job, engine_job_id=job, status='failed',
                    aoa_deg=point['alpha'], engine_case_slug=point['case'])
                setup += insert('result_attempts', id=aid, result_id=rid, sim_job_id=job, engine_job_id=job,
                    status='failed', valid_for_polar=False, converged=False, method_key=point['method'],
                    aoa_deg=point['alpha'], engine_case_slug=point['case'], evidence_payload={})
                for report_seq in (seq, raw['sequence']):
                    if report_seq == 2 and point['alpha'] == 2: continue  # already present from the first point
                    setup += insert('progressive_remote_reports', sim_job_id=job, sequence=report_seq,
                                    content_signature=raw['report_signature'], report={})
                    setup += insert('progressive_remote_report_inventories', sim_job_id=job, sequence=report_seq,
                                    report_content_signature=raw['report_signature'])
                setup += insert('progressive_remote_report_sources', sim_job_id=job, sequence=raw['sequence'],
                    point_content_signature=point['point'], case_slug=point['case'], aoa_deg=point['alpha'])
                if hub:
                    setup += insert('progressive_historical_raw_archives', **raw)
                    setup += insert('progressive_remote_evidence_receipts', sim_job_id=job, sequence=seq,
                        point_content_signature=point['point'], result_attempt_id=aid,
                        remote_result_id=point['rid'], remote_result_attempt_id=point['remote'])
                    setup += insert('sync_brokered_evidence_uploads', id=point['upload'], engine_job_id=job,
                        canonical_result_attempt_id=aid, canonical_result_id=rid, canonical_artifact_id=point['artifact'],
                        promise_id=job, solver_id=n['N']['SOLVER'], source_instance_id=raw['source_instance_id'],
                        remote_result_id=point['rid'], remote_result_attempt_id=point['remote'], engine_case_slug=point['case'],
                        aoa_deg=point['alpha'], state='bound', bound_at=raw['verified_at'], verified_at=raw['verified_at'],
                        bucket=point['bucket'], object_key=point['key'], generation=point['generation'], crc32c=point['crc'],
                        stored_sha256=point['sha'], stored_byte_size=point['size'], tar_sha256=point['tarSha'], tar_byte_size=point['tarSize'],
                        manifest_sha256=point['manifest'], manifest_byte_size=point['manifestSize'], bundled_file_count=point['members'], zstd_level=raw['zstd_level'])
                    setup += insert('solver_evidence_artifacts', id=point['artifact'], sim_job_id=job, engine_job_id=job,
                                    result_id=rid, result_attempt_id=aid)
                    setup += insert('solver_evidence_blobs', id=point['archive'], backend='gcs', compression='zstd',
                        bucket=point['bucket'], object_key=point['key'], generation=point['generation'], crc32c=point['crc'],
                        sha256=point['sha'], byte_size=point['size'], uncompressed_tar_sha256=point['tarSha'],
                        uncompressed_tar_byte_size=point['tarSize'], verifiedAt=raw['verified_at'])
                    setup += insert('solver_evidence_archives', id=point['archive'], result_attempt_id=aid,
                                    source_artifact_id=point['artifact'], blob_id=point['archive'], state='current')
                else:
                    setup += insert('progressive_worker_reports', sim_job_id=job, sequence=seq,
                        assignment_signature=p['assignment'], content_signature=raw['report_signature'],
                        stopped_engine_job_id=job if seq == 3 else None, acknowledged_at=raw['verified_at'])
                    setup += insert('progressive_worker_evidence_receipts', sim_job_id=job, sequence=seq, content_signature=raw['report_signature'])
                    setup += insert('progressive_worker_evidence_attempts', sim_job_id=job, sequence=seq,
                                    result_attempt_id=aid, point_content_signature=point['point'])
                    setup += insert('progressive_worker_hub_receipts', sim_job_id=job, sequence=seq, result_attempt_id=aid,
                        point_content_signature=point['point'], receipt={'resultAttemptId':point['id']}, delivered_at=raw['verified_at'])
                    setup += insert('progressive_worker_archive_receipts', sim_job_id=job, point_content_signature=point['point'],
                        brokered_upload_id=point['upload'], receipt=dict(receipt=local['receipt'], receiptHmac=local['hmac']), received_at=raw['verified_at'])
                    setup += insert('progressive_worker_archive_reclaims', sim_job_id=job, point_content_signature=point['point'], completed_at=raw['verified_at'])
            sql(setup)
            # Restore every local referenced-key relationship, including the
            # nondeferrable composite edges inspected by the production fence.
            quoted_tables = ','.join(literal(t) for t in tables)
            uniqueness = sql(f'''SELECT c.relname,string_agg(quote_ident(a.attname),',' ORDER BY k.ord)
              FROM pg_constraint q JOIN pg_class c ON c.oid=q.conrelid
              CROSS JOIN LATERAL unnest(q.conkey) WITH ORDINALITY k(num,ord)
              JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=k.num
              WHERE q.contype IN ('p','u') AND c.relnamespace='public'::regnamespace
                AND c.relname IN ({quoted_tables}) GROUP BY c.relname,q.oid''')
            statements = []
            for line in uniqueness.splitlines():
                table, columns = line.split('|')
                statements.append(f'ALTER TABLE {schema}.{table} ADD UNIQUE({columns})')
            sql(';'.join(statements))
            edges = sql(f'''SELECT child.relname,parent.relname,
                (SELECT string_agg(quote_ident(a.attname),',' ORDER BY k.ord) FROM unnest(q.conkey) WITH ORDINALITY k(num,ord)
                 JOIN pg_attribute a ON a.attrelid=child.oid AND a.attnum=k.num),
                (SELECT string_agg(quote_ident(a.attname),',' ORDER BY k.ord) FROM unnest(q.confkey) WITH ORDINALITY k(num,ord)
                 JOIN pg_attribute a ON a.attrelid=parent.oid AND a.attnum=k.num)
              FROM pg_constraint q JOIN pg_class child ON child.oid=q.conrelid JOIN pg_class parent ON parent.oid=q.confrelid
              WHERE q.contype='f' AND child.relnamespace='public'::regnamespace AND child.relname IN ({quoted_tables})
                AND parent.relnamespace='public'::regnamespace AND parent.relname IN ({quoted_tables})''')
            statements = []
            for line in edges.splitlines():
                child, parent, keys, targets = line.split('|')
                statements.append(f'ALTER TABLE {schema}.{child} ADD FOREIGN KEY({keys}) REFERENCES {schema}.{parent}({targets})')
            sql(';'.join(statements))
        @contextlib.contextmanager
        def database(hub):
            with historical_database_session() as query:
                query('ROLLBACK')
                query(f'SET search_path={schemas[0 if hub else 1]},public')
                yield query
        yield dict(**p, database=database, schemas=schemas, sql=sql)
    finally:
        for schema in schemas:
            sql(f'DROP SCHEMA IF EXISTS {schema} CASCADE')


@pytest.mark.parametrize('grant', ['valid','expired','missing','delayed'])
def test_cancelled_historical_aliases_preview_then_remove(cancelled_discard_alias_database, monkeypatch, capsys, grant):
    import time
    p = cancelled_discard_alias_database
    n, a, job = p['n'], p['a'], p['job']
    with p['database'](True) as query:
        hub, held = a['read_only'](n, query, p['pairs'], True)
        assert not held and len(hub[job][3]) == 2
        assert n['snapshot'](query, p['pairs'], True)[0] == {}  # default remains closed
    with p['database'](False) as query:
        worker, held = a['read_only'](n, query, p['pairs'], False)
        assert not held
    monkeypatch.setitem(n, 'database', p['database'])
    monkeypatch.setitem(n, 'check_volume', lambda: None)
    monkeypatch.setitem(n, 'VOLUME', p['root'].parents[1])
    monkeypatch.setitem(n['N'], 'in_use', lambda _: set())
    cloud = {job:dict(checked=2, bytes=sum(point['size'] for point in hub[job][3]), preservation=p['preservation'])}
    a['remote'](n, p['h'], p['pairs'][0], hub, cloud, None, 'a'*64)
    preview = json.loads(capsys.readouterr().out)['result']['ok'][job][0]
    assert p['root'].exists() and not (p['root'] / '.publication.lock').exists()
    with contextlib.ExitStack() as held_hub:
        def reply(_stream, _deadline):
            active = held_hub.enter_context(a['final_gate'](n, p['h'], held_hub.enter_context(p['database'](True)),
                                                         p['pairs'][0], True, hub, preservation=p['preservation']))
            assert active.deadline > __import__('time').monotonic()
            age = active.deadline - time.monotonic()
            if grant == 'expired': age = 0
            if grant == 'delayed':
                age = 0.01
                time.sleep(0.02)
            response = dict(job=job, plan=preview, authorized=True, maxAgeSeconds=age)
            if grant == 'missing': response.pop('maxAgeSeconds')
            return response
        monkeypatch.setitem(p['h']['read_line'].__globals__, 'read_line', reply)
        if grant == 'valid':
            a['remote'](n, p['h']['read_line'].__globals__, p['pairs'][0], hub, cloud, {job:preview}, 'a'*64)
        else:
            with pytest.raises(ValueError, match='hub (gate missing|grant expired)'):
                a['remote'](n, p['h']['read_line'].__globals__, p['pairs'][0], hub, cloud, {job:preview}, 'a'*64)
            assert p['root'].exists() and not (p['root'] / '.publication.lock').exists()
            return
    responses = [json.loads(row) for row in capsys.readouterr().out.splitlines()]
    assert responses[0]['op'] == 'commit' and responses[-1]['result']['ok'][job][0] == preview
    assert not p['root'].exists() and (p['sub'] / '.submission-cancelled.json').exists()
    assert not (p['sub'] / n['JOURNAL']).exists()
    with p['database'](False) as query:
        assert query(f"SELECT strip_report#>>'{{workerRetirement,plan}}' FROM sim_jobs WHERE id='{job}'") == [preview]
        assert query('SELECT count(*) FROM result_attempts') == ['2']
    with p['database'](True) as query:
        assert query('SELECT count(*) FROM progressive_historical_raw_archives') == ['2']


def test_cancelled_historical_aliases_allow_ordered_verification_events(cancelled_discard_alias_database):
    p = cancelled_discard_alias_database
    schema, job = p['schemas'][0], p['job']
    p['sql'](f'''SET search_path={schema},public;
      UPDATE progressive_historical_raw_archives
        SET verified_at='2026-11-23T00:00:00Z' WHERE sim_job_id='{job}';
      UPDATE sync_brokered_evidence_uploads
        SET verified_at='2026-12-18T00:00:00Z' WHERE engine_job_id='{job}';''')
    with p['database'](True) as query:
        ready, held = p['a']['read_only'](p['n'], query, p['pairs'], True)
    assert not held and job in ready
    assert len(ready[job][3]) == ready[job][1] == 2
    assert all(point['alias'] is not None for point in ready[job][3])


def test_cancelled_historical_aliases_allow_exhaustive_mixed_custody(cancelled_discard_alias_database):
    p = cancelled_discard_alias_database
    schema, job = p['schemas'][0], p['job']
    # One point remains covered by the historical alias set; the other is
    # covered by its ordinary bound archive and must still be fully inventoried.
    p['sql'](f'''SET search_path={schema},public;
      DELETE FROM progressive_historical_raw_archives
        WHERE sim_job_id='{job}' AND sequence=1;''')
    with p['database'](True) as query:
        ready, held = p['a']['read_only'](p['n'], query, p['pairs'], True)
    assert not held and job in ready
    points = ready[job][3]
    assert len(points) == ready[job][1] == 2
    assert sum(point['alias'] is not None for point in points) == 1
    assert sum(point['alias'] is None for point in points) == 1


@pytest.mark.parametrize('field,value', [
    ('sim_job_id','00000000-0000-0000-0000-000000000001'),
    ('solver_id','00000000-0000-0000-0000-000000000001'), ('source_instance_id','foreign'),
    ('promise_id','00000000-0000-0000-0000-000000000001'), ('point_content_signature','f'*64),
    ('generation','1'), ('crc32c','BBBBBB=='), ('zstd_level',9), ('stored_sha256','f'*64),
    ('stored_bytes',1), ('tar_sha256','f'*64), ('tar_bytes',1), ('manifest_sha256','f'*64),
    ('manifest_bytes',1), ('bundled_file_count',1), ('bucket','foreign'), ('object_key','foreign'),
    ('verified_at','2026-12-18T00:01:00Z'), ('sequence',4), ('assignment_signature','f'*64),
])
def test_cancelled_historical_aliases_refuse_each_identity(cancelled_discard_alias_database, field, value):
    p = cancelled_discard_alias_database
    # Incident copies are intentionally mutable; public historical rows retain
    # their unchanged immutable trigger. A failed FK also safely rejects drift.
    if field == 'sequence':
        point = p['hub'][3][0]
        p['sql'](f'''SET search_path={p['schemas'][0]},public;
          INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature) VALUES('{p['job']}',4,'{'c'*64}');
          INSERT INTO progressive_remote_report_inventories(sim_job_id,sequence,report_content_signature)
            VALUES('{p['job']}',4,'{'c'*64}');
          INSERT INTO progressive_remote_report_sources(sim_job_id,sequence,point_content_signature)
            VALUES('{p['job']}',4,'{point['point']}');''')
    try:
        p['sql'](f'''UPDATE {p['schemas'][0]}.progressive_historical_raw_archives SET {field}=
          {str(value) if type(value) is int else "'"+value+"'"} WHERE sequence=1''')
    except ValueError:
        return
    with p['database'](True) as query:
        ready, held = p['a']['read_only'](p['n'], query, p['pairs'], True)
        assert not ready and p['job'] in held
    assert p['root'].exists()


@pytest.mark.parametrize('fault', ['truncated','unpacked','extra','missing','media','publication','gate','changed'])
def test_cancelled_historical_aliases_keep_every_byte_on_unproved_source(cancelled_discard_alias_job, fault):
    import time
    p = cancelled_discard_alias_job
    plan = p['invoke']()
    folder = p['root'] / 'cases/c1/a0/evidence'
    bundle = folder / 'engine_evidence.tar.zst'
    if fault == 'truncated': bundle.write_bytes(bundle.read_bytes()[:-12])
    elif fault == 'unpacked': (folder / 'time_directories/1/U').write_bytes(b'tampered')
    elif fault == 'extra': _write(folder / 'openfoam/unknown', b'extra')
    elif fault == 'missing': (folder / 'time_directories/1/U').unlink()
    elif fault == 'media': _write(p['root'] / 'cases/c1/frame.png', b'not archived')
    elif fault == 'publication': _write(p['root'] / '.publication.lock', b'')
    def guard(_):
        if fault == 'changed': _write(p['root'] / 'unaccounted', b'late')
        return time.monotonic() + 5
    with pytest.raises((ValueError, FileNotFoundError)):
        p['invoke'](plan['plan'], None if fault == 'gate' else guard)
    assert bundle.exists() and p['root'].exists() and not (p['sub'] / p['n']['STAGE']).exists()


def _cancelled_alias_reclaimed_folders(p):
    """Use the same signed sources through ordinary delivered retirement."""
    n = p['n']
    points = n['compare'](p['job'], json.loads(n['encode'](p['hub'])), p['worker'])
    for point in points.values():
        folder = p['root'] / 'cases' / point['case'] / 'a0/evidence'
        for name in ('openfoam', 'time_directories'):
            shutil.rmtree(folder / name)
        (folder / 'engine_evidence.tar.zst').unlink()
        auth = dict(jobId=p['job'], caseSlug=point['case'], evidenceBase='a0/evidence',
                    receiptHmac=point['hmac'], receipt=point['receipt'])
        _write_json(folder / 'brokered_hub_binding.database.json', dict(state='hub_progressive_custody', authorization=auth))
        intent = dict(kind='brokered-local-evidence-reclaim-intent', authorization=auth,
                      paths=[dict(name='engine_evidence.tar.zst', byteSize=point['size'])], plannedBytes=point['size'])
        _write_json(folder / 'brokered_local_reclaim.intent.json', intent)
        _write_json(folder / 'brokered_local_reclaim.json', dict(authorization=auth, state='complete',
                    intentSha256=n['digest'](intent), deletedPaths=['engine_evidence.tar.zst'], bytesDeleted=point['size']))
    return points


@pytest.mark.parametrize('mode', ['alias', 'delivered'])
@pytest.mark.parametrize('fault', ['new-history', 'new-rank', 'new-json', 'new-mesh', 'changed-log',
                                  'coefficient', 'polar', 'header', 'history', 'continuation'])
def test_cancelled_historical_aliases_preserve_unique_sources_before_preview(cancelled_discard_alias_job, mode, fault):
    p = cancelled_discard_alias_job
    points = _cancelled_alias_reclaimed_folders(p) if mode == 'delivered' else None
    root = p['root']
    if fault == 'new-history': _write(root / 'cases/c1/transient_a0/postProcessing/unique/coefficient.dat', b'unpublished history')
    elif fault == 'new-rank': _write(root / 'cases/c1/processor17/3/U', b'unpublished rank field')
    elif fault == 'new-json': _write_json(root / 'cases/c1/unreported.json', {'scientific': [3, 5]})
    elif fault == 'new-mesh': _write(root / 'meshes/shared/constant/polyMesh/newFaces', b'unpublished mesh')
    elif fault == 'changed-log': _write(root / 'cases/c1/transient_a0/log.pimpleFoam', b'new solver history')
    elif fault == 'continuation':
        case = 'c1'
        _write_json(root / 'continuation-metadata' / (hashlib.sha256(case.encode()).hexdigest() + '.json'),
                    dict(schema_version=1, case_slug=case, job_id=p['job'], engine=None, requested_engine=None,
                         polars=[dict(p['result']['polars'][0], new_history=[1, 2, 3])]))
    else:
        value = json.loads((root / 'result.json').read_text())
        if fault == 'coefficient': value['polars'][0]['attempts'][0]['cl'] = 0.71
        elif fault == 'polar': value['polars'][0]['reynolds'] = 1234567
        elif fault == 'header': value['unreported_history'] = [1, 2, 3]
        elif fault == 'history': value['polars'][0]['attempts'][0]['force_history'] = {'cl': [0.71]}
        if fault == 'history':
            p['hub'][3][0]['history'] = {'preserved': 'original history'}
            if points is not None: points[('c1', 1)]['history'] = p['hub'][3][0]['history']
        # Keep the redundant collection consistent so the full retained source,
        # rather than the older points/attempts shape guard, rejects the delta.
        value['polars'][0]['points'] = value['polars'][0]['attempts']
        _write_json(root / 'result.json', value)
    before = _retention_snapshot(root)
    with pytest.raises(ValueError):
        if mode == 'alias': p['invoke']()
        else:
            p['n']['retire'](root.parents[1], p['job'], 'cancelled', points, 'f'*64, set(), lambda: True,
                             False, None, preservation=p['preservation'])
    assert _retention_snapshot(root) == before
    assert not (root / '.publication.lock').exists() and not (p['sub'] / p['n']['JOURNAL']).exists()
    assert not (p['sub'] / p['n']['STAGE']).exists()


@pytest.mark.parametrize('mode', ['alias', 'delivered'])
def test_cancelled_historical_aliases_exact_nested_history_and_control_roundtrip(cancelled_discard_alias_job, mode):
    import time
    p = cancelled_discard_alias_job
    result = json.loads((p['root'] / 'result.json').read_text())
    result['polars'][0]['attempts'][0]['force_history'] = dict(
        t=[0, 1], cl=[0.4, 0.5], cd=[0.03, 0.04], cm=[0, 0], samples=2)
    result['polars'][0]['points'] = result['polars'][0]['attempts']
    _write_json(p['root'] / 'result.json', result)
    preservation = p['retained'](result)
    p['hub'][3][0]['history'] = {'preserved': 'original full history'}
    case = 'c1'
    sidecar = dict(schema_version=1, case_slug=case, job_id=p['job'], engine=result.get('engine'),
                   requested_engine=result.get('requested_engine'), polars=[result['polars'][0]])
    _write_json(p['root'] / 'continuation-metadata' / (hashlib.sha256(case.encode()).hexdigest() + '.json'), sidecar)
    _write_json(p['root'] / 'runtime.json', {'job_id': p['job'], 'active_pids': []})
    points = (_cancelled_alias_reclaimed_folders(p) if mode == 'delivered' else
              p['n']['compare'](p['job'], json.loads(p['n']['encode'](p['hub'])), p['worker']))
    def invoke(plan=None):
        return p['n']['retire'](p['root'].parents[1], p['job'], 'cancelled', points, 'f'*64, set(), lambda: True,
            plan is not None, plan, preservation=preservation,
            **(dict(alias_mode=p['a'], final_guard=lambda _: time.monotonic()+5) if mode == 'alias' else {}))
    preview = invoke()
    assert preview['preservedReport']['member'] == preservation['pin']['member']
    assert invoke(preview['plan']) == preview
    assert not p['root'].exists() and (p['sub'] / '.submission-cancelled.json').exists()


def test_cancelled_historical_aliases_preservation_keeps_exact_json_numbers(cancelled_discard_alias_job):
    from decimal import Decimal
    n = cancelled_discard_alias_job['n']
    original = n['preservation_json']('{"nested":{"history":[9007199254740993,1e-500]}}')
    rounded = n['preservation_json']('{"nested":{"history":[9007199254740992,0]}}')
    assert original['nested']['history'] == [Decimal('9007199254740993'), Decimal('1e-500')]
    assert not n['same_json'](original, rounded)
    for text in ('{"x":1,"x":2}', '{"x":{"y":1,"y":2}}', '{"x":NaN}'):
        with pytest.raises(ValueError): n['preservation_json'](text)


def test_cancelled_historical_aliases_preservation_requires_full_bound_cloud_source(cancelled_discard_alias_job):
    import copy
    p, job = cancelled_discard_alias_job, cancelled_discard_alias_job['job']
    n = p['n']
    assert n['preserved_delivered_result'](job, 'cancelled', 2, p['preservation'])
    for fault in ('missing', 'receipt', 'scope', 'original', 'body'):
        value = copy.deepcopy(p['preservation'])
        if fault == 'missing': value = None
        elif fault == 'receipt': value['cloud']['receipts'][0]['member'] = '0'*64
        elif fault == 'scope': value['pin']['assignmentSignature'] = '0'*64
        elif fault == 'original': value['cloud']['reports'][0] = json.loads(value['cloud']['reports'][0]['originalText'])
        elif fault == 'body': value['cloud']['reports'][0]['originalText'] += ' '
        with pytest.raises(ValueError): n['preserved_delivered_result'](job, 'cancelled', 2, value)
    sql = n['delivered_report_sql'](p['pairs'], lock=True)
    assert 'resolve_progressive_report' not in sql and 'FOR SHARE OF j,latest,b,m NOWAIT' in sql


def test_cancelled_historical_aliases_preservation_rechecks_source_before_unlink(
    cancelled_discard_alias_database, monkeypatch,
):
    import copy
    p = cancelled_discard_alias_database
    with p['database'](True) as query:
        pinned, held = p['a']['read_only'](p['n'], query, p['pairs'], True)
        assert not held
        changed = copy.deepcopy(p['preservation']['pin'])
        changed['archiveIdentity']['storedSha256'] = '0'*64
        monkeypatch.setitem(p['n'], 'delivered_report_pins', lambda *args, **kwargs: {p['job']: changed})
        before = _retention_snapshot(p['root'])
        with pytest.raises(ValueError, match='preserved report changed'):
            with p['a']['final_gate'](p['n'], p['h'], query, p['pairs'][0], True, pinned,
                                    preservation=p['preservation']):
                pytest.fail('changed preservation admitted to the removal gate')
    assert _retention_snapshot(p['root']) == before
    assert not (p['sub'] / p['n']['JOURNAL']).exists()


def _cancelled_alias_refresh_native(p):
    from airfoilfoam.evidence_store import create_tar_zst
    root = p['root']
    folder = root / 'cases/c1/a0/evidence'
    manifest_path = folder / 'evidence_manifest.json'
    manifest = json.loads(manifest_path.read_text())
    current = {row['path']: row for row in manifest['files']}
    raw = manifest_path.read_bytes()
    (folder / 'engine_evidence.tar.zst').unlink()
    record = create_tar_zst(folder, folder / 'engine_evidence.tar.zst', level=10)
    point = p['hub'][3][0]
    point.update(sha=record.stored_sha256, size=record.stored_size, tarSha=record.tar_sha256, tarSize=record.tar_size,
                 manifest=hashlib.sha256(raw).hexdigest(), manifestSize=len(raw), members=len(current))
    point['alias'].update(stored_sha256=point['sha'], stored_bytes=point['size'], tar_sha256=point['tarSha'],
        tar_bytes=point['tarSize'], manifest_sha256=point['manifest'], manifest_bytes=point['manifestSize'],
        bundled_file_count=point['members'])
    remote = p['worker'][3][0]['receipt']['remote']
    remote.update(storedSha256=point['sha'], storedByteSize=point['size'], tarSha256=point['tarSha'],
        tarByteSize=point['tarSize'], manifestSha256=point['manifest'], manifestByteSize=point['manifestSize'],
        bundledFileCount=point['members'])
    attempt = p['result']['polars'][0]['attempts'][0]
    artifacts = [dict(kind='manifest', path='a0/evidence/evidence_manifest.json', sha256=point['manifest'], byte_size=point['manifestSize']),
                 dict(kind='engine_bundle', path='a0/evidence/engine_evidence.tar.zst', sha256=point['sha'], byte_size=point['size'])]
    artifacts.extend(dict(kind='field_data', path='a0/evidence/' + name, sha256=row['sha256'], byte_size=row['byteSize'])
                     for name, row in current.items())
    attempt['evidence_artifacts'] = artifacts
    p['result']['polars'][0]['points'] = p['result']['polars'][0]['attempts']
    _write_json(root / 'result.json', p['result'])
    fresh = p['retained'](p['result'])
    p['preservation'].clear(); p['preservation'].update(fresh)


def _cancelled_alias_standard_openfoam(p):
    """Native archive members and the actual standard live aliases they protect."""
    root, n = p['root'], p['n']
    case = root / 'cases/c1'
    post, folder = case / 'transient_a0', case / 'a0/evidence'
    recipe = root / 'meshes/c1' / ('recipe-' + '7'*64)
    (case / 'constant').mkdir(exist_ok=True)
    recipe.mkdir(parents=True)
    (case / 'constant/polyMesh').symlink_to(
        '/data/airfoilfoam/jobs/' + p['job'] + '/' + recipe.relative_to(root).as_posix() + '/constant/polyMesh')
    members = {}
    def archived(member, body, *live):
        members[member] = body
        _write(folder / member, body)
        for path in live:
            _write(path, body)
    archived('openfoam/constant/polyMesh/faces', b'retained original mesh\n', recipe / 'constant/polyMesh/faces')
    for name in ('boundary', 'points', 'owner', 'neighbour', 'cellZones', 'faceZones', 'pointZones'):
        archived('openfoam/constant/polyMesh/' + name, ('native mesh ' + name).encode(), recipe / 'constant/polyMesh' / name)
    mesh_members = {
        'manifest.json': b'{"schemaVersion":1,"status":"verified"}\n',
        'manifest.sha256': b'fixture native mesh manifest checksum\n',
        'mesh-qa-verified.json': b'{"schemaVersion":1,"negativeVolume":false}\n',
        'logs/log.blockMesh': b'original mesher log\n', 'logs/log.checkMesh': b'original mesh QA log\n',
        'system/blockMeshDict': b'original mesher dictionary\n',
    }
    for tail, body in mesh_members.items():
        archived('openfoam/mesh_evidence/' + tail, body, case / 'mesh-evidence' / tail,
                 post / 'mesh-evidence' / tail, recipe / 'mesh-evidence' / tail)
        if tail.startswith('logs/'): _write(recipe / Path(tail).name, body)
        elif tail.startswith('system/'): _write(recipe / tail, body)
        elif tail == 'mesh-qa-verified.json': _write(recipe / tail, body)
    pipeline._write_minimal_controldict(recipe)
    dictionaries = {'decomposeParDict': b'numberOfSubdomains 2;\nmethod scotch;\n',
                    'controlDict': b'preserved solver control dictionary\n',
                    'fvSolution': b'preserved numerical tolerances\n', 'fvSchemes': b'preserved numerical schemes\n'}
    for name, body in dictionaries.items():
        archived('openfoam/transient/system/' + name, body, post / 'system' / name)
        archived('openfoam/system/' + name, body, case / 'system' / name)
    init = 'attempt-' + '3'*32
    for tail in ('original/0/T', 'original/constant/thermophysicalProperties', 'U.potential',
                 'U.applied', 'log.potentialFoam', 'system/fvSolution', 'pressure-initialization.json'):
        archived('openfoam/pressure_initialization/' + post.name + '/' + init + '/' + tail,
                 ('preserved initializer ' + tail).encode(), post / 'pressure_initialization' / init / tail)
    archived('openfoam/logs/' + post.name + '/pressure-initialization.json', b'{"state":"completed"}\n',
             post / 'pressure-initialization.json')
    addressing = ('boundary', 'faces', 'points', 'owner', 'neighbour', 'pointProcAddressing',
                  'faceProcAddressing', 'cellProcAddressing', 'boundaryProcAddressing')
    def field(name, time):
        return (f'FoamFile\n{{\nformat ascii;\nclass {n["OPENFOAM_WORKING_FIELDS"][name]};\n'
                f'location "{time}";\nobject {name};\n}}\ninternalField uniform 0;\n').encode()
    archived('openfoam/pressure_initialization/' + post.name + '/' + init + '/U.freestream',
             field('U', '0'), post / 'pressure_initialization' / init / 'U.freestream')
    archived('openfoam/pressure_initialization/' + post.name + '/' + init + '/original/0/p',
             field('p', '0'), post / 'pressure_initialization' / init / 'original/0/p')
    for rank in (0, 1):
        rank_root = post / f'processor{rank}'
        for name in addressing:
            archived(f'openfoam/transient/processor{rank}/constant/polyMesh/{name}',
                     f'native rank {rank} {name}'.encode(), rank_root / 'constant/polyMesh' / name)
        for time in ('0', '0.5'):
            for name in ('U', 'p'):
                archived(f'openfoam/transient/processor{rank}/{time}/{name}', field(name, time), rank_root / time / name)
            archived(f'openfoam/transient/processor{rank}/{time}/uniform/time', b'preserved uniform time state\n',
                     rank_root / time / 'uniform/time', post / time / 'uniform/time')
    for time in ('0', '0.5'):
        for name in ('U', 'p'):
            _write(post / time / name, field(name, time))
    for name in ('U', 'p'):
        _write(case / '0' / name, field(name, '0'))
    pipeline.write_march_budget_marker(post, 2, 60, 1000)
    manifest_path = folder / 'evidence_manifest.json'
    manifest = json.loads(manifest_path.read_text())
    current = {row['path']: row for row in manifest['files']}
    for name, body in members.items():
        current[name] = dict(path=name, byteSize=len(body), sha256=hashlib.sha256(body).hexdigest())
    manifest['files'] = list(current.values())
    _write_json(manifest_path, manifest)
    _cancelled_alias_refresh_native(p)
    return dict(case=case, post=post, recipe=recipe, folder=folder)


@pytest.mark.parametrize('mode', ['alias', 'delivered'])
def test_cancelled_historical_aliases_standard_openfoam_roundtrip(cancelled_discard_alias_job, mode):
    import time
    p = cancelled_discard_alias_job
    paths = _cancelled_alias_standard_openfoam(p)
    points = (_cancelled_alias_reclaimed_folders(p) if mode == 'delivered' else
              p['n']['compare'](p['job'], json.loads(p['n']['encode'](p['hub'])), p['worker']))
    assert paths['recipe'].name.startswith('recipe-')
    def invoke(plan=None):
        return p['n']['retire'](p['root'].parents[1], p['job'], 'cancelled', points, 'f'*64, set(), lambda: True,
            plan is not None, plan, preservation=p['preservation'],
            **(dict(alias_mode=p['a'], final_guard=lambda _: time.monotonic()+5) if mode == 'alias' else {}))
    preview = invoke()
    assert invoke(preview['plan']) == preview and not p['root'].exists()


@pytest.mark.parametrize('fault', ['mesh', 'mesh-log', 'mesh-dictionary', 'solver-dictionary', 'initializer',
    'bootstrap', 'bootstrap-extra', 'watchdog-extra', 'late-field', 'unknown-field', 'wrong-field-header',
    'missing-rank-proof', 'missing-addressing-proof', 'shared-restart', 'foreign-mesh-link', 'unknown-path'])
@pytest.mark.parametrize('mode', ['alias', 'delivered'])
def test_cancelled_historical_aliases_standard_openfoam_refuses_unproved_sources(
    cancelled_discard_alias_job, fault, mode,
):
    p = cancelled_discard_alias_job
    paths = _cancelled_alias_standard_openfoam(p)
    post, recipe, folder = paths['post'], paths['recipe'], paths['folder']
    if fault == 'mesh': _write(recipe / 'constant/polyMesh/faces', b'unpreserved new mesh')
    elif fault == 'mesh-log': _write(recipe / 'log.blockMesh', b'unpreserved new log')
    elif fault == 'mesh-dictionary': _write(recipe / 'system/blockMeshDict', b'unpreserved new mesher settings')
    elif fault == 'solver-dictionary': _write(post / 'system/fvSolution', b'unpreserved numerical settings')
    elif fault == 'initializer': _write(next((post / 'pressure_initialization').glob('*/U.potential')), b'unpreserved initializer')
    elif fault in ('bootstrap', 'bootstrap-extra'):
        with (recipe / 'system/controlDict').open('ab') as stream: stream.write(b'\nunknown 1;\n')
    elif fault == 'watchdog-extra': _write_json(post / 'march_budget.json', dict(end_t=2, budget_s=60, wall_start=1000, science=[1]))
    elif fault == 'late-field': _write(post / '4/U', (post / '0.5/U').read_bytes())
    elif fault == 'unknown-field': _write(post / '0.5/newScientificField', b'unpreserved field')
    elif fault == 'wrong-field-header': _write(post / '0.5/U', b'FoamFile { object private; class dictionary; format ascii; }')
    elif fault in ('missing-rank-proof', 'missing-addressing-proof'):
        # A manifest-authenticated but incomplete partition set must not protect
        # an unarchived reconstruction. Keep its missing raw member absent too.
        target = ('openfoam/transient/processor1/0.5/U' if fault == 'missing-rank-proof' else
                  'openfoam/transient/processor1/constant/polyMesh/cellProcAddressing')
        manifest_path = folder / 'evidence_manifest.json'
        manifest = json.loads(manifest_path.read_text())
        manifest['files'] = [row for row in manifest['files'] if row['path'] != target]
        _write_json(manifest_path, manifest)
        (folder / target).unlink()
        (post / Path(*Path(target).parts[2:])).unlink()
        _cancelled_alias_refresh_native(p)
    elif fault == 'shared-restart': os.link(post / '0.5/U', p['root'].parent / 'another-restart-U')
    elif fault == 'foreign-mesh-link':
        link = paths['case'] / 'constant/polyMesh'
        link.unlink(); link.symlink_to(p['root'].parent / 'another-job/constant/polyMesh')
    elif fault == 'unknown-path': _write(post / 'unknown/system/controlDict', b'unreported dictionary')
    points = _cancelled_alias_reclaimed_folders(p) if mode == 'delivered' else None
    before = _retention_snapshot(p['root'])
    with pytest.raises((ValueError, FileNotFoundError)):
        if mode == 'alias': p['invoke']()
        else:
            p['n']['retire'](p['root'].parents[1], p['job'], 'cancelled', points, 'f'*64, set(), lambda: True,
                            False, None, preservation=p['preservation'])
    assert _retention_snapshot(p['root']) == before
    assert not (p['sub'] / p['n']['JOURNAL']).exists() and not (p['sub'] / p['n']['STAGE']).exists()


def _cancelled_alias_generated_inputs(p, monkeypatch, family='rhoPimpleFoam'):
    from types import SimpleNamespace
    import subprocess
    import sys
    from airfoilfoam.meshing import get_mesher
    from airfoilfoam.models import PolarRequest
    from airfoilfoam.openfoam.dialects import OPENCFD_2606
    from airfoilfoam.openfoam.execution import configure_flow_execution
    from airfoilfoam.thermodynamics import GasThermodynamics, ThermodynamicState

    paths = _cancelled_alias_standard_openfoam(p)
    gas = GasThermodynamics(gas_constant=287.05, heat_capacity_cp=1005, transport_model='constant',
        reference_dynamic_viscosity=1.82e-5, reference_temperature_k=298, prandtl=0.71,
        provenance='isolated alias native-input regression')
    state = ThermodynamicState(temperature_k=298, pressure_pa=100000)
    coordinates = (Path(__file__).parents[1] / 'packages/db/seed/selig-database/ag24.dat').read_text()
    request = PolarRequest(execution_id=p['job'], airfoil=dict(name='AG24', coordinates=coordinates),
        chord_lengths=[1], speeds=[20], aoa=dict(angles=[1, 2]), expected_engine=OPENCFD_2606.identity,
        **(dict(flow_state=state,
            fluid=dict(gas=gas, density=gas.density(state), dynamic_viscosity=gas.dynamic_viscosity(298)),
            solver=dict(flow_solver_family=family, force_transient=True, turbulent_prandtl=0.85)) if family else {}))
    runner = SimpleNamespace(flow_dialect=OPENCFD_2606)
    configure_flow_execution(runner, request)
    builder = pipeline._case_builder(runner, None, get_mesher(request.mesh.mesher).patches(request.mesh),
        request.mesh, request.cases()[0], request.fluid, request.roughness, request.solver,
        dialect=OPENCFD_2606)
    source = p['root'].parent / 'generated-input-fixture'
    builder.write(source)
    for path in (source / '0').iterdir():
        for origin in (paths['case'], paths['post']):
            _write(origin / '0' / path.name, path.read_bytes())
    folder, post = paths['folder'], paths['post']
    manifest_path = folder / 'evidence_manifest.json'
    manifest = json.loads(manifest_path.read_text())
    manifest.update(chordM=1, speedMps=20)
    # Latest exports and ordinary uniform copies require exact native members.
    extra = {
        'time_directories/2/yPlus': b'original measured latest-time yPlus export\n',
        'time_directories/2/uniform/time': b'original latest time-index metadata\n',
        'openfoam/transient/processor0/0.5/uniform/cumulativeContErr': b'original continuity counter\n',
        'openfoam/transient/processor0/0.5/uniform/functionObjects/functionObjectProperties': b'original function state\n',
    }
    current = {row['path']: row for row in manifest['files']}
    for name, body in extra.items():
        _write(folder / name, body)
        relative = name.removeprefix('time_directories/').removeprefix('openfoam/transient/')
        _write(post / relative, body)
        if '/uniform/' in relative and relative.startswith('processor0/'):
            _write(post / relative.removeprefix('processor0/'), body)
        current[name] = dict(path=name, byteSize=len(body), sha256=hashlib.sha256(body).hexdigest())
    manifest['files'] = list(current.values())
    _write_json(manifest_path, manifest)
    _cancelled_alias_refresh_native(p)
    p['preservation']['pin']['envelope'] = dict(request=request.model_dump(mode='json'))
    _write_json(p['root'] / 'request.json', request.model_dump(mode='json'))
    real_run = subprocess.run
    calls = []
    def native_generator(command, **kwargs):
        if command[:4] != ['docker', 'exec', '-i', 'hz-solver2-worker-1']:
            return real_run(command, **kwargs)
        assert command[4:-1] == ['nice', '-n', '19', '/opt/airfoilfoam-venv/bin/python', '-IB', '-c']
        assert command[-1] == p['n']['GENERATED_ZERO'] and kwargs['timeout'] == 30
        calls.append(json.loads(kwargs['input']))
        prefix = 'import sys;sys.path.insert(0,' + repr(str(Path(__file__).parents[1] / 'src')) + ');'
        return real_run([sys.executable, '-IB', '-c', prefix + command[-1]], **kwargs)
    monkeypatch.setattr(subprocess, 'run', native_generator)
    return paths, calls


@pytest.mark.parametrize('family', [None, 'rhoPimpleFoam'])
@pytest.mark.parametrize('mode', ['alias', 'delivered'])
def test_cancelled_historical_aliases_exact_generated_inputs_and_latest_exports(
    cancelled_discard_alias_job, monkeypatch, family, mode,
):
    import time
    p = cancelled_discard_alias_job
    paths, calls = _cancelled_alias_generated_inputs(p, monkeypatch, family)
    points = (_cancelled_alias_reclaimed_folders(p) if mode == 'delivered' else
              p['n']['compare'](p['job'], json.loads(p['n']['encode'](p['hub'])), p['worker']))
    before = _retention_snapshot(p['root'])
    def invoke(plan=None):
        return p['n']['retire'](p['root'].parents[1], p['job'], 'cancelled', points, 'f'*64, set(), lambda: True,
            plan is not None, plan, preservation=p['preservation'],
            **(dict(alias_mode=p['a'], final_guard=lambda _: time.monotonic()+5) if mode == 'alias' else {}))
    preview = invoke()
    assert _retention_snapshot(p['root']) == before and calls
    assert invoke(preview['plan']) == preview and not p['root'].exists()


@pytest.mark.parametrize('fault', ['initial-value', 'initial-extra', 'latest-export', 'uniform-copy',
                                  'signed-request', 'generator-unavailable'])
@pytest.mark.parametrize('mode', ['alias', 'delivered'])
def test_cancelled_historical_aliases_generated_inputs_remain_exact(
    cancelled_discard_alias_job, monkeypatch, fault, mode,
):
    p = cancelled_discard_alias_job
    paths, calls = _cancelled_alias_generated_inputs(p, monkeypatch)
    if fault == 'initial-value':
        path = paths['case'] / '0/p'
        path.write_text(path.read_text().replace('uniform 100000', 'uniform 99999'))
    elif fault == 'initial-extra':
        with (paths['post'] / '0/k').open('ab') as stream: stream.write(b'\nuniqueResult 9;\n')
    elif fault == 'latest-export': _write(paths['post'] / '2/yPlus', b'unpreserved new export')
    elif fault == 'uniform-copy': _write(paths['post'] / '0.5/uniform/cumulativeContErr', b'unpreserved counter')
    elif fault == 'signed-request':
        p['preservation']['pin']['envelope']['request']['flow_state']['pressure_pa'] = 99999
    elif fault == 'generator-unavailable':
        monkeypatch.setitem(p['n'], 'generated_zero_fields', lambda *_: (_ for _ in ()).throw(ValueError('generator unavailable')))
    points = _cancelled_alias_reclaimed_folders(p) if mode == 'delivered' else None
    before = _retention_snapshot(p['root'])
    with pytest.raises(p['n']['WorkspacePreservationError']) as error:
        if mode == 'alias': p['invoke']()
        else:
            p['n']['retire'](p['root'].parents[1], p['job'], 'cancelled', points, 'f'*64, set(), lambda: True,
                            False, None, preservation=p['preservation'])
    assert error.value.diagnostics['unprovedFiles'] > 0
    assert _retention_snapshot(p['root']) == before
    assert not (p['sub'] / p['n']['JOURNAL']).exists() and not (p['sub'] / p['n']['STAGE']).exists()


@pytest.mark.parametrize('fault', ['missing','generation','stored-sha256','zstd-level','mixed',None])
def test_cancelled_historical_aliases_cloud_pin(cancelled_discard_alias_job, monkeypatch, fault):
    import shlex
    import subprocess
    from types import SimpleNamespace
    p, real_run = cancelled_discard_alias_job, subprocess.run
    n, job = p['n'], p['job']
    objects = {}
    for point in p['hub'][3]:
        objects[point['key']] = dict(bucket=point['bucket'], name=point['key'], generation=point['generation'],
            crc32c=point['crc'], size=str(point['size']), metadata={k:str(v) for k,v in {
                'stored-sha256':point['sha'], 'stored-size':point['size'], 'tar-sha256':point['tarSha'],
                'tar-size':point['tarSize'], 'manifest-sha256':point['manifest'], 'manifest-size':point['manifestSize'],
                'bundled-file-count':point['members'], 'zstd-level':point['alias']['zstd_level']}.items()})
    group = list(p['hub'])
    if fault == 'mixed':
        group[3] = [dict(point) for point in group[3]]
        group[3][1]['alias'] = None
    first = objects[p['hub'][3][0]['key']]
    if fault == 'generation': first['generation'] = '1'
    elif fault in ('stored-sha256','zstd-level'): first['metadata'][fault] = 'wrong'
    transport = '''
const objects=OBJECTS;
process.env.AIRFOILFOAM_EVIDENCE_BUCKET='fixture';
process.env.AIRFOILFOAM_DEPLOYMENT_ROLE='hub';
class Storage {bucket(bucket){return {file(key,options){
 if(bucket!=='fixture' || !options.generation) throw Error('foreign pin');
 return {async getMetadata(){
  if(MISSING) throw Object.assign(Error('missing'),{code:404});
  return [objects[key]];
 }};
}};}}
'''.replace('OBJECTS', json.dumps(objects)).replace('MISSING', 'true' if fault == 'missing' else 'false')
    def local_cloud(command, **kwargs):
        assert command[0] == 'ssh' and 'airfoils.pro' in command
        arguments = shlex.split(command[-1])
        code = arguments[-1].replace('import {Storage} from "@google-cloud/storage";', transport)
        assert code != arguments[-1]
        run = real_run(['node','--import','tsx','--input-type=module','-e',code],
                       cwd=Path(__file__).parents[1] / 'apps/api',
                       input=kwargs['input'], text=True, capture_output=True, timeout=30)
        assert run.returncode == 0, run.stderr[-1200:]
        return SimpleNamespace(returncode=run.returncode, stdout=run.stdout)
    monkeypatch.setattr(subprocess, 'run', local_cloud)
    result = n['cloud_check']({job:group}, historical_aliases=True)[job]
    if fault in (None, 'mixed'):
        assert result == dict(checked=2, bytes=sum(point['size'] for point in group[3]))
    else:
        assert result['error'] == ('object-'+fault if fault in ('stored-sha256','zstd-level') else fault)
    assert p['root'].exists()


@pytest.mark.parametrize('fault', ['count','upload','receipt','history','worker-count','worker-upload','identity','child','valid','media'])
def test_cancelled_historical_aliases_bijection_and_owners(cancelled_discard_alias_database, fault):
    p = cancelled_discard_alias_database
    hub = not fault.startswith('worker-') and fault != 'identity'
    schema = p['schemas'][0 if hub else 1]
    job = p['job']
    change = {
        'count': 'UPDATE sim_jobs SET completed_cases=1',
        'upload': "DELETE FROM sync_brokered_evidence_uploads WHERE id='"+p['hub'][3][0]['upload']+"'",
        'receipt': "DELETE FROM progressive_remote_evidence_receipts WHERE result_attempt_id='"+p['hub'][3][0]['id']+"'",
        'history': "UPDATE progressive_historical_raw_archives SET assignment_signature=repeat('f',64) WHERE sequence=1",
        'worker-count': 'UPDATE sim_jobs SET completed_cases=1',
        'worker-upload': "UPDATE progressive_worker_archive_receipts SET brokered_upload_id='"+p['hub'][3][0]['upload']+"'",
        'identity': "UPDATE sync_api_settings SET remote_solver_registered_id=NULL",
        'child': f'''INSERT INTO sim_jobs(id,parent_job_id,status,"finishedAt","ingestedAt")
            VALUES('00000000-0000-0000-0000-000000000001','{job}','done',now(),now())''',
        'valid': 'UPDATE result_attempts SET valid_for_polar=true',
        'media': f"INSERT INTO result_media(storage_key) VALUES('jobs/{job}/cases/extra.png')",
    }[fault]
    p['sql'](f'SET search_path={schema},public;'+change)
    with p['database'](hub) as query:
        ready, held = p['a']['read_only'](p['n'], query, p['pairs'], hub)
    assert not ready and job in held and p['root'].exists()


def _insert_cancelled_worker_remote_references(p):
    import uuid
    n, job, schema = p['n'], p['job'], p['schemas'][1]
    statements = [f'SET search_path={schema},public']
    for index, point in enumerate(p['worker'][3]):
        receipt = point['receipt']
        remote, canonical = receipt['remote'], receipt['canonical']
        artifact = str(uuid.uuid5(uuid.NAMESPACE_URL, f'cancelled-worker-reference/{job}/{index}'))
        reference_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f'cancelled-worker-reference-row/{job}/{index}'))
        path = f'jobs/{job}/cases/{point["case"]}/a0/evidence/engine_evidence.tar.zst'
        metadata = {
            'bucket': remote['bucket'], 'crc32c': remote['crc32c'],
            'source': 'remote-solver-hub', 'authMode': 'remote_solver_token',
            'objectKey': remote['objectKey'], 'generation': remote['generation'],
            'hubBaseUrl': 'https://hub.invalid/api/sync/v1',
            'brokeredUploadId': receipt['brokeredUploadId'],
            'registeredSolverId': n['N']['SOLVER'],
        }
        quote = lambda value: "'" + str(value).replace("'", "''") + "'"
        statements.append(f'''INSERT INTO solver_evidence_artifacts
          (id,result_id,result_attempt_id,sim_job_id,engine_job_id,engine_case_slug,kind,storage_key,mime_type,sha256,byte_size,metadata)
          VALUES({quote(artifact)}::uuid,{quote(point['rid'])}::uuid,{quote(point['remote'])}::uuid,
            {quote(job)}::uuid,{quote(job)},{quote(point['case'])},'engine_bundle',{quote(path)},'application/zstd',
            {quote(remote['storedSha256'])},{remote['storedByteSize']},'{{"evidenceBase":"a0/evidence"}}'::jsonb)''')
        statements.append(f'''INSERT INTO remote_asset_references
          (id,local_kind,local_row_id,result_id,result_attempt_id,local_storage_key,sha256,byte_size,mime_type,
           availability,remote_result_id,remote_artifact_id,remote_download_url,metadata)
          VALUES({quote(reference_id)}::uuid,'evidence_artifact',{quote(artifact)}::uuid,{quote(point['rid'])}::uuid,{quote(point['remote'])}::uuid,
            {quote(path)},{quote(remote['storedSha256'])},{remote['storedByteSize']},'application/zstd','remote_only',
            {quote(canonical['resultId'])},{quote(canonical['artifactId'])},
            {quote('https://hub.invalid/api/sync/v1/evidence-uploads/' + receipt['brokeredUploadId'] + '/download')},
            {quote(json.dumps(metadata))}::jsonb)''')
    statements.append('UPDATE progressive_worker_archive_reclaims SET completed_at=NULL,reclaimed_bytes=NULL')
    p['sql'](';'.join(statements))


class _ReverseIterationSet(set):
    def __iter__(self):
        return iter(sorted(super().__iter__(), reverse=True))


def _reverse_iteration_set(values=()):
    return _ReverseIterationSet(values)


def _insert_cancelled_worker_external_sibling_reference(p, point_index=0):
    import copy
    import uuid
    n, job, schema = p['n'], p['job'], p['schemas'][1]
    point = p['worker'][3][point_index]
    receipt = copy.deepcopy(point['receipt'])
    suffix = f'/{point_index}' if point_index else ''
    external_job = str(uuid.uuid5(uuid.NAMESPACE_URL, f'cancelled-worker-external-job/{job}{suffix}'))
    external_attempt = str(uuid.uuid5(uuid.NAMESPACE_URL, f'cancelled-worker-external-attempt/{job}{suffix}'))
    external_bundle = str(uuid.uuid5(uuid.NAMESPACE_URL, f'cancelled-worker-external-bundle/{job}{suffix}'))
    external_reference = str(uuid.uuid5(uuid.NAMESPACE_URL, f'cancelled-worker-external-reference/{job}{suffix}'))
    external_upload = str(uuid.uuid5(uuid.NAMESPACE_URL, f'cancelled-worker-external-upload/{job}{suffix}'))
    external_remote_result = str(uuid.uuid5(uuid.NAMESPACE_URL, f'cancelled-worker-external-remote-result/{job}{suffix}'))
    external_remote_attempt = str(uuid.uuid5(uuid.NAMESPACE_URL, f'cancelled-worker-external-remote-attempt/{job}{suffix}'))
    external_artifact = str(uuid.uuid5(uuid.NAMESPACE_URL, f'cancelled-worker-external-artifact/{job}{suffix}'))
    external_report_signature = f'{point_index + 13:x}' * 64
    receipt['brokeredUploadId'] = external_upload
    receipt['canonical'] = {
        'resultId': external_remote_result,
        'resultAttemptId': external_remote_attempt,
        'archiveId': str(uuid.uuid5(uuid.NAMESPACE_URL, f'cancelled-worker-external-archive/{job}{suffix}')),
        'artifactId': external_artifact,
    }
    receipt['source']['engineJobId'] = external_job
    receipt['source']['remoteResultAttemptId'] = external_remote_attempt
    receipt['source']['remoteResultId'] = external_remote_result
    receipt['source']['promiseId'] = external_job
    receipt['source']['progressiveEvidence']['reportContentSignature'] = external_report_signature
    path = f'jobs/{external_job}/cases/{point["case"]}/a0/evidence/engine_evidence.tar.zst'
    metadata = {
        'bucket': receipt['remote']['bucket'], 'crc32c': receipt['remote']['crc32c'],
        'source': 'remote-solver-hub', 'authMode': 'remote_solver_token',
        'objectKey': receipt['remote']['objectKey'], 'generation': receipt['remote']['generation'],
        'hubBaseUrl': 'https://hub.invalid/api/sync/v1',
        'brokeredUploadId': external_upload, 'registeredSolverId': n['N']['SOLVER'],
    }
    quote = lambda value: "'" + str(value).replace("'", "''") + "'"
    json_value = lambda value: quote(json.dumps(value)) + '::jsonb'
    statements = [f'SET search_path={schema},public']
    statements.append(f'''INSERT INTO sim_jobs
      (id,engine_job_id,status,engine_state,completed_cases,campaign_id,request_payload,"finishedAt","ingestedAt")
      VALUES({quote(external_job)}::uuid,{quote(external_job)},'done','done',1,{quote(n['N']['CAMPAIGN'])}::uuid,'{{}}'::jsonb,
        '2026-12-18T00:00:00Z','2026-12-18T00:00:00Z')''')
    statements.append(f'''INSERT INTO result_attempts
      (id,result_id,sim_job_id,engine_job_id,status,valid_for_polar,converged,method_key,aoa_deg,engine_case_slug,evidence_payload)
      VALUES({quote(external_attempt)}::uuid,{quote(point['rid'])}::uuid,{quote(external_job)}::uuid,{quote(external_job)},
        'failed',false,false,{quote(point['method'])},{point['alpha']},{quote(point['case'])},'{{}}'::jsonb)''')
    statements.append(f'''INSERT INTO progressive_worker_reports
      (sim_job_id,sequence,content_signature,report,acknowledged_at)
      VALUES({quote(external_job)}::uuid,{point['seq']},{quote(external_report_signature)},
        {json_value({'version': 1, 'executionId': external_job, 'sequence': point['seq'],
                     'assignmentSignature': p['assignment'], 'result': {}})},'2026-12-18T00:00:00Z')''')
    statements.append(f'''INSERT INTO progressive_worker_evidence_receipts
      (sim_job_id,sequence,content_signature)
      VALUES({quote(external_job)}::uuid,{point['seq']},{quote(external_report_signature)})''')
    statements.append(f'''INSERT INTO progressive_worker_evidence_attempts
      (sim_job_id,sequence,result_attempt_id,point_content_signature)
      VALUES({quote(external_job)}::uuid,{point['seq']},{quote(external_attempt)}::uuid,{quote(point['point'])})''')
    statements.append(f'''INSERT INTO progressive_worker_hub_receipts
      (sim_job_id,sequence,result_attempt_id,point_content_signature,receipt,delivered_at)
      VALUES({quote(external_job)}::uuid,{point['seq']},{quote(external_attempt)}::uuid,{quote(point['point'])},
        {json_value({'resultAttemptId': external_attempt})},'2026-12-18T00:00:00Z')''')
    statements.append(f'''INSERT INTO progressive_worker_archive_receipts
      (sim_job_id,point_content_signature,brokered_upload_id,receipt,received_at)
      VALUES({quote(external_job)}::uuid,{quote(point['point'])},{quote(external_upload)}::uuid,
        {json_value({'receipt': receipt, 'receiptHmac': 'e' * 64})},'2026-12-18T00:00:00Z')''')
    statements.append(f'''INSERT INTO solver_evidence_artifacts
      (id,result_id,result_attempt_id,sim_job_id,engine_job_id,engine_case_slug,kind,storage_key,mime_type,sha256,byte_size,metadata)
      VALUES({quote(external_bundle)}::uuid,{quote(point['rid'])}::uuid,{quote(external_attempt)}::uuid,
        {quote(external_job)}::uuid,{quote(external_job)},{quote(point['case'])},'engine_bundle',{quote(path)},'application/zstd',
        {quote(receipt['remote']['storedSha256'])},{receipt['remote']['storedByteSize']},{json_value({'evidenceBase': 'a0/evidence'})})''')
    statements.append(f'''INSERT INTO remote_asset_references
      (id,local_kind,local_row_id,result_id,result_attempt_id,local_storage_key,sha256,byte_size,mime_type,
       availability,remote_result_id,remote_artifact_id,remote_download_url,metadata)
      VALUES({quote(external_reference)}::uuid,'evidence_artifact',{quote(external_bundle)}::uuid,
        {quote(point['rid'])}::uuid,{quote(external_attempt)}::uuid,{quote(path)},
        {quote(receipt['remote']['storedSha256'])},{receipt['remote']['storedByteSize']},'application/zstd','remote_only',
        {quote(external_remote_result)},{quote(external_artifact)},
        {quote('https://hub.invalid/api/sync/v1/evidence-uploads/' + external_upload + '/download')},
        {json_value(metadata)})''')
    p['sql'](';'.join(statements))
    return dict(job=external_job, attempt=external_attempt, reference=external_reference,
                path=path, upload=external_upload)


def test_cancelled_historical_aliases_prove_uncached_worker_references_and_settle_pending_reclaims(
    cancelled_discard_alias_database,
):
    p = cancelled_discard_alias_database
    _insert_cancelled_worker_remote_references(p)
    n, a, job = p['n'], p['a'], p['job']
    with p['database'](False) as query:
        ready, held = a['read_only'](n, query, p['pairs'], False)
        assert not held and job in ready
        points = ready[job][3]
        assert ready[job][1] == len(points) == 2
        pending = a['validate_worker_references'](n, job, points)
        assert len(pending) == 2
        before = query('SELECT to_jsonb(r) FROM remote_asset_references r ORDER BY r.id')
    with p['database'](False) as query:
        query('BEGIN')
        ready, held = a['snapshot'](n, query, p['pairs'], False)
        assert not held and job in ready
        active = lambda statement: query(statement)
        a['settle_pending_reclaims'](n, active, p['pairs'][0], ready[job][3])
        query('COMMIT')
    with p['database'](False) as query:
        after = query('SELECT to_jsonb(r) FROM remote_asset_references r ORDER BY r.id')
        assert after == before
        ready, held = a['read_only'](n, query, p['pairs'], False)
        assert not held and job in ready
        assert all(point['reclaim']['completedAt'] is not None for point in ready[job][3])
        assert all(point['reclaim']['reclaimedBytes'] > 0 for point in ready[job][3])


def test_cancelled_historical_aliases_worker_download_url_is_exact(
    cancelled_discard_alias_database,
):
    p = cancelled_discard_alias_database
    _insert_cancelled_worker_remote_references(p)
    n, job = p['n'], p['job']
    with p['database'](False) as query:
        ready, held = p['a']['read_only'](n, query, p['pairs'], False)
        assert not held and job in ready
        point = ready[job][3][0]
        good = point['refs'][0]
    upload = point['receipt']['brokeredUploadId']
    bad_urls = [
        f'https://hub.invalid/api/sync/v1/api/sync/v1/evidence-uploads/{upload}/download',
        f'https://hub.invalid/api/sync/v1/unapproved/evidence-uploads/{upload}/download',
        f'https://hub.invalid/api/sync/v1/evidence-uploads/{upload}/download?x=1',
        f'https://hub.invalid/api/sync/v1/evidence-uploads/{upload}/download#fragment',
        f'https://user:pass@hub.invalid/api/sync/v1/evidence-uploads/{upload}/download',
        f'https://other.invalid/api/sync/v1/evidence-uploads/{upload}/download',
    ]
    for bad in bad_urls:
        candidate = dict(good, remoteDownloadUrl=bad)
        with pytest.raises(ValueError, match='worker reference download identity|worker reference hub origin'):
            p['a']['validate_worker_reference'](n, job, point, candidate)


def test_cancelled_historical_aliases_accept_independent_external_sibling_reference(
    cancelled_discard_alias_database, monkeypatch,
):
    p = cancelled_discard_alias_database
    _insert_cancelled_worker_remote_references(p)
    siblings = [_insert_cancelled_worker_external_sibling_reference(p, point_index)
                for point_index in (0, 1)]
    with monkeypatch.context() as ordering:
        ordering.setitem(p['a']['snapshot'].__globals__, 'set', _reverse_iteration_set)
        with p['database'](False) as query:
            ready, held = p['a']['read_only'](p['n'], query, p['pairs'], False)
    assert not held and p['job'] in ready
    ordered = ready[p['job']][4]
    expected = sorted(siblings, key=lambda sibling: sibling['reference'])
    assert [item['reference']['id'] for item in ordered] == [item['reference'] for item in expected]
    assert [item['owner']['ownerJob'] for item in ordered] == [item['job'] for item in expected]


@pytest.mark.parametrize('fault', ['path', 'binding'])
def test_cancelled_historical_aliases_hold_unproved_external_sibling_reference(
    cancelled_discard_alias_database, fault, monkeypatch,
):
    p = cancelled_discard_alias_database
    _insert_cancelled_worker_remote_references(p)
    siblings = [_insert_cancelled_worker_external_sibling_reference(p, point_index)
                for point_index in (0, 1)]
    sibling = siblings[1]
    if fault == 'path':
        p['sql'](f'''SET search_path={p['schemas'][1]},public;
          UPDATE remote_asset_references SET local_storage_key='jobs/{p['job']}/cases/c1/a9/evidence/engine_evidence.tar.zst'
          WHERE id='{sibling['reference']}' ''')
    else:
        p['sql'](f'''SET search_path={p['schemas'][1]},public;
          DELETE FROM progressive_worker_archive_receipts
          WHERE sim_job_id='{sibling['job']}' ''')
    with monkeypatch.context() as ordering:
        ordering.setitem(p['a']['snapshot'].__globals__, 'set', _reverse_iteration_set)
        with p['database'](False) as query:
            ready, held = p['a']['read_only'](p['n'], query, p['pairs'], False)
    assert not ready and p['job'] in held and held[p['job']] == 'worker-reference-alias'


@pytest.mark.parametrize('drift', ['cached', 'metadata', 'path'])
def test_cancelled_historical_aliases_reject_worker_reference_drift(cancelled_discard_alias_database, drift):
    p = cancelled_discard_alias_database
    _insert_cancelled_worker_remote_references(p)
    schema, job = p['schemas'][1], p['job']
    if drift == 'cached':
        change = 'UPDATE remote_asset_references SET cached_storage_key=local_storage_key'
    elif drift == 'metadata':
        change = "UPDATE remote_asset_references SET metadata=metadata||'{\"unexpected\":true}'::jsonb"
    else:
        change = "UPDATE remote_asset_references SET local_storage_key=replace(local_storage_key,'/a0/','/a9/')"
    p['sql'](f'SET search_path={schema},public;{change}')
    with p['database'](False) as query:
        ready, held = p['a']['read_only'](p['n'], query, p['pairs'], False)
    assert not ready and job in held and held[job] == 'worker-reference-alias'


@pytest.mark.parametrize('hub', [False, True])
def test_cancelled_historical_aliases_read_only_and_late_drift(cancelled_discard_alias_database, hub):
    p = cancelled_discard_alias_database
    with p['database'](hub) as query:
        seen = []
        def observed(statement):
            seen.append(statement)
            assert 'FOR UPDATE' not in statement and 'FOR SHARE' not in statement and 'LOCK TABLE' not in statement
            return query(statement)
        pinned, held = p['a']['read_only'](p['n'], observed, p['pairs'], hub)
        assert pinned and not held and seen[0].endswith('READ ONLY') and seen[-1] == 'ROLLBACK'
        assert query('SHOW transaction_read_only') == ['off']
        # A writer can run between byte/cloud verification and the short gate.
        schema = p['schemas'][0 if hub else 1]
        p['sql'](f'SET search_path={schema},public; UPDATE sim_jobs SET completed_cases=1')
        with pytest.raises(ValueError, match='ownership changed'):
            with p['a']['final_gate'](p['n'], p['h'], query, p['pairs'][0], hub, pinned,
                                    preservation=p['preservation'] if hub else None):
                pytest.fail('late drift passed the final gate')
    assert p['root'].exists() and not (p['root'] / '.publication.lock').exists()


@pytest.mark.parametrize('other', ['--include-aborted','--historical-working-files','--include-unstaged-diagnostics',
                                   '--include-terminal-failed-point','--confirm-removed'])
def test_cancelled_historical_aliases_cli_modes_remain_disjoint(other):
    import subprocess
    import sys
    script = Path(__file__).parents[1] / 'scripts/deploy/retire-cancelled-delivered-hz.py'
    flags = ['--include-historical-aliases', other] + (['a'*64] if other == '--confirm-removed' else [])
    result = subprocess.run([sys.executable,'-B',str(script),*flags], input='invalid JSON',
                            capture_output=True, text=True, timeout=10)
    assert result.returncode == 2 and 'Traceback' not in result.stderr and not result.stdout


@pytest.mark.parametrize('unproved_files', [0, 79])
def test_cancelled_historical_aliases_full_local_cli(cancelled_discard_alias_database, monkeypatch, capsys, unproved_files):
    """Real parser, framing, two database gates, archive streams, removal and ACK.

    Only SSH/cloud/container transports are replaced. No credentials, remote
    endpoints, other checkouts or production rows are accessible to this test.
    """
    import subprocess
    import sys
    p = cancelled_discard_alias_database
    n, job = p['n'], p['job']
    repo = Path(__file__).parents[1]
    bootstrap = r'''
VOLUME=Path(VOLUME_PATH)
def check_volume(): pass
N['in_use']=lambda _:set()
@contextlib.contextmanager
def database(hub):
    schema=SCHEMAS[0 if hub else 1]
    with subprocess.Popen(['psql','-X','-qAtw','-v','ON_ERROR_STOP=1'],stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,bufsize=1) as proc:
        def query(sql):
            proc.stdin.write(sql+';'+chr(10)+chr(92)+'echo ALIAS-FIXTURE-END'+chr(10));proc.stdin.flush()
            rows=[]
            while True:
                row=proc.stdout.readline()
                if not row:raise ValueError(proc.stderr.read(1000))
                if row=='ALIAS-FIXTURE-END'+chr(10):return rows
                rows.append(row.rstrip(chr(10)))
        try:
            query("SET statement_timeout='2s';SET lock_timeout='150ms';SET search_path="+schema+",public")
            yield query
        finally:
            if proc.poll() is None:proc.communicate('ROLLBACK;'+chr(10),timeout=5)
def verify_aborted_bundle(root,folder,sha):
    import sys
    sys.path.insert(0, SOURCE_PATH)
    from airfoilfoam.evidence_store import verify_local_archive_manifest_members
    manifest=(folder/'evidence_manifest.json').read_bytes()
    if hashlib.sha256(manifest).hexdigest()!=sha:raise ValueError('fixture manifest differs')
    # A separate writer must remain free while the native verifier hashes.
    with database(False) as writer:writer('UPDATE sim_jobs SET completed_cases=completed_cases')
    result,count=verify_local_archive_manifest_members(folder/'engine_evidence.tar.zst',expected_manifest=manifest)
    return [result.stored_sha256,result.stored_size,result.tar_sha256,result.tar_size,count]
'''.replace('VOLUME_PATH', repr(str(p['root'].parents[1]))).replace('SCHEMAS', repr(p['schemas'])).replace(
        'SOURCE_PATH', repr(str(repo / 'src')))
    real_source = n['source_bytes']
    def sources(name):
        original = real_source(name)
        if name != 'cancelled_delivered_aliases.py': return original
        wrapper = '\n_fixture_controller=controller\ndef controller(n,code,gates,source,values,discard):\n' + \
                  ' return _fixture_controller(n,code,gates,source+' + repr(bootstrap) + ',values,discard)\n'
        return original + wrapper.encode()
    monkeypatch.setitem(n, 'source_bytes', sources)
    monkeypatch.setitem(n, 'database', p['database'])
    def cloud(groups, *, historical_aliases=False):
        assert historical_aliases and set(groups) == {job}
        # A separate hub writer must also be free during cloud verification.
        p['sql'](f'SET search_path={p["schemas"][0]},public;SET lock_timeout=\'150ms\';'
                 'UPDATE sim_jobs SET completed_cases=completed_cases')
        return {job:dict(checked=2, bytes=sum(point['size'] for point in groups[job][3]))}
    monkeypatch.setitem(n, 'cloud_check', cloud)
    real_popen, transports = subprocess.Popen, []
    def local_process(command, **kwargs):
        if command[0] != 'ssh': return real_popen(command, **kwargs)
        assert 'hz-solver2' in command
        transports.append('local-worker')
        return real_popen([sys.executable,'-IB','-c',
            "import json,sys;exec(compile(json.loads(sys.stdin.buffer.readline()),'<local alias fixture>','exec'))"], **kwargs)
    monkeypatch.setattr(subprocess, 'Popen', local_process)
    def cli(values, reviewed=None):
        monkeypatch.setattr(sys, 'argv', [str(repo / 'scripts/deploy/retire-cancelled-delivered-hz.py'),
            '--include-historical-aliases', *(['--discard',reviewed] if reviewed else [])])
        monkeypatch.setattr(sys, 'stdin', io.StringIO(json.dumps(values)))
        n['controller']()
        return [json.loads(row) for row in capsys.readouterr().out.splitlines()]
    for index in range(unproved_files):
        _write(p['root'] / f'cases/c1/transient_a0/unmatched/note{index:03d}.json', b'{"unique":true}\n')
    before = _retention_snapshot(p['root'])
    preview = cli(p['pairs'])
    if unproved_files:
        assert preview[-1]['count'] == 0 and not preview[0]['ok']
        diagnostic = preview[0]['diagnostics'][job]
        assert diagnostic['kind'] == 'workspace-preservation' and diagnostic['complete'] is True
        assert diagnostic['unprovedFiles'] == 79 and diagnostic['omittedFiles'] == 15
        assert len(diagnostic['examples']) == 64
        assert all(set(row) == {'path', 'byteSize', 'reason'} for row in diagnostic['examples'])
        assert _retention_snapshot(p['root']) == before and transports == ['local-worker']
        assert not (p['sub'] / n['JOURNAL']).exists() and not (p['sub'] / n['STAGE']).exists()
        return
    assert preview[-1]['count'] == 1, preview
    reviewed = [[job,p['assignment'],preview[0]['ok'][job][0]]]
    assert preview[-1]['sha'] == n['digest'](reviewed)
    applied = cli(reviewed, preview[-1]['sha'])
    assert applied[-1]['count'] == 1, applied
    assert applied[-1]['sha'] == preview[-1]['sha'] and transports == ['local-worker','local-worker']
    assert not p['root'].exists() and (p['sub'] / '.submission-cancelled.json').exists()


@pytest.mark.parametrize('raw_count', [0,1,2,3,4])
def test_cancelled_historical_aliases_raw_folder_boundary(cancelled_discard_alias_job, raw_count):
    import copy
    import time
    from airfoilfoam.evidence_store import create_tar_zst
    p = cancelled_discard_alias_job
    n, root = p['n'], p['root']
    points = n['compare'](p['job'], json.loads(n['encode'](p['hub'])), p['worker'])
    for index in range(3, raw_count+1):
        case = root / 'cases' / f'c{index}'
        shutil.copytree(root / 'cases/c2', case)
        folder = case / 'a0/evidence'
        (folder / 'engine_evidence.tar.zst').unlink()
        manifest = json.loads((folder / 'evidence_manifest.json').read_text())
        manifest.update(casePath=str(case), postPath=str(case / 'transient_a0'), aoaDeg=index)
        sidecar = _write_json(folder / 'evidence_manifest.json', manifest)
        record = create_tar_zst(folder, folder / 'engine_evidence.tar.zst', level=10)
        point = copy.deepcopy(points[('c2',2)])
        point.update(case=f'c{index}', alpha=index, sha=record.stored_sha256, size=record.stored_size,
            tarSha=record.tar_sha256, tarSize=record.tar_size, manifest=hashlib.sha256(sidecar.read_bytes()).hexdigest(),
            manifestSize=sidecar.stat().st_size)
        point['alias'].update(point_content_signature=str(index)*64, stored_sha256=point['sha'],stored_bytes=point['size'],
            tar_sha256=point['tarSha'],tar_bytes=point['tarSize'],manifest_sha256=point['manifest'],manifest_bytes=point['manifestSize'])
        points[(f'c{index}',index)] = point
        polar = copy.deepcopy(p['result']['polars'][1])
        for item in polar['attempts']:
            item.update(case_slug=f'c{index}',aoa_deg=index)
            for artifact in item['evidence_artifacts']:
                if artifact['kind'] == 'manifest': artifact.update(sha256=point['manifest'],byte_size=point['manifestSize'])
                elif artifact['kind'] == 'engine_bundle': artifact.update(sha256=point['sha'],byte_size=point['size'])
        polar['points'] = polar['attempts']
        p['result']['polars'].append(polar)
    if raw_count < 2:
        for index in range(raw_count+1, 3):
            point, folder = points[(f'c{index}',index)], root / f'cases/c{index}/a0/evidence'
            for name in ('openfoam','time_directories'): shutil.rmtree(folder / name)
            (folder / 'engine_evidence.tar.zst').unlink()
            auth = dict(jobId=p['job'],caseSlug=f'c{index}',evidenceBase='a0/evidence',
                        receiptHmac=point['hmac'],receipt=point['receipt'])
            _write_json(folder / 'brokered_hub_binding.database.json', dict(state='hub_progressive_custody',authorization=auth))
            intent = dict(kind='brokered-local-evidence-reclaim-intent',authorization=auth,plannedBytes=point['size'],
                          paths=[dict(name='engine_evidence.tar.zst',byteSize=point['size'])])
            _write_json(folder / 'brokered_local_reclaim.intent.json',intent)
            _write_json(folder / 'brokered_local_reclaim.json',dict(authorization=auth,state='complete',
                intentSha256=n['digest'](intent),deletedPaths=['engine_evidence.tar.zst'],bytesDeleted=point['size']))
    _write_json(root / 'result.json',p['result'])
    _write_json(root / 'status.json',dict(job_id=p['job'],state='cancelled',active_pids=[],completed_cases=len(points)))
    def invoke(expected=None):
        return n['retire'](root.parents[1],p['job'],'cancelled',points,'f'*64,set(),lambda:True,
            expected is not None,expected,alias_mode=p['a'],final_guard=lambda _:time.monotonic()+5,
            preservation=p['retained'](p['result']))
    if 1 <= raw_count <= 3:
        preview = invoke()
        assert invoke(preview['plan']) == preview and not root.exists()
    else:
        with pytest.raises(ValueError,match='raw folder count'): invoke()
        assert root.exists() and not (root / '.publication.lock').exists()


def test_cancelled_historical_aliases_embedded_interrupted_verifier_pins_current_store(
    cancelled_discard_alias_job, tmp_path, monkeypatch,
):
    import subprocess
    import sys
    from airfoilfoam.evidence_store import verify_local_archive_manifest_members

    p = cancelled_discard_alias_job
    repo = Path(__file__).parents[1]
    current_source = repo / 'src/airfoilfoam/evidence_store.py'
    assert hashlib.sha256(current_source.read_bytes()).hexdigest() == \
        'f0faa9c24a0577671ddfed8fd489ac70e6d557abbf1c4418b379611472efd5ab'
    volume = tmp_path / 'volume'
    job = p['job']
    point = p['hub'][3][0]
    source_folder = p['root'] / 'cases' / point['case'] / 'a0/evidence'
    folder = volume / 'jobs' / job / 'cases' / point['case'] / 'a0/evidence'
    shutil.copytree(source_folder, folder)
    archive = folder / 'engine_evidence.tar.zst'
    manifest = folder / 'evidence_manifest.json'
    verified, member_count = verify_local_archive_manifest_members(
        archive, expected_manifest=manifest.read_bytes())
    manifest_sha = hashlib.sha256(manifest.read_bytes()).hexdigest()
    expected = [verified.stored_sha256, verified.stored_size, verified.tar_sha256,
                verified.tar_size, member_count]
    source_code = p['n']['VERIFY_ABORTED']
    evidence_arg = f'{job}/cases/{point["case"]}/a0/evidence'

    def run(source_root, data_root, expected_manifest=manifest_sha):
        code = (source_code
                .replace('Path("/app/src")', 'Path(' + repr(str(source_root)) + ')')
                .replace("Path('/data/airfoilfoam/jobs')", 'Path(' + repr(str(data_root / "jobs")) + ')'))
        return subprocess.run([sys.executable, '-I', '-', evidence_arg,
                               expected_manifest],
                              input=code, text=True, capture_output=True, timeout=30)

    valid = run(repo / 'src', data_root=volume)
    assert valid.returncode == 0 and not valid.stderr
    assert json.loads(valid.stdout) == expected

    original = archive.read_bytes()
    archive.write_bytes(original[:-12])
    corrupt = run(repo / 'src', data_root=volume)
    assert corrupt.returncode != 0 and not corrupt.stderr
    assert json.loads(corrupt.stdout) == {'error': 'archive-invalid'}
    archive.write_bytes(original)

    changed_root = tmp_path / 'changed-src'
    (changed_root / 'airfoilfoam').mkdir(parents=True)
    changed = changed_root / 'airfoilfoam/evidence_store.py'
    changed.write_bytes(current_source.read_bytes() + b'\n# changed verifier\n')
    changed_verifier = run(changed_root, data_root=volume)
    assert changed_verifier.returncode != 0 and not changed_verifier.stderr
    assert json.loads(changed_verifier.stdout) == {'error': 'verifier-revision'}

    def rejected(marker):
        def fake_run(command, **kwargs):
            raise subprocess.CalledProcessError(
                2, command, output=json.dumps({'error': marker}), stderr='secret diagnostic')
        return fake_run

    import runpy
    main = runpy.run_path(str(repo / 'scripts/deploy/retire-cancelled-delivered-hz.py'),
                          run_name='embedded-verifier-test')
    main['VOLUME'] = p['root'].parents[1]
    main['verify_aborted_bundle'].__globals__['VOLUME'] = p['root'].parents[1]
    with monkeypatch.context() as patched:
        patched.setattr(subprocess, 'run', rejected('verifier-revision'))
        with pytest.raises(ValueError, match='interrupted archive verifier revision') as error:
            main['verify_aborted_bundle'](p['root'], p['root'] / 'cases/c1/a0/evidence',
                                          p['hub'][3][0]['alias']['manifest_sha256'])
        assert 'secret diagnostic' not in str(error.value)
    with monkeypatch.context() as patched:
        patched.setattr(subprocess, 'run', rejected('archive-invalid'))
        with pytest.raises(ValueError, match='unverified interrupted archive') as error:
            main['verify_aborted_bundle'](p['root'], p['root'] / 'cases/c1/a0/evidence',
                                          p['hub'][3][0]['alias']['manifest_sha256'])
        assert 'secret diagnostic' not in str(error.value)


def _fast_v2_install_guards(sql, schema):
    relations = sql(f"SELECT relation_::oid::text FROM retired_fast_v2_scratch_rules('{schema}')").splitlines()
    # psql reads these as separate autocommit statements. No migration or
    # installation transaction accumulates locks on the shared relations.
    sql("SET lock_timeout='100ms';\n" + '\n'.join(
        f"SELECT install_retired_fast_v2_scratch_guard('{oid}'::oid::regclass,'{schema}');" for oid in relations))


def _fast_v2_scratch_job(module, volume, job, *, marker=None, create_root=True):
    root = volume / "jobs" / job
    submission = volume / "submissions" / job
    _write_json(submission / ".submission-accepted.json", {"job_id": job, "state": "accepted"})
    _write(submission / ".submission.lock", b"submission lock")
    if not create_root:
        return None, submission
    _write(root / ".execute.lock", b"native execution lock")
    _write(root / ".publication.lock", b"native publication lock")
    _write_json(root / "request.json", {"execution_id": job})
    _write_json(root / "status.json", {"job_id": job, "state": "cancelled", "active_pids": [], "completed_cases": 0})
    if marker:
        _write(root / marker, b"retained bytes")
    return root, submission


def test_finished_fast_v2_hz_scratch_proof_is_exact_and_fail_closed(monkeypatch):
    import runpy

    module = runpy.run_path(str(Path(__file__).parents[1] /
                               "scripts/deploy/retire-finished-fast-v2-hz-scratch.py"))
    jobs = [f"00000000-0000-4000-8000-{index:012x}" for index in range(1, 62)]
    sql = module["_proof_checks"](jobs)
    assert module["PROOF_HASH"] == "75218f23ac2f9d6ad8b1404d43b9a739a1a16d712f9a7f69e8dc4e199c444ef7"
    assert module["SHA"].fullmatch(module["PROOF_HASH"])
    assert module["GENERATIONS"] == (
        "4c47a630-4ce1-4182-974f-2b48566a5f17",
        "83510071-40bc-4b54-8dbe-ed51e45e4d0d",
    )
    assert len(module["CHECK_NAMES"]) == 14
    for required in (
        "retained_fast_v2_benchmarks",
        "current_plan_revision_id",
        "progressive_worker_archive_deliveries",
        "sync_remote_result_deliveries",
        "progressive_historical_raw_archives",
        "solver_evidence_incomplete_quarantines",
        "progressive_cfd_evidence_reuses",
    ):
        assert required in sql
    for required in (
        "target_work AS MATERIALIZED",
        "target_units AS MATERIALIZED",
        "target_cfd_attempts AS MATERIALIZED",
        "target_media_repair_ids AS MATERIALIZED",
        "generation_units AS MATERIALIZED",
        "generation_cfd_attempts AS MATERIALIZED",
        "CROSS JOIN LATERAL",
    ):
        assert required in sql
    assert "WHERE (m.result_id IN (SELECT id FROM proof_results)" not in sql
    signed_jobs = [*jobs[:60], module["HELD_JOB"]]
    pairs = [[job, f"{index + 1:064x}"] for index, job in enumerate(signed_jobs)]
    for generated in (sql, module["hub_scope_sql"](pairs)):
        assert "FOR UPDATE" not in generated and "FOR SHARE" not in generated and "LOCK TABLE" not in generated
    assert module["HUB_ONLY_JOB"] not in dict(pairs)
    with pytest.raises(ValueError, match="unsigned"):
        module["hub_roster"]([*pairs[:-1], [module["HUB_ONLY_JOB"], "a" * 64]])
    assert "jsonb_array_length(r.proof#>'{ids,jobs}')=62" in sql
    assert "jsonb_array_length(r.proof#>'{ids,resultAttempts}')=54" in sql
    assert "jsonb_array_length(r.proof#>'{ids,results}')=51" in sql
    assert "jsonb_array_length(r.proof#>'{ids,evidenceArchives}')=51" in sql
    assert "jsonb_array_length(r.proof#>'{ids,evidenceBlobs}')=51" in sql
    assert "=3523" in sql
    with pytest.raises(ValueError, match="incomplete"):
        module["check_results"]("|".join(["t"] * 13))
    module["check_results"]("|".join(["true"] * 14))
    with pytest.raises(ValueError, match="proof refused.*no-open-deliveries"):
        module["check_results"]("|".join(
            "f" if name == "no-open-deliveries" else "t"
            for name in module["CHECK_NAMES"]
        ))
    # Reject bounded malformed/unscoped input before opening any database.
    import sys
    op = module["controller"].__globals__
    monkeypatch.setitem(op, "database", lambda *a: pytest.fail("database opened for invalid input"))
    for raw, message in (
        (" " * (module["MAX_INPUT_BYTES"] + 1), "input exceeds limit"),
        (json.dumps(pairs + [pairs[0]]), "61 signed"),
        (json.dumps([pairs[0]] * 61), "duplicate"),
        (json.dumps([*pairs[:-1], [module["HUB_ONLY_JOB"], "a" * 64]]), "unsigned"),
    ):
        monkeypatch.setattr(sys, "stdin", io.StringIO(raw))
        with pytest.raises(ValueError, match=message):
            module["controller"]([])


def test_fast_v2_database_pipe_failure_reports_sanitized_stderr(monkeypatch):
    import runpy
    from types import SimpleNamespace

    module = runpy.run_path(str(Path(__file__).parents[1] /
                               "scripts/deploy/retire-finished-fast-v2-hz-scratch.py"))

    class ClosedInput:
        def write(self, _):
            raise BrokenPipeError("pipe closed")

        def close(self):
            return None

    class ClosedDatabase:
        def __init__(self):
            self.stdin = ClosedInput()
            self.stdout = io.StringIO()
            self.stderr = io.StringIO(
                "psql: ERROR: canceling statement due to statement timeout "
                "password=super-secret /private/operator/diagnostic"
            )

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def wait(self, timeout=None):
            return 1

    op = module["controller"].__globals__
    monkeypatch.setitem(op, "subprocess", SimpleNamespace(
        Popen=lambda *args, **kwargs: ClosedDatabase(),
        PIPE=object(),
        TimeoutExpired=TimeoutError,
    ))
    with pytest.raises(ValueError) as error:
        with module["database"](False):
            pass
    message = str(error.value)
    assert "database check pipe closed" in message
    assert "statement timeout" in message
    assert "super-secret" not in message
    assert "/private/operator/diagnostic" not in message
    assert "BrokenPipeError" not in message


def test_fast_v2_worker_call_failure_reports_sanitized_bounded_diagnostic(monkeypatch):
    import runpy
    from types import SimpleNamespace

    module = runpy.run_path(str(Path(__file__).parents[1] /
                               "scripts/deploy/retire-finished-fast-v2-hz-scratch.py"))
    seen = {}

    def failed_run(*args, **kwargs):
        seen["stderr"] = kwargs["stderr"]
        kwargs["stderr"].write(
            b"Traceback (most recent call last): File '/private/worker.py', line 7, in remote "
            b"ValueError: worker_locked_sql password=super-secret token=private-token"
        )
        return SimpleNamespace(returncode=1)

    monkeypatch.setitem(module, "SHARED", {"ssh": lambda host: ["ssh", host]})
    monkeypatch.setattr(module["subprocess"], "run", failed_run)
    with pytest.raises(ValueError) as error:
        module["worker_call"]([{"id": "00000000-0000-4000-8000-000000000001"}], None)
    message = str(error.value)
    assert "HZ worker_call preview failed (exit 1)" in message
    assert "ValueError" in message and "worker_locked_sql" in message
    assert "super-secret" not in message and "private-token" not in message
    assert "/private/worker.py" not in message
    assert "DEVNULL" not in module["worker_call"].__code__.co_names
    assert seen["stderr"].closed is True


def test_finished_fast_v2_hz_scratch_retires_only_pinned_native_directory_and_replays(
    tmp_path,
    monkeypatch,
):
    import runpy

    # This fixture owns only the current process. The live-reader test below
    # exercises the real census against a separate process holding staged bytes.
    original_glob = Path.glob
    def only_owned_process(path, pattern, *args, **kwargs):
        if path == Path("/proc") and pattern == "[0-9]*":
            return iter([path / str(os.getpid())])
        return original_glob(path, pattern, *args, **kwargs)
    monkeypatch.setattr(Path, "glob", only_owned_process)

    module = runpy.run_path(str(Path(__file__).parents[1] /
                               "scripts/deploy/retire-finished-fast-v2-hz-scratch.py"))
    volume = tmp_path / "volume"
    (volume / "jobs").mkdir(parents=True)
    (volume / "submissions").mkdir()
    jobs = [f"00000000-0000-4000-8000-{index:012x}" for index in range(1, 62)]
    roots = {}
    for index, job in enumerate(jobs):
        roots[job] = _fast_v2_scratch_job(
            module, volume, job, create_root=index < 47,
            marker=".forensic-hold" if index == 2 else None,
        )
    (volume / "jobs" / "unrelated" / "keep").parent.mkdir(parents=True)
    (volume / "jobs" / "unrelated" / "keep").write_bytes(b"keep")

    plan, snapshots = module["filesystem_plan"](volume, jobs)
    assert snapshots[jobs[0]]["root"]
    assert sum(value["root"] is not None for value in snapshots.values()) == 47

    # The native boundary still refuses an apply without the adopted fence.
    # The two-host journey below exercises that database adoption itself.
    with pytest.raises(ValueError, match="apply refused"):
        module["retire"](
            volume, jobs[0], "cancelled", True, set(), lambda: True,
            expected_root=snapshots[jobs[0]]["root"], plan=plan,
        )

    # The existing native lock is a real process-wide boundary.
    with (roots[jobs[0]][0] / ".execute.lock").open("rb") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):
            module["retire"](
                volume, jobs[0], "cancelled", True, set(), lambda: True,
                expected_root=snapshots[jobs[0]]["root"], expected_tree=snapshots[jobs[0]]["tree"],
                plan=plan, fenced=True,
            )
    assert roots[jobs[0]][0].exists()

    # Replacing a directory after preview cannot turn the apply into a delete
    # of a new owner with the same UUID.
    old_root = roots[jobs[1]][0]
    old_root.rename(old_root.with_name(old_root.name + ".old"))
    new_root, _ = _fast_v2_scratch_job(module, volume, jobs[1])
    with pytest.raises(ValueError, match="changed after preview"):
        module["retire"](
            volume, jobs[1], "cancelled", True, set(), lambda: True,
            expected_root=snapshots[jobs[1]]["root"], expected_tree=snapshots[jobs[1]]["tree"],
                plan=plan, fenced=True,
        )
    assert new_root.exists()

    # A forensic marker protects the whole job, including ordinary terminal
    # logs beside it.
    with pytest.raises(ValueError, match="forensic"):
        module["retire"](
            volume, jobs[2], "cancelled", False, set(), lambda: True,
            expected_root=snapshots[jobs[2]]["root"], plan=plan,
        )
    assert roots[jobs[2]][0].exists()

    # Preview is non-destructive; apply atomically detaches the exact inode,
    # writes an anti-replay tombstone, then removes only the detached tree.
    assert module["retire"](
        volume, jobs[0], "cancelled", False, set(), lambda: True,
        expected_root=snapshots[jobs[0]]["root"], expected_tree=snapshots[jobs[0]]["tree"],
        plan=plan, fenced=True,
    ) == "planned"
    leases = iter([True, True, True, True])
    assert module["retire"](
        volume, jobs[0], "cancelled", True, set(), lambda: next(leases),
        expected_root=snapshots[jobs[0]]["root"], expected_tree=snapshots[jobs[0]]["tree"],
        plan=plan, fenced=True,
    ) == "retired"
    root, submission = roots[jobs[0]]
    tombstone = submission / (".retired-fast-v2-" + module["PROOF_HASH"])
    assert not root.exists() and tombstone.exists()
    marker = json.loads(tombstone.read_text())
    assert marker["jobId"] == jobs[0] and marker["proofHash"] == module["PROOF_HASH"]
    assert module["retire"](
        volume, jobs[0], "cancelled", True, set(), lambda: True,
        expected_root=snapshots[jobs[0]]["root"], expected_tree=snapshots[jobs[0]]["tree"],
        plan=plan, fenced=True,
    ) == "already-retired"
    assert (volume / "jobs" / "unrelated" / "keep").read_bytes() == b"keep"


def test_finished_fast_v2_hz_scratch_previews_native_owners_and_historical_markers(tmp_path, monkeypatch):
    import runpy
    module = runpy.run_path(str(Path(__file__).parents[1] /
                               "scripts/deploy/retire-finished-fast-v2-hz-scratch.py"))
    volume = tmp_path / "volume"
    (volume / "jobs").mkdir(parents=True)
    (volume / "submissions").mkdir()
    jobs = [f"00000000-0000-4000-8000-{index:012x}" for index in range(1, 62)]
    roots = {job: _fast_v2_scratch_job(module, volume, job, create_root=index < 47,
              marker=".forensic-hold" if index == 2 else None) for index, job in enumerate(jobs)}
    keep = _write(volume / "jobs/unrelated/keep", b"unrelated native bytes")
    plan, snapshots = module["filesystem_plan"](volume, jobs)
    assert sum(value["root"] is not None for value in snapshots.values()) == 47
    assert snapshots[jobs[2]]['error'] == 'unknown-or-unsafe-native-files'
    for protected in (module["HUB_ONLY_JOB"], module["HELD_JOB"]):
        with pytest.raises(ValueError, match="jobs are held"):
            module["retire"](volume, protected, "completed", True, set(), lambda: True)
    for lock in (roots[jobs[0]][0] / ".execute.lock", roots[jobs[0]][0] / ".publication.lock",
                 roots[jobs[0]][1] / ".submission.lock"):
        with lock.open("rb") as held:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with pytest.raises(BlockingIOError):
                module["retire"](volume, jobs[0], "cancelled", False, set(), lambda: True,
                                 expected_root=snapshots[jobs[0]]["root"], plan=plan)
    original = _retention_snapshot(roots[jobs[0]][0])
    assert module["retire"](volume, jobs[0], "cancelled", False, set(), lambda: True,
                            expected_root=snapshots[jobs[0]]["root"], plan=plan) == "planned"
    with pytest.raises(ValueError, match="apply refused"):
        module["retire"](volume, jobs[0], "cancelled", True, set(), lambda: True,
                         expected_root=snapshots[jobs[0]]["root"], plan=plan)
    assert _retention_snapshot(roots[jobs[0]][0]) == original
    old = roots[jobs[1]][0]
    old.rename(old.with_name(old.name + ".old"))
    _fast_v2_scratch_job(module, volume, jobs[1])
    with pytest.raises(ValueError, match="changed after preview"):
        module["retire"](volume, jobs[1], "cancelled", False, set(), lambda: True,
                         expected_root=snapshots[jobs[1]]["root"], plan=plan)
    with pytest.raises(ValueError, match="forensic"):
        module["retire"](volume, jobs[2], "cancelled", False, set(), lambda: True,
                         expected_root=snapshots[jobs[2]]["root"], plan=plan)
    with pytest.raises(ValueError, match="completed-case count changed"):
        module["retire"](volume, jobs[0], "cancelled", False, set(), lambda: True,
                         expected_root=snapshots[jobs[0]]["root"], plan=plan, expected_completed_cases=1)
    # Construct only test-owned historical interrupted/completed states. Preview
    # must authenticate them and never finish an old unlink or remove an intent.
    job = jobs[3]
    stage = roots[job][1] / (".retiring-fast-v2-" + module["PROOF_HASH"])
    marker = dict(version=1, kind="fast-v2-hz-retirement", job_id=job, jobId=job,
                  campaignId=module["CAMPAIGN"], benchmarkId=module["BENCHMARK_ID"],
                  proofHash=module["PROOF_HASH"], plan=plan, source=snapshots[job]["root"])
    roots[job][0].rename(stage)
    intent = stage.with_name(stage.name + ".json")
    _write_json(intent, marker)
    monkeypatch.setitem(module["retire"].__globals__, "_stage_in_use", lambda *a: None)
    assert module["retire"](volume, job, "cancelled", False, set(), lambda: True,
                            expected_root=snapshots[job]["root"], plan=plan) == "interrupted"
    with pytest.raises(ValueError, match="another plan"):
        module["retire"](volume, job, "cancelled", False, set(), lambda: True,
                         expected_root=snapshots[job]["root"], plan="0" * 64)
    protected = _write(stage / "nested/.retention-hold.manual", b"independent reader")
    with pytest.raises(ValueError, match="forensic"):
        module["retire"](volume, job, "cancelled", False, set(), lambda: True,
                         expected_root=snapshots[job]["root"], plan=plan)
    assert protected.is_file() and intent.is_file()
    job = jobs[4]
    marker = {**marker, "job_id": job, "jobId": job, "source": snapshots[job]["root"]}
    shutil.rmtree(roots[job][0])  # fixture setup, never an operator action
    tombstone = roots[job][1] / (".retired-fast-v2-" + module["PROOF_HASH"])
    intent = roots[job][1] / (".retiring-fast-v2-" + module["PROOF_HASH"] + ".json")
    _write_json(tombstone, marker)
    _write_json(intent, marker)
    before = _retention_snapshot(roots[job][1])
    assert module["retire"](volume, job, "cancelled", False, set(), lambda: True,
                            expected_root=snapshots[job]["root"], plan=plan) == "already-retired"
    assert _retention_snapshot(roots[job][1]) == before
    assert keep.read_bytes() == b"unrelated native bytes"

def test_started_zero_output_cancellation_retirement_keeps_fences_and_orders_missing_publication_lock(tmp_path, monkeypatch):
    import airfoilfoam.worker_retirement as retirement
    from airfoilfoam.openfoam.dialects import OPENCFD_2606_IDENTITY

    job = "e07a1045-dfa6-4b93-b06a-67498a801328"
    engine = OPENCFD_2606_IDENTITY.model_dump(mode="json")
    packet = {"job": job, "engine": engine}
    root = tmp_path / "jobs" / job
    submission = tmp_path / "submissions" / job
    _write(submission / ".submission.lock", b"")
    _write_json(submission / ".submission-accepted.json", {
        "version": 1, "job_id": job, "state": "accepted", "recorded_at": "2026-12-18T19:00:00Z",
    })
    _write_json(submission / ".submission-dispatching.json", {
        "version": 1, "job_id": job, "state": "dispatching", "recorded_at": "2026-12-18T18:59:00Z",
        "request_sha256": "a" * 64,
    })
    _write_json(submission / ".submission-cancelled.json", {
        "version": 1, "job_id": job, "state": "cancelled", "recorded_at": "2026-12-18T19:01:00Z",
        "requested_engine": engine,
    })
    _write(root / ".execute.lock", b"")
    (root / "cases").mkdir(parents=True)
    (root / "meshes").mkdir()
    _write_json(root / "request.json", {"execution_id": job})
    _write_json(root / "status.json", {
        "job_id": job, "state": "cancelled", "phase": "cancelled", "requested_engine": engine,
        "total_cases": 1, "completed_cases": 0, "active_pids": [], "cpu_tokens_held": 0,
        "cpu_tokens_waiting": 0, "active_solver": None, "active_case_slug": None,
    })
    _write_json(root / "result.json", {"job_id": job, "state": "cancelled", "polars": []})

    status = json.loads((root / "status.json").read_text())
    empty_result = {"job_id": job, "state": "cancelled", "polars": []}
    # The live failure has no published point, but raw bytes are still evidence.
    for relative in (
        "cases/polar/transient_a0/postProcessing/forceCoeffs/0/coefficient.dat",
        "cases/polar/log.rhoPimpleFoam", "cases/polar/transient_a0/300/U",
        "cases/polar/unknown.bin", "meshes/polar/constant/polyMesh/points",
        "cases/polar/empty-unknown",
    ):
        raw = _write(root / relative, b"" if relative.endswith("empty-unknown") else b"original raw bytes")
        for preview in (True, False):
            receipt = retirement._started_cancelled_batch(tmp_path, {"preview": preview, "owners": [packet]})[0]
            assert receipt["status"] == "held"
            assert raw.read_bytes() == (b"" if relative.endswith("empty-unknown") else b"original raw bytes")
            assert root.exists() and not (submission / ".retiring-explicit-cancellation-v1").exists()
        raw.unlink()
    for name, value in (
        ("result", {**empty_result, "metadata": {"force_history": {"cl": [0.2]}}}),
        ("status", {**status, "extra": {"history": [1]}}),
        ("runtime", {"job_id": job, "process_count": 0, "nested": {"results": [1]}}),
        ("runtime", {"job_id": job, "process_count": 0, "solver_budget_progress": {
            "version": 1, "job_id": job, "observed_at": "2026-12-20T00:00:00Z", "cases": [
                {"chord": 2, "speed": 89, "aoa_deg": -5, "solver_active_seconds": 43182.38275611587,
                 "limit_seconds": 43159.70306248404, "solver_running": False}]}}),
    ):
        path = root / (name + ".json")
        before = path.read_bytes() if path.exists() else None
        _write_json(path, value)
        held = path.read_bytes()
        for preview in (True, False):
            assert retirement._started_cancelled_batch(tmp_path, {"preview": preview, "owners": [packet]})[0]["status"] == "held"
            assert path.read_bytes() == held
        if before is None:
            path.unlink()
        else:
            path.write_bytes(before)
    # Authenticated report fields must not hide output absent from local JSON.
    published = {**packet, "published": {"status": status,
        "result": {**empty_result, "metadata": {"forces": [1]}}}}
    assert retirement._started_cancelled_batch(tmp_path, {"preview": False, "owners": [published]})[0]["status"] == "held"

    # Genuinely disposable process metadata and empty subdirectories still retire.
    _write_json(root / "cases/polar/march_budget.json", {"end_t": 1.0, "budget_s": 900.0, "wall_start": 1.0})
    _write_json(root / "runtime.json", {"job_id": job, "worker_pid": 17, "process_count": 0, "processes": []})

    batch = {"preview": True, "owners": [packet]}
    assert retirement._started_cancelled_batch(tmp_path, batch)[0]["status"] == "planned"
    assert not (root / ".publication.lock").exists(), "preview must remove a lock created for an old root"

    _write_json(root / "result.json", {"job_id": job, "state": "cancelled", "polars": [{"points": [{}]}]})
    assert retirement._started_cancelled_batch(tmp_path, batch)[0]["status"] == "held"
    _write_json(root / "result.json", {"job_id": job, "state": "cancelled", "polars": []})

    stage = submission / ".retiring-explicit-cancellation-v1"
    with monkeypatch.context() as patched:
        patched.setattr(retirement.shutil, "rmtree", lambda _: (_ for _ in ()).throw(OSError("interrupted unlink")))
        assert retirement._started_cancelled_batch(tmp_path, {"preview": False, "owners": [packet]})[0]["status"] == "held"
    assert stage.exists() and not root.exists()
    saved = _write(stage / "cases/old-peer/coefficient.dat", b"detached unpublished history")
    for preview in (True, False):
        assert retirement._started_cancelled_batch(tmp_path, {"preview": preview, "owners": [packet]})[0]["status"] == "held"
        assert saved.read_bytes() == b"detached unpublished history"
    saved.unlink()
    assert retirement._started_cancelled_batch(tmp_path, {"preview": True, "owners": [packet]})[0]["status"] == "interrupted"
    result = retirement._started_cancelled_batch(tmp_path, {"preview": False, "owners": [packet]})[0]
    assert result["status"] == "removed"
    assert not root.exists() and not (submission / ".retiring-explicit-cancellation-v1").exists()
    assert sorted(path.name for path in submission.iterdir()) == [
        ".submission-accepted.json", ".submission-cancelled.json", ".submission-dispatching.json", ".submission.lock",
    ]


_FAST_V2_ADOPTION_HELD = ("disposal adoption held: transactions predating preparation or unfinished writers remain, "
                          "or visibility is incomplete")


def _fast_v2_adoption_state(query):
    # Inspect the readiness statement's transaction-local activity snapshot
    # before ROLLBACK. Never clear it or infer exclusivity from a limited log.
    # A client transaction disqualifies a retry even if its xmin is newer.
    return query("""SELECT CASE
        WHEN NOT EXISTS (SELECT FROM pg_roles WHERE rolname=current_user AND
          (rolsuper OR pg_has_role(current_user,'pg_read_all_stats','MEMBER')))
          OR NOT EXISTS (SELECT FROM retired_fast_v2_scratch_fence
            WHERE age(publication_xid) BETWEEN 0 AND 1000000000)
          OR EXISTS (SELECT FROM pg_prepared_xacts WHERE database=current_database()) THEN 'held'
        WHEN count(*)=0 THEN 'clear'
        WHEN bool_and((a.backend_type='autovacuum worker' AND a.state='active') IS TRUE) THEN 'vacuum'
        ELSE 'held' END
      FROM pg_stat_activity a CROSS JOIN retired_fast_v2_scratch_fence f
      WHERE a.datname=current_database() AND a.pid<>pg_backend_pid()
        AND (a.backend_xid IS NOT NULL OR (a.backend_xmin IS NOT NULL
          AND age(a.backend_xmin)>=age(f.publication_xid))
          OR (a.backend_type='client backend' AND a.xact_start IS NOT NULL))""")


@contextlib.contextmanager
def _fast_v2_fixture_adoption(adopted, query, role, plan, ids, timer):
    deadline = timer.monotonic() + 3
    with contextlib.ExitStack() as stack:
        for attempt in range(3):
            vacuum_only = rolled_back = False

            def observed(statement):
                nonlocal vacuum_only, rolled_back
                rows = query(statement)
                if statement == "ROLLBACK":
                    rolled_back = rows == []
                elif rows == ["false"] and "FROM pg_stat_activity a,retired_fast_v2_scratch_fence f" in statement:
                    vacuum_only = _fast_v2_adoption_state(query) == ["vacuum"]
                return rows

            try:
                stack.enter_context(adopted(observed, role, plan, ids))
                break
            except ValueError as error:
                if (type(error) is not ValueError or error.args != (_FAST_V2_ADOPTION_HELD,)
                        or not vacuum_only or not rolled_back
                        or attempt == 2 or timer.monotonic() >= deadline):
                    raise
                # Autocommit probes after rollback see fresh activity. Never
                # wait with the fence locked or restart the three-second budget.
                while True:
                    state = _fast_v2_adoption_state(query)
                    remaining = deadline - timer.monotonic()
                    if remaining <= 0 or state not in (["clear"], ["vacuum"]):
                        raise
                    if state == ["clear"]:
                        break
                    timer.sleep(min(0.05, remaining))
                    if timer.monotonic() >= deadline:
                        raise
        # Body, activation and commit are outside the entry retry handler.
        yield


@pytest.fixture
def fast_v2_two_host_peer(obsolete_attempt_database, monkeypatch, tmp_path):
    """Extend the existing governed DB/file boundary, replacing transport only.

    Two isolated schemas copy the migrated PostgreSQL types, defaults,
    generated columns and checks. Their persistent sessions use independent
    READ ONLY snapshots. No SSH, Docker command, cloud reader or production data is used.
    The retained-proof creation trigger belongs to benchmark transfer, already
    covered by its DB suite; this fixture supplies that transfer's output.
    """
    import contextlib
    import re
    import runpy
    import subprocess
    import time
    import uuid

    sql = obsolete_attempt_database
    module = runpy.run_path(str(Path(__file__).parents[1] /
                               "scripts/deploy/retire-finished-fast-v2-hz-scratch.py"))
    op = module["controller"].__globals__
    jobs = [f"00000000-0000-4000-8000-{index:012x}" for index in range(1, 61)]
    jobs += [op["HELD_JOB"], op["HUB_ONLY_JOB"]]
    pairs = [[job, f"{index + 1:064x}"] for index, job in enumerate(jobs[:61])]
    epoch, solver, plan = [str(uuid.uuid4()) for _ in range(3)]
    promises = [str(uuid.uuid4()) for _ in jobs]
    attempts = [str(uuid.uuid4()) for _ in range(54)]
    results = [str(uuid.uuid4()) for _ in range(51)]
    artifacts = [str(uuid.uuid4()) for _ in range(54)]
    uploads = [str(uuid.uuid4()) for _ in range(51)]
    archives = [str(uuid.uuid4()) for _ in range(51)]
    blobs = [str(uuid.uuid4()) for _ in range(51)]
    work_ids = [str(uuid.uuid4()) for _ in range(16)]
    unit_ids = [str(uuid.uuid4()) for _ in range(34)]
    tokens = [str(uuid.uuid4()) for _ in range(71)]
    repair_ids = [str(uuid.uuid4()) for _ in range(12)]
    scope = [{"id": job, "signature": pairs[index][1], "generation_id": op["GENERATIONS"][index % 2],
              "epoch_id": epoch, "promise_id": promises[index], "solver_id": solver,
              "completed_cases": int(index < 54 or index == 60)} for index, job in enumerate(jobs[:61])]
    hz_states = (["completed"] * 25 + ["failed"] * 20 + ["cancelled"] * 15 + ["completed"])
    hz_promises = (["expired"] * 37 + ["cancelled"] * 8 + ["expired"] * 4 +
                   ["cancelled"] * 11 + ["expired"])
    hub, hz = "fast_v2_test_hub", "fast_v2_test_hz"
    queries = "\n".join([op["hub_scope_sql"](pairs), op["_proof_checks"](jobs[:61]),
                          op["worker_locked_sql"](scope)])
    names = sorted(set(re.findall(r"\b(?:FROM|JOIN) ([a-z_][a-z_0-9]*)", queries)) |
                   {"registered_remote_solvers", "retired_fast_v2_scratch_fence", "retired_fast_v2_scratch_keys"})
    literals = ",".join("'" + name + "'" for name in names)
    tables = sql(f"SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename IN ({literals})").splitlines()
    tables = sorted(set(tables) | {"progressive_worker_reports", "sync_sweep_promise_points",
                                   "sync_brokered_evidence_uploads"})
    # Even though the worker query never reads these hub tables, retain empty
    # copies to demonstrate the measured 1:0 proof and 61:0 dispatch split.
    assert {"retained_fast_v2_benchmarks", "progressive_remote_dispatches"} <= set(tables)
    for schema in (hub, hz):
        sql(f"CREATE SCHEMA {schema};" + "\n".join(
            f"CREATE TABLE {schema}.{table} (LIKE public.{table} INCLUDING ALL) "
            "WITH (autovacuum_enabled=false, toast.autovacuum_enabled=false);" for table in tables))

    def doc(value):
        return "'" + json.dumps(value).replace("'", "''") + "'::jsonb"

    airfoil, bc, revision = sql("""SELECT a.id,b.id,r.id FROM airfoils a CROSS JOIN boundary_conditions b
      CROSS JOIN simulation_preset_revisions r ORDER BY a.id,b.id,r.id LIMIT 1""").split("|")
    statements = ["BEGIN;"]
    for schema in (hub, hz):
        statements.append(f"""INSERT INTO {schema}.sim_campaigns(id,slug,name,idempotency_key)
          VALUES('{op['SOURCE_CAMPAIGN']}','current-fixture','Current campaign','current-fixture');
          INSERT INTO {schema}.registered_remote_solvers(id,instance_id,instance_name)
          VALUES('{solver}','readonly-fixture','Readonly fixture');""")
    for index, job in enumerate(jobs):
        envelope = {"version": 1, "solverId": solver, "promiseId": promises[index],
                    "request": {"execution_id": job},
                    "scope": {"executionId": job, "generationId": op["GENERATIONS"][index % 2], "epochId": epoch}}
        if index < 61:
            envelope["contentSignature"] = pairs[index][1]
        progressive = {**envelope["scope"], "executionContract": "progressive-cfd-v1", "stage": 2}
        request = {"progressive": progressive, "engineRequest": {"execution_id": job}}
        for schema in ((hub, hz) if index < 61 else (hub,)):
            ingested = "NULL" if index == 60 and schema == hub else "'2026-10-31'"
            state = ("completed" if index == 60 else "cancelled") if schema == hub else hz_states[index]
            payload = request if schema == hub else {
                "syncPromiseId": promises[index], "remoteSolver": True, "remoteProgressiveExecution": envelope}
            statements.append(f"""INSERT INTO {schema}.sim_jobs(id,engine_job_id,airfoil_id,bc_ids,
              reference_chord_m,status,engine_state,completed_cases,request_payload,"finishedAt","ingestedAt")
              VALUES('{job}','{job}','{airfoil}','[]',1,'cancelled','{state}',{int(index < 54 or index == 60)},
                {doc(payload)},'2026-10-31',{ingested});""")
            if index < 61:
                promise_state = ("expired" if index == 60 else "cancelled") if schema == hub else hz_promises[index]
                statements.append(f"""INSERT INTO {schema}.sync_sweep_promises(id,registered_solver_id,status,airfoil_id,
                simulation_preset_revision_id,"expiresAt") VALUES('{promises[index]}','{solver}',
                '{promise_state}','{airfoil}','{revision}','2026-10-31');""")
        if index < 61:
            statements.append(f"""INSERT INTO {hub}.progressive_remote_dispatches
              (sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
              VALUES('{job}','{promises[index]}','{solver}',1,'{pairs[index][1]}',{doc(envelope)});""")
            authorization = {"kind": "authorized", "executionId": job, "contentSignature": pairs[index][1]}
            statements.append(f"""INSERT INTO {hz}.progressive_worker_submission_intents
              (sim_job_id,token,assignment_signature,"authorization")
              VALUES('{job}','{uuid.uuid4()}','{pairs[index][1]}',{doc(authorization)});""")
    statements.append(f"""INSERT INTO {hub}.sim_campaign_plan_revisions
      (id,retained_benchmark_campaign_id,revision_number,kind,plan,summary)
      VALUES('{plan}','{op['CAMPAIGN']}',1,'initial','{{}}','{{}}');""")
    # The Hub-only job has no dispatch, promise, signature or HZ row.
    # Its finished/ingested cancelled native identity is retained verbatim.
    for generation in op["GENERATIONS"]:
        statements.append(f"""INSERT INTO {hub}.progressive_generations
          (id,epoch_id,retained_benchmark_campaign_id,plan_revision_id,scope_key,scope_signature,
           benchmark_only,stage,status) VALUES('{generation}','{epoch}','{op['CAMPAIGN']}',
          '{plan}','{generation}','{'a' * 64}',true,2,'complete');""")
    for index, work in enumerate(work_ids):
        stage = 1 if index < 8 else 2
        statements.append(f"""INSERT INTO {hub}.progressive_work(id,generation_id,target_id,stage,state,completed_at)
          VALUES('{work}','{op['GENERATIONS'][index % 2]}','fixture-{index % 8}',{stage},
            '{'complete' if stage == 1 else 'gap'}','2026-10-31');""")
    for index, unit in enumerate(unit_ids):
        statements.append(f"""INSERT INTO {hub}.progressive_cfd_units
          (id,work_id,aoa_deg,ordinal,purpose,recipe,reason,policy_version,active_budget_seconds,state)
          VALUES('{unit}','{work_ids[8 + index % 8]}',{index},{index},'initial','{{}}','retired-fixture',
            'retired-fixture',60,'{'complete' if index < 9 else 'gap'}');""")
    for index, token in enumerate(tokens):
        statements.append(f"""INSERT INTO {hub}.progressive_cfd_attempts
          (token,unit_id,owner,lease_until,outcome,finished_at,sim_job_id)
          VALUES('{token}','{unit_ids[index % 34]}','retired-fixture','2026-10-31',
            '{'complete' if index % 4 == 0 else 'failed'}','2026-10-31','{jobs[index % 61]}');""")
    for index, result in enumerate(results):
        # Ownership and current-pointer subsets are deliberately different.
        # Neither subset may stand in for all exact-attempt result IDs.
        owner = f"'{jobs[index]}'" if index < 12 else "NULL"
        statements.append(f"""INSERT INTO {hub}.results(id,airfoil_id,bc_id,aoa_deg,sim_job_id)
          VALUES('{result}','{airfoil}','{bc}',{index},{owner});""")
    for index, attempt in enumerate(attempts):
        job, result, aoa = jobs[index], results[index % 51], index % 51
        statements.append(f"""INSERT INTO {hub}.result_attempts
          (id,result_id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id,status)
          VALUES('{attempt}','{result}','{airfoil}','{bc}',{aoa},'{job}','{job}','failed');
          INSERT INTO {hub}.solver_evidence_artifacts(id,result_id,result_attempt_id,airfoil_id,
            sim_job_id,engine_job_id,kind,storage_key,mime_type,sha256,byte_size)
          VALUES('{artifacts[index]}','{result}','{attempt}','{airfoil}','{job}','{job}',
            'log','fixture/{index}','text/plain','{index + 10000:064x}',1);
          INSERT INTO {hz}.result_attempts
          (id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id,status)
          VALUES('{attempt}','{airfoil}','{bc}',{aoa},'{job}','{job}','failed');""")
        if index < 51:
            statements.append(f"""INSERT INTO {hub}.solver_evidence_blobs(id,backend,bucket,object_key,generation,compression,mime_type,
            sha256,byte_size,crc32c,uncompressed_tar_sha256,uncompressed_tar_byte_size,"verifiedAt")
          VALUES('{blobs[index]}','gcs','retention-fixture','fixture/{index}','{index + 1}','zstd','application/zstd',
            '{index + 10000:064x}',1,'AAAAAA==','{index + 10000:064x}',1,'2026-10-31');
          INSERT INTO {hub}.solver_evidence_archives(id,result_id,result_attempt_id,source_artifact_id,blob_id)
          VALUES('{archives[index]}','{result}','{attempt}','{artifacts[index]}','{blobs[index]}');""")
            statements.append(f"""INSERT INTO {hub}.sync_brokered_evidence_uploads
              (id,idempotency_key,promise_id,promise_point_id,solver_id,source_instance_id,
               remote_result_id,remote_result_attempt_id,aoa_deg,engine_job_id,bucket,object_key,
               stored_sha256,stored_byte_size,tar_sha256,tar_byte_size,manifest_sha256,manifest_byte_size,
               zstd_level,bundled_file_count,state,generation,crc32c,verified_at,
               canonical_result_id,canonical_result_attempt_id,canonical_artifact_id,bound_at)
              VALUES('{uploads[index]}','{uuid.uuid4()}','{promises[index]}','{uuid.uuid4()}','{solver}',
                'retention-fixture','{result}','{attempt}',{aoa},'{jobs[index]}','retention-fixture',
                'fixture/{index}','{index + 10000:064x}',1,'{index + 10000:064x}',1,
                '{index + 10000:064x}',1,3,1,'bound','{index + 1}','AAAAAA==','2026-10-31',
                '{result}','{attempt}','{artifacts[index]}','2026-10-31');""")
    for index in range(12, 24):
        statements.append(f"""UPDATE {hub}.results SET current_result_attempt_id='{attempts[index]}'
          WHERE id='{results[index]}';""")
    for index, repair in enumerate(repair_ids):
        statements.append(f"""INSERT INTO {hub}.result_media_repairs(id,result_id,result_attempt_id,state,
          evidence_signature,attempt_count,max_attempts,last_error)
          VALUES('{repair}','{results[index]}','{attempts[index]}','blocked','retired-{index}',3,3,
            'media-repair result {results[index]} has no valid reference chord');""")
    held_result, held_attempt = str(uuid.uuid4()), str(uuid.uuid4())
    statements.append(f"""INSERT INTO {hz}.results(id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id)
      VALUES('{held_result}','{airfoil}','{bc}',1,'{op['HELD_JOB']}','{op['HELD_JOB']}');
      INSERT INTO {hz}.result_attempts(id,result_id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id,status)
      VALUES('{held_attempt}','{held_result}','{airfoil}','{bc}',1,'{op['HELD_JOB']}','{op['HELD_JOB']}','failed');""")
    statements.append(f"""INSERT INTO {hub}.solver_evidence_artifacts
      (result_id,result_attempt_id,airfoil_id,sim_job_id,engine_job_id,kind,storage_key,mime_type,sha256,byte_size)
      SELECT a.result_id,a.id,a.airfoil_id,a.sim_job_id,a.engine_job_id,'log',
        'fixture/extra/'||n,'text/plain',encode(sha256(convert_to(n::text,'UTF8')),'hex'),1
      FROM generate_series(1,3469) n CROSS JOIN LATERAL
        (SELECT * FROM {hub}.result_attempts ORDER BY id LIMIT 1) a;""")
    proof = {"benchmarkId": op["BENCHMARK_ID"], "sourceCampaignId": op["SOURCE_CAMPAIGN"],
             "ids": {"plans": [plan], "generations": list(op["GENERATIONS"]), "jobs": jobs,
                     "resultAttempts": attempts, "results": results, "evidenceArchives": archives,
                     "evidenceBlobs": blobs, "work": work_ids, "units": unit_ids, "tokens": tokens,
                     "promises": promises[:61]},
             "retained": {"solver_evidence_artifacts.result_attempt_id": {"count": 3523}}}
    try:
        statements.append('COMMIT;')
        sql("\n".join(statements))
        baseline = json.loads(sql(f"""SELECT retired_fast_v2_scratch_reference_holds(
          {doc(proof['ids'])}||jsonb_build_object('evidenceArtifacts',
            (SELECT jsonb_agg(id) FROM {hub}.solver_evidence_artifacts),'media','[]'::jsonb),
          '{{}}'::jsonb,'{hub}')::text"""))
        proof['retained'].update({key: {'count': value['observed']} for key, value in baseline.items()
                                  if key != 'solver_evidence_archives.source_artifact_id'})
        # These four rows are intentionally absent from the immutable proof's
        # baseline.  The operator must prove their ownership row by row rather
        # than accepting a count that happens to match this fixture.
        for key in (
            'progressive_generations.plan_revision_id',
            'results.current_result_attempt_id',
            'solver_evidence_archives.blob_id',
            'sync_brokered_evidence_uploads.canonical_artifact_id',
        ):
            proof['retained'].pop(key, None)
        proof_hash = sql(f"SELECT encode(sha256(convert_to(({doc(proof)})::text,'UTF8')),'hex')")
        monkeypatch.setitem(op, "PROOF_HASH", proof_hash)
        sql(f"""INSERT INTO {hub}.retained_fast_v2_benchmarks
          (original_campaign_id,benchmark_id,source_campaign_id,proof_hash,proof)
          VALUES('{op['CAMPAIGN']}','{op['BENCHMARK_ID']}','{op['SOURCE_CAMPAIGN']}',
            '{proof_hash}',{doc(proof)});""")
        for schema in (hub, hz):
            _fast_v2_install_guards(sql, schema)
            # LIKE copies checks and indexes, but not the receipt triggers.
            for table, trigger in (("retired_fast_v2_scratch_keys", "keys"),
                                   ("retired_fast_v2_scratch_fence", "receipt")):
                sql(f"""CREATE TRIGGER retired_fast_v2_scratch_{trigger}_guard
                  BEFORE INSERT OR UPDATE OR DELETE ON {schema}.{table}
                  FOR EACH ROW EXECUTE FUNCTION guard_retired_fast_v2_scratch_receipt()""")
        volume = tmp_path / "volume"
        (volume / "jobs").mkdir(parents=True)
        (volume / "submissions").mkdir()
        for index, row in enumerate(scope):
            root, _ = _fast_v2_scratch_job(op, volume, row["id"], create_root=index < 47 or row["id"] == op["HELD_JOB"])
            if root:
                _write_json(root / "status.json", {"job_id": row["id"], "state": hz_states[index],
                            "active_pids": [], "completed_cases": row["completed_cases"]})
        keep = _write(volume / "jobs/unrelated/keep", b"unrelated current solver files")
        active, pids, observers = {}, {}, []
        events = []

        # If adoption ever refuses readiness, retain a bounded, fresh
        # pg_stat_activity inventory before re-raising the original failure.
        # This is diagnostic only: it does not change the readiness predicate,
        # transaction state, or any of the old-snapshot assertions.
        adopted = op["_adopt_fence"]

        def adoption_activity(query):
            query("SELECT pg_stat_clear_snapshot()")
            return query("""SELECT a.pid::text||'|'||coalesce(a.backend_type,'')||'|'||
                  coalesce(a.state,'')||'|'||coalesce(a.xact_start::text,'')||'|'||
                  coalesce(a.backend_xid::text,'')||'|'||coalesce(a.backend_xmin::text,'')||'|'||
                  coalesce(age(a.backend_xmin)::text,'')||'|'||age(f.publication_xid)::text||'|'||
                  (a.backend_xid IS NOT NULL OR (a.backend_xmin IS NOT NULL
                    AND age(a.backend_xmin)>=age(f.publication_xid)))::text
                FROM pg_stat_activity a CROSS JOIN retired_fast_v2_scratch_fence f
                WHERE a.datname=current_database() AND a.pid<>pg_backend_pid()
                  AND (a.backend_type LIKE 'autovacuum%'
                    OR a.backend_xid IS NOT NULL
                    OR (a.backend_xmin IS NOT NULL AND age(a.backend_xmin)>=age(f.publication_xid)))
                ORDER BY a.pid LIMIT 32""")

        @contextlib.contextmanager
        def adoption_diagnostic(query, role, plan, ids):
            try:
                with _fast_v2_fixture_adoption(adopted, query, role, plan, ids, time):
                    yield
            except BaseException:
                try:
                    blockers = adoption_activity(query)
                    print("fast-v2-adoption-diagnostic " + json.dumps({
                        "role": role, "blockers": blockers,
                    }, sort_keys=True), flush=True)
                except BaseException as diagnostic_error:
                    print("fast-v2-adoption-diagnostic " + json.dumps({
                        "role": role, "diagnosticError": type(diagnostic_error).__name__,
                    }, sort_keys=True), flush=True)
                raise

        monkeypatch.setitem(op, "_adopt_fence", adoption_diagnostic)

        @contextlib.contextmanager
        def database(is_hub):
            schema = hub if is_hub else hz
            with subprocess.Popen(["psql", "-X", "-qAtw", "-v", "ON_ERROR_STOP=1"],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, text=True, bufsize=1) as proc:
                def query(text):
                    events.append((schema, text))
                    proc.stdin.write(text + ";\n\\echo END-FAST-V2-TEST\n")
                    proc.stdin.flush()
                    rows = []
                    while True:
                        line = proc.stdout.readline()
                        if not line:
                            raise ValueError(proc.stderr.read()[:500])
                        if line == "END-FAST-V2-TEST\n":
                            for observer in tuple(observers):
                                observer(schema, text, rows)
                            return rows
                        rows.append(line.rstrip("\n"))

                query(f"SET search_path={schema},public; SET lock_timeout='200ms'; SET statement_timeout='5s'")
                previous = active.get(schema)
                previous_pid = pids.get(schema)
                active[schema] = query
                pids[schema] = int(query("SELECT pg_backend_pid()::text")[0])
                try:
                    yield query
                finally:
                    if previous is None:
                        active.pop(schema, None)
                    else:
                        active[schema] = previous
                        pids[schema] = previous_pid
                    proc.stdin.close()
                    proc.wait(timeout=5)

        def worker_call(selected, plans, **kwargs):
            assert active.keys() == {hub}
            assert [row["id"] for row in selected] == jobs[:61]
            return op["remote"](selected, plans, volume=volume, **kwargs)

        gcs_reads, stage_checks = [], []
        def verify_gcs(blob):
            op["_gcs_identity"](blob)
            assert active.keys() == {hub}
            gcs_reads.append(blob["id"])

        from google.cloud import storage
        monkeypatch.setattr(storage, "Client", lambda *a, **k: pytest.fail("unexpected cloud access"))
        monkeypatch.setitem(op, "verify_gcs_blob", verify_gcs)
        # Production runs as the HZ volume owner; this isolated fixture must
        # not scan unrelated host processes under the governed user account.
        # The real /proc reader boundary is exercised separately below.
        def staged_reader_check(stage, job):
            assert stage == volume / "submissions" / job / (".retiring-fast-v2-" + proof_hash)
            stage_checks.append(job)
        monkeypatch.setitem(op, "_stage_in_use", staged_reader_check)
        transport = op["worker_call"]
        monkeypatch.setitem(op, "_volume_mount", lambda: pytest.fail("unexpected Docker access"))
        monkeypatch.setitem(op, "database", database)
        monkeypatch.setitem(op, "worker_call", worker_call)
        monkeypatch.setitem(op["SHARED"], "ssh", lambda *a: pytest.fail("unexpected SSH transport"))
        monkeypatch.setitem(op["SHARED"], "in_use", lambda *a: set())
        yield dict(op=op, sql=sql, hub=hub, hz=hz, pairs=pairs, scope=scope, jobs=jobs, promises=promises,
                   results=results, attempts=attempts, artifacts=artifacts, uploads=uploads, archives=archives, blobs=blobs,
                   plan=plan, proof=proof, hash=proof_hash, volume=volume, keep=keep, active=active, events=events,
                   gcs_reads=gcs_reads, stage_checks=stage_checks,
                   pids=pids, observers=observers, solver=solver, transport=transport,
                   work_ids=work_ids,unit_ids=unit_ids,tokens=tokens,repair_ids=repair_ids,
                   missing_archive_jobs=jobs[51:54],
                   expected_holds={op["HELD_JOB"]: "unmatched-completed-case"},
                   held_result=held_result, held_attempt=held_attempt)
    finally:
        sql(f"SET client_min_messages=warning; DROP SCHEMA IF EXISTS {hub} CASCADE; DROP SCHEMA IF EXISTS {hz} CASCADE;")


def test_fast_v2_reference_classifier_requires_exact_retained_ownership(fast_v2_two_host_peer):
    import uuid

    p = fast_v2_two_host_peer
    op, sql, hub = p["op"], p["sql"], p["hub"]
    expected = {
        "progressive_generations.plan_revision_id",
        "results.current_result_attempt_id",
        "solver_evidence_archives.blob_id",
        "sync_brokered_evidence_uploads.canonical_artifact_id",
    }

    holds = {key: {"observed": 1, "retained": 0} for key in expected}

    def classify():
        with op["database"](True) as query:
            ids = op["_fence_scope"](query, "hub", [row["id"] for row in p["scope"]])
            return holds, op["_owned_reference_holds"](query, ids, holds)

    classified, unresolved = classify()
    assert set(classified) == expected and unresolved == {}

    external_generation = str(uuid.uuid4())
    sql(f"""INSERT INTO {hub}.progressive_generations
      (id,epoch_id,retained_benchmark_campaign_id,plan_revision_id,scope_key,scope_signature,
       benchmark_only,stage,status)
      SELECT '{external_generation}',epoch_id,'{op['CAMPAIGN']}','{p['plan']}','external-reader',
        '{'b' * 64}',true,2,'complete'
      FROM {hub}.progressive_generations
      WHERE id='{op['GENERATIONS'][0]}'""")
    try:
        classified, unresolved = classify()
        assert "progressive_generations.plan_revision_id" in unresolved
        assert unresolved["progressive_generations.plan_revision_id"] == \
            classified["progressive_generations.plan_revision_id"]
    finally:
        sql(f"DELETE FROM {hub}.progressive_generations WHERE id='{external_generation}'")

    upload, result = p["uploads"][0], p["results"][1]
    sql(f"UPDATE {hub}.sync_brokered_evidence_uploads SET canonical_result_id='{result}' "
        f"WHERE id='{upload}'")
    try:
        classified, unresolved = classify()
        assert "sync_brokered_evidence_uploads.canonical_artifact_id" in unresolved
        assert unresolved["sync_brokered_evidence_uploads.canonical_artifact_id"] == \
            classified["sync_brokered_evidence_uploads.canonical_artifact_id"]
    finally:
        sql(f"UPDATE {hub}.sync_brokered_evidence_uploads SET canonical_result_id='{p['results'][0]}' "
            f"WHERE id='{upload}'")


def _fast_v2_prepare_test_fence(p, schema):
    scope = {"jobs": p["jobs"][:60], "resultAttempts": p["attempts"], "results": p["results"],
             "generations": p["op"]["GENERATIONS"], "plans": [p["plan"]],
             "evidenceArchives": p["archives"], "evidenceBlobs": p["blobs"],
             "evidenceArtifacts": p["artifacts"], "promises": p["promises"][:60]}
    doc = json.dumps(scope).replace("'", "''")
    p["sql"](f"""BEGIN; SET LOCAL search_path={schema},public;
      INSERT INTO retired_fast_v2_scratch_keys(kind,id)
        SELECT kind,id FROM jsonb_each('{doc}'::jsonb) s(kind,ids),jsonb_array_elements_text(ids) id;
      INSERT INTO retired_fast_v2_scratch_fence(campaign_id,proof_hash,role,plan,source_hash,scope)
        VALUES('{p['op']['CAMPAIGN']}','{p['hash']}','hub','{'a'*64}','{'b'*64}','{doc}'); COMMIT;
      UPDATE {schema}.retired_fast_v2_scratch_fence SET visible_after=clock_timestamp(),
        publication_xid=(pg_snapshot_xmax(pg_current_snapshot())::text::numeric % 4294967296)::text::xid;""")


def test_fast_v2_durable_fence_blocks_recovery_and_new_references_without_shared_locks(
    fast_v2_two_host_peer,
):
    import uuid
    p = fast_v2_two_host_peer
    sql, hub, op = p["sql"], p["hub"], p["op"]
    repair = p['repair_ids'][0]
    _fast_v2_prepare_test_fence(p, hub)
    # Preparation changes no evidence and still permits work until adoption.
    sql(f"UPDATE {hub}.result_media_repairs SET last_error=last_error||' prepared' WHERE id='{repair}'")
    sql(f"SELECT check_retired_fast_v2_scratch_guards('{hub}')")
    with op["database"](True) as query:
        query("BEGIN ISOLATION LEVEL READ COMMITTED")
        query("SELECT campaign_id FROM retired_fast_v2_scratch_fence FOR UPDATE")
        with pytest.raises(ValueError, match="lock timeout"):
            sql(f"BEGIN; SET LOCAL lock_timeout='100ms'; UPDATE {hub}.result_media_repairs "
                f"SET state='pending',attempt_count=0 WHERE id='{repair}'; COMMIT")
        # A real source-campaign write and solver telemetry proceed during
        # adoption; neither shares the benchmark's private fence row.
        sql(f"""BEGIN; SET LOCAL lock_timeout='100ms';
          UPDATE {hub}.sim_campaigns SET notes='current source remains writable' WHERE id='{op['SOURCE_CAMPAIGN']}';
          UPDATE {hub}.registered_remote_solvers SET last_heartbeat_at=clock_timestamp() WHERE id='{p['solver']}'; COMMIT""")
        query("UPDATE retired_fast_v2_scratch_fence SET active_at=clock_timestamp()")
        query("COMMIT")
    for statement in (
        f"UPDATE {hub}.result_media_repairs SET state='pending',attempt_count=0 WHERE id='{repair}'",
        f"UPDATE {hub}.result_media_repairs SET selected_recovery_receipt_id=gen_random_uuid() WHERE id='{repair}'",
        f"UPDATE {hub}.sim_jobs SET status='running' WHERE id='{p['jobs'][0]}'",
        f"UPDATE {hub}.results SET chord=2 WHERE id='{p['results'][0]}'",
        f"UPDATE {hub}.result_attempts SET engine_job_id=NULL WHERE id='{p['attempts'][0]}'",
        f"UPDATE {hub}.sim_jobs SET request_payload=jsonb_build_object('continue_from',jsonb_build_object('engine_job_id','{p['jobs'][0]}')) WHERE id='{op['HUB_ONLY_JOB']}'",
        f"UPDATE {hub}.sim_jobs SET request_payload=jsonb_build_object('nativePath','jobs/{p['jobs'][0]}/evidence') WHERE id='{op['HUB_ONLY_JOB']}'",
    ):
        with pytest.raises(ValueError, match="durably fenced"):
            sql(statement)
    assert sql(f"SELECT state||'|'||attempt_count FROM {hub}.result_media_repairs WHERE id='{repair}'") == 'blocked|3'
    for statement in (
        f"UPDATE {hub}.retired_fast_v2_scratch_fence SET active_at=NULL",
        f"DELETE FROM {hub}.retired_fast_v2_scratch_fence",
        f"DELETE FROM {hub}.retired_fast_v2_scratch_keys",
    ):
        with pytest.raises(ValueError, match="immutable"):
            sql(statement)
    # A newly introduced FK is a hold until its guard is explicitly installed.
    sql(f"CREATE TABLE {hub}.new_scratch_reader(id uuid PRIMARY KEY,saved_result uuid REFERENCES {hub}.results(id))")
    with pytest.raises(ValueError, match="coverage changed"):
        sql(f"SELECT check_retired_fast_v2_scratch_guards('{hub}')")
    _fast_v2_install_guards(sql, hub)
    sql(f"SELECT check_retired_fast_v2_scratch_guards('{hub}')")
    with pytest.raises(ValueError, match="durably fenced"):
        sql(f"INSERT INTO {hub}.new_scratch_reader VALUES(gen_random_uuid(),'{p['results'][0]}')")
    sql(f"INSERT INTO {hub}.new_scratch_reader VALUES(gen_random_uuid(),NULL)")


def test_fast_v2_guard_projection_preserves_rules_old_new_documents_and_frozen_rows(
    fast_v2_two_host_peer,
):
    import uuid

    p = fast_v2_two_host_peer
    op, sql, hub = p["op"], p["sql"], p["hub"]
    job, attempt = p["jobs"][0], p["attempts"][0]
    unrelated_result, unrelated_attempt = str(uuid.uuid4()), str(uuid.uuid4())
    bulk = 6 * 1024 * 1024
    bulk_expression = "(SELECT string_agg(md5(n::text),'') FROM generate_series(1,196608) n)"

    # 0266 must leave the existing frozen-row trigger as the authority for
    # report identity changes while the disposal guard is still empty.  LIKE
    # copies do not carry triggers, so install the exact migrated trigger on
    # this isolated schema before exercising it.
    sql(f"""CREATE TRIGGER progressive_worker_report_immutable
      BEFORE UPDATE ON {hub}.progressive_worker_reports FOR EACH ROW WHEN (NOT (
        (OLD.sim_job_id,OLD.sequence,OLD.content_signature,OLD.created_at,OLD.acknowledged_at)
          IS NOT DISTINCT FROM (NEW.sim_job_id,NEW.sequence,NEW.content_signature,NEW.created_at,NEW.acknowledged_at)
        AND progressive_verified_status_transition(OLD.report,NEW.report,OLD.archive_bundle_id,NEW.archive_bundle_id,
          OLD.archived_at,NEW.archived_at,OLD.result_payload_hash,NEW.result_payload_hash)))
      EXECUTE FUNCTION protect_progressive_worker_report()""")
    report_sequence = 900
    sql(f"""INSERT INTO {hub}.progressive_worker_reports
      (sim_job_id,sequence,content_signature,report)
      VALUES('{job}',{report_sequence},repeat('a',64),
        jsonb_build_object('version','1','executionId','{job}','sequence','{report_sequence}'))""")
    with pytest.raises(ValueError, match="Progressive worker report"):
        sql(f"""UPDATE {hub}.progressive_worker_reports
          SET content_signature=repeat('b',64)
          WHERE sim_job_id='{job}' AND sequence={report_sequence}""")

    # The catalog and every installed trigger must retain the 0264 function
    # identity and exact per-column argument JSON after 0266 replaces its body.
    assert sql(f"SELECT retired_fast_v2_scratch_guards_ready('{hub}')::text") == "true"
    assert sql(f"""SELECT count(*) FROM retired_fast_v2_scratch_rules('{hub}') rules
      WHERE NOT EXISTS (
        SELECT FROM pg_trigger trigger
        WHERE trigger.tgrelid=rules.relation_
          AND trigger.tgname='retired_fast_v2_scratch_guard'
          AND trigger.tgenabled='O' AND trigger.tgtype=31
          AND trigger.tgfoid='guard_retired_fast_v2_scratch()'::regprocedure
          AND trigger.tgargs=convert_to(rules.rules_::text,'UTF8')||decode('00','hex'))""") == "0"

    _fast_v2_prepare_test_fence(p, hub)
    sql(f"UPDATE {hub}.retired_fast_v2_scratch_fence SET active_at=clock_timestamp()")

    # SQL NULL in an unkeyed scalar field remains non-matching, and a large
    # evidence_payload is accepted without converting the complete row.
    sql(f"""INSERT INTO {hub}.results(id,airfoil_id,bc_id,aoa_deg)
      SELECT '{unrelated_result}',airfoil_id,bc_id,99 FROM {hub}.results
      WHERE id='{p['results'][0]}';
      INSERT INTO {hub}.result_attempts
        (id,result_id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id,status,evidence_payload)
      SELECT '{unrelated_attempt}','{unrelated_result}',airfoil_id,bc_id,99,NULL,'unrelated-engine',
        'failed',jsonb_build_object('bulk',{bulk_expression})
      FROM {hub}.results WHERE id='{unrelated_result}';""")
    assert int(sql(f"SELECT pg_column_size(evidence_payload) FROM {hub}.result_attempts "
                   f"WHERE id='{unrelated_attempt}'")) >= bulk

    # A no-op UPDATE exits before projection, while OLD and NEW references are
    # both protected when either side carries a retired identity.
    assert sql(f"UPDATE {hub}.result_attempts SET error=error WHERE id='{attempt}' RETURNING id") == attempt
    with pytest.raises(ValueError, match="durably fenced"):
        sql(f"UPDATE {hub}.result_attempts SET error='old-side' WHERE id='{attempt}'")
    with pytest.raises(ValueError, match="durably fenced"):
        sql(f"UPDATE {hub}.result_attempts SET engine_job_id='{job}' WHERE id='{unrelated_attempt}'")

    # Nested strings in an explicitly declared document column still match a
    # retained job path, without consulting unrelated JSON columns.
    document_job = str(uuid.uuid4())
    with pytest.raises(ValueError, match="durably fenced"):
        sql(f"""INSERT INTO {hub}.sim_jobs
          (id,airfoil_id,bc_ids,reference_chord_m,status,engine_state,request_payload)
          SELECT '{document_job}',airfoil_id,bc_ids,reference_chord_m,'cancelled','cancelled',
            jsonb_build_object('nested',jsonb_build_object('path','jobs/{job}/cases/c1'))
          FROM {hub}.sim_jobs WHERE id='{job}'""")

    # A newly installed FK consumer is covered by the same exact rule JSON and
    # cannot point at a retired result after activation.
    sql(f"""CREATE TABLE {hub}.new_scratch_reader(
      id uuid PRIMARY KEY, saved_result uuid REFERENCES {hub}.results(id))""")
    _fast_v2_install_guards(sql, hub)
    with pytest.raises(ValueError, match="durably fenced"):
        sql(f"INSERT INTO {hub}.new_scratch_reader VALUES(gen_random_uuid(),'{p['results'][0]}')")

    # The unrelated row remains writable and its large payload is retained
    # exactly; only its new engine identity is refused above.
    assert int(sql(f"SELECT pg_column_size(evidence_payload) FROM {hub}.result_attempts "
                   f"WHERE id='{unrelated_attempt}'")) >= bulk


def test_fast_v2_retired_media_does_not_break_a_live_poller_batch(fast_v2_two_host_peer):
    import subprocess
    import uuid
    p = fast_v2_two_host_peer
    sql, hub = p['sql'], p['hub']
    result, attempt, repair = [str(uuid.uuid4()) for _ in range(3)]
    sql(f"""INSERT INTO {hub}.results(id,airfoil_id,bc_id,aoa_deg)
      SELECT '{result}',airfoil_id,bc_id,99 FROM {hub}.results WHERE id='{p['results'][0]}';
      INSERT INTO {hub}.result_attempts(id,result_id,airfoil_id,bc_id,aoa_deg,status)
      SELECT '{attempt}',id,airfoil_id,bc_id,99,'failed' FROM {hub}.results WHERE id='{result}';
      INSERT INTO {hub}.result_media_repairs(id,result_id,result_attempt_id,state,evidence_signature,
        attempt_count,max_attempts,last_error)
      VALUES('{repair}','{result}','{attempt}','blocked','current-fixture',3,3,'timed out after 120000 ms');
      UPDATE {hub}.result_media_repairs SET last_error='timed out after 120000 ms' WHERE id='{p['repair_ids'][0]}';""")
    _fast_v2_prepare_test_fence(p, hub)
    sql(f'UPDATE {hub}.retired_fast_v2_scratch_fence SET active_at=clock_timestamp()')
    # Exercise the actual TypeScript batch selector, not a copied SQL fragment.
    script = f"""
      import assert from 'node:assert/strict';
      import postgres from 'postgres';
      import {{drizzle}} from 'drizzle-orm/postgres-js';
      import {{sql}} from 'drizzle-orm';
      import {{requeueLegacyResultMediaRenderTimeouts,requeueRestoredProgressiveMediaRepair,
        discoverMissingResultMediaRepairs,claimNextResultMediaRepair,healExpiredResultMediaRepairClaims,
        reconcileBlockedFinalMediaRepairVerifications,satisfiedResultMediaRepairs}} from './src/media-repair.ts';
      const connection=postgres({{host:process.env.PGHOST,port:Number(process.env.PGPORT),
        database:process.env.PGDATABASE??'aerodb',username:process.env.PGUSER??'aerodb',
        password:process.env.PGPASSWORD,max:1}});
      try {{
        await drizzle(connection).transaction(async tx=>{{
          await tx.execute(sql.raw('SET LOCAL search_path={hub},public'));
          assert.equal(await requeueLegacyResultMediaRenderTimeouts(tx,{{limit:100}}),1);
          assert.equal(await requeueRestoredProgressiveMediaRepair(tx,'{p['results'][0]}','{p['attempts'][0]}','retired-fixture'),false);
          assert.equal(await discoverMissingResultMediaRepairs(tx,{{resultId:'{p['results'][0]}'}}),0);
          assert.equal(await claimNextResultMediaRepair(tx,{{resultId:'{p['results'][0]}'}}),null);
          const healed=await healExpiredResultMediaRepairClaims(tx);
          assert.equal(healed.retrying,0); assert.equal(healed.blocked,0);
          assert.equal(await reconcileBlockedFinalMediaRepairVerifications(tx,{{resultId:'{p['results'][0]}'}}),0);
          assert.equal((await satisfiedResultMediaRepairs(tx,{{resultId:'{p['results'][0]}'}})).length,0);
        }});
      }} finally {{ await connection.end(); }}
    """
    run = subprocess.run(['corepack','pnpm','--filter','@aerodb/db','exec','node','--import','tsx',
                          '--input-type=module','-e',script],cwd=Path(__file__).parents[1],
                         text=True,capture_output=True,timeout=60)
    assert run.returncode == 0, 'local TypeScript media selector failed: ' + run.stderr[-1200:]
    assert sql(f"SELECT state||'|'||attempt_count FROM {hub}.result_media_repairs WHERE id='{repair}'") == 'pending|0'
    assert sql(f"SELECT state||'|'||attempt_count FROM {hub}.result_media_repairs WHERE id='{p['repair_ids'][0]}'") == 'blocked|3'


def test_fast_v2_guard_installation_holds_only_a_busy_relation_and_can_resume(
    fast_v2_two_host_peer, monkeypatch, capsys,
):
    import sys
    p = fast_v2_two_host_peer
    sql, op, hub = p['sql'], p['op'], p['hub']
    sql(f'CREATE TABLE {hub}.busy_reader(id uuid PRIMARY KEY,result_reference uuid REFERENCES {hub}.results(id))')
    with op['database'](True) as older:
        older('BEGIN')
        older(f'LOCK TABLE {hub}.busy_reader IN ROW EXCLUSIVE MODE')
        with op['database'](True) as install:
            held = op['_install_fence_guards'](install)
            assert held['ready'] is False and len(held['held']) == 1
        older('ROLLBACK')
    before = _retention_snapshot(p['volume'])
    monkeypatch.setattr(sys, 'stdin', io.StringIO(json.dumps(p['pairs'])))
    op['controller'](['--install-fence-guards'])
    installed = json.loads(capsys.readouterr().out)
    assert installed['status'] == 'ready' and installed['hub']['held'] == installed['hz']['held'] == []
    assert _retention_snapshot(p['volume']) == before
    assert sql(f'SELECT count(*) FROM {hub}.retired_fast_v2_scratch_fence') == '0'


def _fast_v2_cli(peer, monkeypatch, capsys, reviewed=None, discard=None):
    import sys

    with monkeypatch.context() as patch:
        patch.setattr(sys, "stdin", io.StringIO(json.dumps(reviewed if reviewed is not None else peer["pairs"])))
        peer["op"]["controller"]([] if discard is None else ["--discard", discard])
    return json.loads(capsys.readouterr().out.splitlines()[-1])


def test_fast_v2_two_host_cli_preview_is_read_only_consistent_and_does_not_block_writers(
    fast_v2_two_host_peer, monkeypatch, capsys,
):
    p = fast_v2_two_host_peer
    op, sql, hub, hz, volume = (p[key] for key in ("op", "sql", "hub", "hz", "volume"))
    assert sql(f"SELECT count(*) FROM {hub}.retained_fast_v2_benchmarks") == "1"
    assert sql(f"SELECT count(*) FROM {hz}.retained_fast_v2_benchmarks") == "0"
    assert sql(f"SELECT count(*) FROM {hub}.progressive_remote_dispatches") == "61"
    assert sql(f"SELECT count(*) FROM {hz}.result_attempts") == "55"
    before_files = _retention_snapshot(volume)
    def evidence():
        tables = ("retained_fast_v2_benchmarks", "sim_jobs", "result_attempts", "results",
                  "solver_evidence_artifacts", "solver_evidence_archives", "solver_evidence_blobs",
                  "sync_sweep_promises", "sync_brokered_evidence_uploads",
                  "progressive_worker_submission_intents",
                  "sim_campaigns", "registered_remote_solvers")
        return {(schema, table): sql(f"""SELECT encode(sha256(convert_to(jsonb_agg(to_jsonb(r)
          ORDER BY to_jsonb(r)::text)::text,'UTF8')),'hex') FROM {schema}.{table} r""")
                for schema in (hub, hz) for table in tables}
    before_rows = evidence()
    phases, snapshots = set(), []
    def locks(schema):
        return set(sql(f"SELECT DISTINCT mode FROM pg_locks WHERE pid={p['pids'][schema]} "
                       "AND relation IS NOT NULL AND granted").splitlines())
    def idle_hub():
        assert sql(f"SELECT state||'|'||(xact_start IS NULL)::text FROM pg_stat_activity "
                   f"WHERE pid={p['pids'][hub]}") == "idle|true"
        assert not locks(hub)
    def writer(schema):
        sql(f"""BEGIN; SET LOCAL lock_timeout='100ms';
          SELECT id FROM {schema}.sim_jobs WHERE id='{p['jobs'][0]}' FOR UPDATE NOWAIT;
          UPDATE {schema}.sim_jobs SET "updatedAt"="updatedAt" WHERE id='{p['jobs'][0]}';
          UPDATE {schema}.sim_campaigns SET "updatedAt"="updatedAt" WHERE id='{op['SOURCE_CAMPAIGN']}';
          UPDATE {schema}.registered_remote_solvers SET last_heartbeat_at=last_heartbeat_at WHERE id='{p['solver']}';
          COMMIT;""")
    def observe(schema, text, rows):
        if not text.startswith("WITH "):
            return
        assert p["active"][schema]("SHOW transaction_read_only") == ["on"]
        assert p["active"][schema]("SHOW transaction_isolation") == ["repeatable read"]
        assert locks(schema) <= {"AccessShareLock"}
        snapshots.append(schema)
    p["observers"].append(observe)
    verify = op["verify_gcs_blob"]
    def cloud(blob):
        if "gcs" not in phases:
            idle_hub()
            writer(hub)
            phases.add("gcs")
        verify(blob)
    monkeypatch.setitem(op, "verify_gcs_blob", cloud)
    worker = op["worker_call"]
    def ssh(scope, plans):
        idle_hub()
        writer(hub)
        phases.add("ssh")
        return worker(scope, plans)
    monkeypatch.setitem(op, "worker_call", ssh)
    native = op["retire"]
    def native_preview(*args, **kwargs):
        assert args[3] is False and p["active"].keys() == {hub, hz}
        if "native" not in phases:
            idle_hub()
            assert locks(hz) <= {"AccessShareLock"}
            # A real concurrent update commits while HZ holds a snapshot.
            # Rereading inside that snapshot still returns the exact old rows.
            query = p["active"][hz]
            initial = query(op["worker_locked_sql"](p["scope"]))
            sql(f"UPDATE {hz}.sim_jobs SET completed_cases=completed_cases+1 WHERE id='{p['jobs'][0]}'")
            assert query(op["worker_locked_sql"](p["scope"])) == initial
            sql(f"UPDATE {hz}.sim_jobs SET completed_cases=completed_cases-1 WHERE id='{p['jobs'][0]}'")
            writer(hz)
            phases.add("native")
        return native(*args, **kwargs)
    monkeypatch.setitem(op, "retire", native_preview)
    preview = _fast_v2_cli(p, monkeypatch, capsys)
    assert preview["hubJobs"] == 62 and preview["workerJobs"] == 61 and preview["eligibleJobs"] == 60
    assert preview["held"] == p["expected_holds"]
    assert preview["completedCases"] == 55 and preview["retainedAttempts"] == 54
    assert preview["retainedResults"] == preview["retainedArchives"] == preview["retainedBlobs"] == 51
    assert preview["jobOwnedResults"] == preview["currentAttemptResults"] == 12
    assert preview["hubOnlyJob"] not in {row[0] for row in preview["reviewed"]}
    assert len(preview["reviewed"]) == 61 and op["digest"](preview["reviewed"]) == preview["sha"]
    assert preview["applyBlocked"] is None and preview['backupRequired'] is False
    assert phases == {"ssh", "native"} and hub in snapshots and hz in snapshots
    assert p["gcs_reads"] == []
    assert _fast_v2_cli(p, monkeypatch, capsys) == preview
    assert evidence() == before_rows and _retention_snapshot(volume) == before_files
    before_events = list(p["events"])
    for invoke in (
        lambda: op["inspect_all"](lambda *a: pytest.fail("apply opened a snapshot"), p["pairs"], {}),
        lambda: p["transport"](p["scope"], {}),
        lambda: op["remote"](p["scope"], {}),
    ):
        with pytest.raises(ValueError, match="exact reviewed plan"):
            invoke()
    assert p["events"] == before_events and _retention_snapshot(volume) == before_files
    job, promise, attempt, result = p["jobs"][0], p["promises"][0], p["attempts"][0], p["results"][0]
    faults = [
        (f"UPDATE {hub}.retained_fast_v2_benchmarks SET proof_hash='{'f' * 64}'",
         f"UPDATE {hub}.retained_fast_v2_benchmarks SET proof_hash='{p['hash']}'", "Hub retained benchmark"),
        (f"UPDATE {hub}.result_attempts SET engine_job_id='{op['HUB_ONLY_JOB']}' WHERE id='{attempt}'",
         f"UPDATE {hub}.result_attempts SET engine_job_id='{job}' WHERE id='{attempt}'", "Hub retained benchmark"),
        (f"UPDATE {hub}.results SET id='ffffffff-ffff-4fff-8fff-ffffffffffff' WHERE id='{result}'",
         f"UPDATE {hub}.results SET id='{result}' WHERE id='ffffffff-ffff-4fff-8fff-ffffffffffff'", "Hub retained benchmark"),
        (f"UPDATE {hub}.sim_jobs SET engine_state=NULL WHERE id='{op['HUB_ONLY_JOB']}'",
         f"UPDATE {hub}.sim_jobs SET engine_state='cancelled' WHERE id='{op['HUB_ONLY_JOB']}'", "Hub retained benchmark"),
        (f"""UPDATE {hub}.sim_jobs SET "ingestedAt"='2026-10-31' WHERE id='{op['HELD_JOB']}'""",
         f"""UPDATE {hub}.sim_jobs SET "ingestedAt"=NULL WHERE id='{op['HELD_JOB']}'""", "unmatched Hub completion"),
        (f"""UPDATE {hz}.progressive_worker_submission_intents SET assignment_signature='{'f' * 64}',
          "authorization"=jsonb_set("authorization",'{{contentSignature}}',to_jsonb('{'f' * 64}'::text))
          WHERE sim_job_id='{job}'""",
         f"""UPDATE {hz}.progressive_worker_submission_intents SET assignment_signature='{p['pairs'][0][1]}',
          "authorization"=jsonb_set("authorization",'{{contentSignature}}',to_jsonb('{p['pairs'][0][1]}'::text))
          WHERE sim_job_id='{job}'""",
         "HZ dispatch or closed-owner"),
    ]
    for corrupt, restore, message in faults:
        sql(corrupt)
        try:
            with pytest.raises(ValueError, match=message):
                _fast_v2_cli(p, monkeypatch, capsys)
            assert _retention_snapshot(volume) == before_files
        finally:
            sql(restore)
    with (volume / "jobs" / p["jobs"][46] / ".execute.lock").open("rb") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        busy = _fast_v2_cli(p, monkeypatch, capsys)
        assert busy["eligibleJobs"] == 59 and p["jobs"][46] in busy["held"]
    assert evidence() == before_rows and _retention_snapshot(volume) == before_files
    assert not p["active"]


@pytest.mark.parametrize("reason", ["extra-result", "extra-attempt", "foreign-reference", "remote-continuation",
                                  "native-marker", "unknown-file", "expired-claim", "live-campaign", "shared-file", "redirected-root"])
def test_fast_v2_two_host_cli_keeps_independent_jobs_eligible(
    fast_v2_two_host_peer, monkeypatch, capsys, reason,
):
    p = fast_v2_two_host_peer
    op, sql, hub, hz, volume = (p[key] for key in ("op", "sql", "hub", "hz", "volume"))
    job = p["jobs"][0]
    root = volume / "jobs" / job
    if reason == "extra-result":
        sql(f"""INSERT INTO {hz}.results(id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id)
          SELECT 'ffffffff-ffff-4fff-8fff-ffffffffffff',airfoil_id,bc_id,99,sim_job_id,engine_job_id
          FROM {hub}.results WHERE id='{p['results'][0]}'""")
    elif reason == "extra-attempt":
        sql(f"""INSERT INTO {hz}.result_attempts(id,result_id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id,engine_case_slug,status)
          SELECT 'ffffffff-ffff-4fff-8fff-ffffffffffff',result_id,airfoil_id,bc_id,99,sim_job_id,engine_job_id,'extra-local','failed'
          FROM {hz}.result_attempts WHERE id='{p['attempts'][0]}'""")
    elif reason == "foreign-reference":
        sql(f"""INSERT INTO {hz}.sim_jobs(id,engine_job_id,airfoil_id,bc_ids,reference_chord_m,status,engine_state)
          SELECT 'ffffffff-ffff-4fff-8fff-ffffffffffff',id::text,airfoil_id,bc_ids,reference_chord_m,
            'cancelled','cancelled' FROM {hz}.sim_jobs WHERE id='{job}'""")
    elif reason == 'remote-continuation':
        sql(f"""INSERT INTO {hz}.sim_jobs(id,engine_job_id,airfoil_id,bc_ids,reference_chord_m,status,engine_state,request_payload)
          SELECT 'ffffffff-ffff-4fff-8fff-ffffffffffff','ffffffff-ffff-4fff-8fff-ffffffffffff',airfoil_id,bc_ids,
            reference_chord_m,'pending','pending',jsonb_build_object('remoteProgressiveExecution',
              jsonb_build_object('request',jsonb_build_object('continue_from',jsonb_build_object('engine_job_id','{job}'))))
          FROM {hz}.sim_jobs WHERE id='{job}'""")
    elif reason == 'native-marker':
        _write(root / "nested/.forensic-hold.manual", b"do not remove")
    elif reason == 'unknown-file':
        _write(root / 'unknown-operator-note.txt', b'unknown content must remain held')
    elif reason == 'shared-file':
        os.link(root / 'status.json', volume / 'unrelated-status.json')
    elif reason == 'redirected-root':
        moved = volume / 'unrelated-job'
        root.rename(moved)
        root.symlink_to(moved, target_is_directory=True)
    elif reason == 'live-campaign':
        sql(f"UPDATE {hz}.sim_jobs SET campaign_id='{op['CAMPAIGN']}' WHERE id='{job}'")
    else:
        sql(f"UPDATE {hz}.sim_jobs SET ingest_lease_token=gen_random_uuid(),ingest_lease_expires_at='2026-01-01' WHERE id='{job}'")
    original = _retention_snapshot(root)
    held_original = _retention_snapshot(volume / "jobs" / op["HELD_JOB"])
    preview = _fast_v2_cli(p, monkeypatch, capsys)
    assert preview["eligibleJobs"] == 59 and set(preview["held"]) == {job, *p["expected_holds"]}
    assert preview["held"][op["HELD_JOB"]] == "unmatched-completed-case"
    assert _fast_v2_cli(p, monkeypatch, capsys) == preview
    discarded = _fast_v2_cli(p, monkeypatch, capsys, preview["reviewed"], preview["sha"])
    assert discarded['mode'] == 'apply' and discarded['held'] == preview['held']
    assert discarded['eligibleJobs'] == 59
    assert _retention_snapshot(root) == original
    assert _retention_snapshot(volume / "jobs" / op["HELD_JOB"]) == held_original
    assert not list((volume / "submissions" / job).glob(".retir*"))
    assert not (volume / "jobs" / p["jobs"][1]).exists()


def test_fast_v2_two_host_cli_rechecks_references_after_external_operations(
    fast_v2_two_host_peer, monkeypatch, capsys,
):
    p = fast_v2_two_host_peer
    op, sql, hub = p["op"], p["sql"], p["hub"]
    inserted = False
    def insert_reader():
        nonlocal inserted
        if not inserted:
            sql(f"""INSERT INTO {hub}.sim_jobs(id,parent_job_id,airfoil_id,bc_ids,reference_chord_m,status,engine_state)
              SELECT 'ffffffff-ffff-4fff-8fff-ffffffffffff',id,airfoil_id,bc_ids,reference_chord_m,
                'cancelled','cancelled' FROM {hub}.sim_jobs WHERE id='{p['jobs'][0]}'""")
            inserted = True
    worker = op["worker_call"]
    def new_reader(scope, plans):
        output = worker(scope, plans)
        insert_reader()
        return output
    monkeypatch.setitem(op, "worker_call", new_reader)
    with pytest.raises(ValueError, match="Hub scope changed during HZ preview"):
        _fast_v2_cli(p, monkeypatch, capsys)
    assert inserted and len(list((p["volume"] / "jobs").glob("00000000-*"))) == 47
    assert not list((p["volume"] / "submissions").glob("*/.retir*"))


def test_fast_v2_two_host_hub_proof_reads_one_snapshot_then_rejects_later_drift(
    fast_v2_two_host_peer, monkeypatch, capsys,
):
    p = fast_v2_two_host_peer
    changed, same_snapshot = False, False
    def observe(schema, text, rows):
        nonlocal changed, same_snapshot
        if schema != p["hub"]:
            return
        if text.startswith("WITH chosen") and not changed:
            changed = True
            p["sql"](f"UPDATE {schema}.retained_fast_v2_benchmarks SET proof_hash='{'f' * 64}'")
        elif text.startswith("WITH old") and changed and not same_snapshot:
            p["op"]["check_results"]("\n".join(rows))
            same_snapshot = True
    p["observers"].append(observe)
    before = _retention_snapshot(p["volume"])
    with pytest.raises(ValueError, match="Hub retained benchmark"):
        _fast_v2_cli(p, monkeypatch, capsys)
    assert changed and same_snapshot
    assert p["gcs_reads"] == [] and _retention_snapshot(p["volume"]) == before
    assert not p["active"]


def test_fast_v2_two_host_discard_is_cloud_independent_and_resumes_only_sealed_files(
    fast_v2_two_host_peer, monkeypatch, capsys,
):
    p = fast_v2_two_host_peer
    op, sql, hub, hz, volume = (p[key] for key in ('op','sql','hub','hz','volume'))
    # These bytes are explicitly disposable even when their old cloud metadata
    # cannot serve as a backup. All original scientific rows must survive.
    sql(f"UPDATE {hub}.solver_evidence_blobs SET backend='volume',bucket=NULL,generation=NULL WHERE id='{p['blobs'][0]}'")
    monkeypatch.setitem(op, 'verify_gcs_blob', lambda *a: pytest.fail('disposal must not contact cloud storage'))
    def evidence():
        return {(schema, table): sql(f"SELECT encode(sha256(convert_to(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text)::text,'UTF8')),'hex') FROM {schema}.{table} r")
                for schema in (hub,hz) for table in ('sim_jobs','results','result_attempts','result_media_repairs',
                  'progressive_work','progressive_cfd_units','progressive_cfd_attempts','solver_evidence_artifacts',
                  'solver_evidence_archives','solver_evidence_blobs')}
    before = evidence()
    held = _retention_snapshot(volume / 'jobs' / op['HELD_JOB'])
    preview = _fast_v2_cli(p, monkeypatch, capsys)
    assert preview['eligibleJobs'] == 60 and preview['held'] == p['expected_holds']
    native_remove = shutil.rmtree
    interrupted = False
    first_stage = volume / 'submissions' / p['jobs'][0] / ('.retiring-fast-v2-' + p['hash'])
    def interrupt(path, *args, **kwargs):
        nonlocal interrupted
        if Path(path) == first_stage and not interrupted:
            interrupted = True
            (first_stage / 'status.json').unlink()
            raise OSError('fixture interruption after a real partial unlink')
        return native_remove(path, *args, **kwargs)
    interrupt.avoids_symlink_attacks = native_remove.avoids_symlink_attacks
    monkeypatch.setattr(shutil, 'rmtree', interrupt)
    partial = _fast_v2_cli(p, monkeypatch, capsys, preview['reviewed'], preview['sha'])
    assert interrupted and partial['held'][p['jobs'][0]] == 'native-owner-changed-or-interrupted-discard'
    assert first_stage.is_dir() and not (volume / 'jobs' / p['jobs'][0]).exists()
    assert evidence() == before
    # An unexpected file cannot be smuggled into a previously sealed stage.
    unexpected = _write(first_stage / 'runtime.json', b'hold new bytes')
    refused = _fast_v2_cli(p, monkeypatch, capsys, preview['reviewed'], preview['sha'])
    assert refused['held'][p['jobs'][0]] == 'native-owner-changed-or-interrupted-discard'
    assert unexpected.read_bytes() == b'hold new bytes'
    unexpected.unlink()  # remove only the injected fixture, then retry the same plan
    complete = _fast_v2_cli(p, monkeypatch, capsys, preview['reviewed'], preview['sha'])
    assert complete['held'] == p['expected_holds'] and complete['eligibleJobs'] == 60
    assert complete['jobs'][p['jobs'][0]]['status'] == 'retired'
    assert not first_stage.exists() and evidence() == before
    assert _retention_snapshot(volume / 'jobs' / op['HELD_JOB']) == held
    assert p['keep'].read_bytes() == b'unrelated current solver files'
    again = _fast_v2_cli(p, monkeypatch, capsys, preview['reviewed'], preview['sha'])
    assert again['eligibleJobs'] == 60 and all(row['status'] in ('already-retired','absent') for row in again['jobs'].values())
    assert not list((volume / 'submissions').glob('*/.retiring-*.inventory'))
    assert p['gcs_reads'] == []


@pytest.mark.parametrize("scenario,starts,bodies", [
    ("drains", 2, 1), ("mixed", 1, 0), ("no-witness", 1, 0), ("client-arrives", 1, 0),
    ("expires", 1, 0), ("churn", 3, 0), ("other-error", 1, 0), ("rollback-error", 1, 0),
    ("body-error", 2, 1), ("commit-error", 2, 1),
])
def test_fast_v2_fixture_retries_only_pre_entry_vacuum(scenario, starts, bodies):
    """Drive the real context manager with a scripted transaction trace, without a second DB fixture."""
    import runpy
    from types import SimpleNamespace

    adopted = runpy.run_path(str(Path(__file__).parents[1] /
                                 "scripts/deploy/retire-finished-fast-v2-hz-scratch.py"))["_adopt_fence"]
    events = []
    now = 0.0
    in_transaction = False

    def sleep(seconds):
        nonlocal now
        assert not in_transaction and 0 < seconds <= 0.05
        now += 3 if scenario == "expires" else seconds

    def query(statement):
        nonlocal in_transaction
        events.append(statement)
        if statement.startswith("BEGIN"):
            assert not in_transaction
            in_transaction = True
        elif statement.startswith("SELECT (proof_hash="):
            return ["true|true|false"]
        elif "FROM pg_stat_activity a,retired_fast_v2_scratch_fence f" in statement:
            if scenario == "other-error":
                raise ValueError("statement timeout")
            return ["false" if scenario == "churn" or "ROLLBACK" not in events else "true"]
        elif statement.startswith("SELECT CASE"):
            if in_transaction:
                return [{"mixed": "held", "no-witness": "clear"}.get(scenario, "vacuum")]
            if scenario == "client-arrives":
                return ["held"]
            return ["vacuum" if not now else "clear"]
        elif statement == "ROLLBACK":
            if scenario == "rollback-error":
                raise ValueError("rollback failed")
            in_transaction = False
        elif statement == "COMMIT":
            if scenario == "commit-error":
                raise ValueError(_FAST_V2_ADOPTION_HELD)
            in_transaction = False
        return []

    timer = SimpleNamespace(monotonic=lambda: now, sleep=sleep)
    outcome = contextlib.nullcontext() if scenario == "drains" else pytest.raises(ValueError)
    with outcome as failure:
        with _fast_v2_fixture_adoption(adopted, query, "hub", "a" * 64, {}, timer):
            events.append("BODY")
            if scenario == "body-error":
                raise ValueError(_FAST_V2_ADOPTION_HELD)
    if failure is not None:
        errors = {"other-error": "statement timeout", "rollback-error": "rollback failed"}
        assert failure.value.args == (errors.get(scenario, _FAST_V2_ADOPTION_HELD),)
    assert events.count("BEGIN ISOLATION LEVEL READ COMMITTED") == starts
    assert events.count("SELECT check_retired_fast_v2_scratch_guards()") == starts
    assert events.count("BODY") == bodies
    assert events.count("COMMIT") == int(scenario in ("drains", "commit-error"))
    assert events.count("ROLLBACK") == starts - int(scenario == "drains")


def test_fast_v2_adoption_waits_for_old_snapshots_without_holding_shared_writers(
    fast_v2_two_host_peer, monkeypatch, capsys,
):
    p = fast_v2_two_host_peer
    op, sql, hub, volume = (p[key] for key in ('op','sql','hub','volume'))
    before = _retention_snapshot(volume)
    with op['database'](True) as older:
        older('BEGIN ISOLATION LEVEL REPEATABLE READ')
        assert older('SELECT count(*) FROM retired_fast_v2_scratch_keys') == ['0']
        preview = _fast_v2_cli(p, monkeypatch, capsys)
        with pytest.raises(ValueError, match='transactions predating preparation'):
            _fast_v2_cli(p, monkeypatch, capsys, preview['reviewed'], preview['sha'])
        # A deliberate old client must refuse immediately, even alongside vacuum.
        assert sum("FROM pg_stat_activity a,retired_fast_v2_scratch_fence f" in statement
                   for schema, statement in p["events"] if schema == hub) == 1
        assert _retention_snapshot(volume) == before
        assert sql(f"SELECT (active_at IS NULL)::text FROM {hub}.retired_fast_v2_scratch_fence") == 'true'
        sql(f"BEGIN; SET LOCAL lock_timeout='100ms'; UPDATE {hub}.sim_campaigns SET notes='still writable' WHERE id='{op['SOURCE_CAMPAIGN']}'; COMMIT")
        older('ROLLBACK')
    complete = _fast_v2_cli(p, monkeypatch, capsys, preview['reviewed'], preview['sha'])
    assert complete['eligibleJobs'] == 60 and complete['held'] == p['expected_holds']


@pytest.mark.parametrize('fault', ['pending-repair','unexhausted-repair','expired-repair-claim','selected-recovery','different-repair-error',
                                  'unfinished-delivery','open-unit','unfinished-attempt','new-work','new-reference','extra-hub-result'])
def test_fast_v2_obsolete_adoption_does_not_generalize_to_live_or_ambiguous_data(
    fast_v2_two_host_peer, monkeypatch, capsys, fault,
):
    p = fast_v2_two_host_peer
    sql, hub, op = p['sql'], p['hub'], p['op']
    repair = p['repair_ids'][0]
    if fault == 'pending-repair':
        sql(f"UPDATE {hub}.result_media_repairs SET state='pending' WHERE id='{repair}'")
    elif fault == 'unexhausted-repair':
        sql(f"UPDATE {hub}.result_media_repairs SET attempt_count=2 WHERE id='{repair}'")
    elif fault == 'expired-repair-claim':
        sql(f"UPDATE {hub}.result_media_repairs SET claim_token=gen_random_uuid(),claim_expires_at='2026-01-01' WHERE id='{repair}'")
    elif fault == 'selected-recovery':
        sql(f"UPDATE {hub}.result_media_repairs SET selected_recovery_receipt_id=gen_random_uuid() WHERE id='{repair}'")
    elif fault == 'different-repair-error':
        sql(f"UPDATE {hub}.result_media_repairs SET last_error='timed out after 120000 ms' WHERE id='{repair}'")
    elif fault == 'unfinished-delivery':
        sql(f"UPDATE {hub}.result_media_repairs SET state='done',downstream_finalized_at=NULL WHERE id='{repair}'")
    elif fault == 'open-unit':
        sql(f"UPDATE {hub}.progressive_cfd_units SET state='pending' WHERE id='{p['unit_ids'][0]}'")
    elif fault == 'unfinished-attempt':
        sql(f"UPDATE {hub}.progressive_cfd_attempts SET finished_at=NULL WHERE token='{p['tokens'][0]}'")
    elif fault == 'new-work':
        sql(f"INSERT INTO {hub}.progressive_work(generation_id,target_id,stage,state) VALUES('{op['GENERATIONS'][0]}','unreviewed',1,'complete')")
    elif fault == 'extra-hub-result':
        sql(f"INSERT INTO {hub}.results(id,airfoil_id,bc_id,aoa_deg,sim_job_id) SELECT gen_random_uuid(),airfoil_id,bc_id,99,sim_job_id FROM {hub}.results WHERE id='{p['results'][0]}'")
    else:
        sql(f"CREATE TABLE {hub}.new_live_reader(id uuid PRIMARY KEY,result_reference uuid REFERENCES {hub}.results(id))")
        _fast_v2_install_guards(sql, hub)
        sql(f"INSERT INTO {hub}.new_live_reader VALUES(gen_random_uuid(),'{p['results'][0]}')")
    before = _retention_snapshot(p['volume'])
    preview = _fast_v2_cli(p, monkeypatch, capsys)
    assert preview['eligibleJobs'] == 0 and len(preview['held']) == 61
    discarded = _fast_v2_cli(p, monkeypatch, capsys, preview['reviewed'], preview['sha'])
    assert discarded['eligibleJobs'] == 0 and discarded['held'] == preview['held']
    assert _retention_snapshot(p['volume']) == before
    assert sql(f'SELECT count(*) FROM {hub}.retired_fast_v2_scratch_fence') == '0'


def test_fast_v2_two_host_exact_attempt_graph_counts_and_indexed_scope_equivalence(
    fast_v2_two_host_peer, monkeypatch, capsys,
):
    p = fast_v2_two_host_peer
    op, sql, hub, hz = p["op"], p["sql"], p["hub"], p["hz"]
    with op["database"](True) as query:
        query(op["READ_ONLY_BEGIN"])
        try:
            raw, = query(op["hub_scope_sql"](p["pairs"]))
            value = json.loads(raw)
            assert value["proofOk"] is True
            expected = dict(proofJobs=62, lockedJobs=61, proofAttempts=54, lockedAttempts=54,
                            proofResults=51, lockedResults=51, lockedArtifacts=3523,
                            proofArchives=51, lockedArchives=51, proofBlobs=51, lockedBlobs=51,
                            jobOwnedResults=12, currentAttemptResults=12)
            assert {key: value[key] for key in expected} == expected
            assert value["hubOnly"]["canonical_attempts"] == 0
            assert len(op["_scope_rows"](raw, p["pairs"])) == 61
            # Inspect the exact generated archive/artifact scope. UNION of
            # indexed identity joins must retain every row selected by the
            # former OR expression, including overlapping ownership paths.
            prefix = op["hub_scope_sql"](p["pairs"]).split("), scope AS MATERIALIZED (", 1)[0] + ")"
            check = prefix + """, legacy AS (
              SELECT id FROM solver_evidence_artifacts
              WHERE result_attempt_id IN (SELECT id FROM locked_attempts)
                 OR result_id IN (SELECT id FROM locked_results)
                 OR sim_job_id IN (SELECT id FROM locked_jobs)
            ) SELECT (SELECT count(*) FROM locked_artifacts),
              NOT EXISTS((SELECT id FROM legacy EXCEPT SELECT id FROM locked_artifacts)
                UNION ALL (SELECT id FROM locked_artifacts EXCEPT SELECT id FROM legacy))"""
            assert query(check) == ["3523|t"]
            query("EXPLAIN (FORMAT JSON, COSTS OFF) " + prefix + " SELECT count(*) FROM locked_artifacts")
        finally:
            query("ROLLBACK")
    worker_sql = op["worker_locked_sql"](p["scope"])
    assert "locked_attempt_ids AS MATERIALIZED" in worker_sql
    assert "job_child_refs AS MATERIALIZED" in worker_sql
    assert "prestart_reports AS MATERIALIZED" in worker_sql
    assert "never_started_cancellation_fence" in worker_sql
    assert "LEFT JOIN progressive_worker_submission_intents i" in worker_sql
    assert "starts_with(a.storage_key,'jobs/')" in worker_sql
    assert "split_part(a.storage_key,'/',2)=c.id::text" in worker_sql
    assert "a.engine_job_id IS DISTINCT FROM split_part(a.storage_key,'/',2)" in worker_sql
    assert "starts_with(m.storage_key,'jobs/')" in worker_sql
    assert "split_part(m.storage_key,'/',2)=c.id::text" in worker_sql
    assert "FROM solver_evidence_artifacts a JOIN chosen c ON c.id::text=CASE" not in worker_sql
    chosen = ",".join(f"('{row['id']}'::uuid)" for row in p["scope"])
    with op["database"](False) as query:
        query(op["READ_ONLY_BEGIN"])
        try:
            actual = query(worker_sql)
            legacy = query(f"""WITH chosen(id) AS (VALUES {chosen})
              SELECT a.sim_job_id,count(*) FROM result_attempts a
              WHERE a.sim_job_id IN (SELECT id FROM chosen)
                 OR a.engine_job_id IN (SELECT id::text FROM chosen)
              GROUP BY a.sim_job_id ORDER BY a.sim_job_id""")
            expected_counts = dict(line.split("|") for line in legacy)
            observed_counts = {line.split("|")[0]: line.split("|")[5] for line in actual}
            assert observed_counts == {
                row["id"]: expected_counts.get(row["id"], "0") for row in p["scope"]
            }
        finally:
            query("ROLLBACK")
    assert sql(f"""SELECT count(*) FROM {hub}.results WHERE sim_job_id IS NOT NULL
      AND current_result_attempt_id IS NOT NULL""") == "0"
    # Historical HZ can contain a signed cancellation that never acquired an
    # engine namespace or submission intent. It remains in the exact 61-job
    # identity result, but its authenticated zero-work report is held out of
    # release so preview output never claims a deletion.
    no_start_scope = [dict(row) for row in p["scope"]]
    no_start = no_start_scope[-2]
    no_start["completed_cases"] = 0
    report = {
        "version": "1", "executionId": no_start["id"], "sequence": "1",
        "assignmentSignature": no_start["signature"], "solverId": no_start["solver_id"],
        "status": {"state": "cancelled", "total_cases": 0, "completed_cases": 0},
        "result": None,
        "stopProof": {"job_id": no_start["id"], "execution_stopped": True,
                      "producer_stopped": True, "namespace_verified": True,
                      "remaining": [], "error": None, "fence": "cancel_marker",
                      "ownership_basis": "never_started_cancellation_fence"},
    }
    report_json = json.dumps(report, separators=(",", ":")).replace("'", "''")
    sql(f"""UPDATE {hz}.sim_jobs SET engine_job_id=NULL,status='cancelled',engine_state='cancelled',
        total_cases=0,completed_cases=0,stripped_at=NULL WHERE id='{no_start['id']}';
      DELETE FROM {hz}.progressive_worker_submission_intents WHERE sim_job_id='{no_start['id']}';
      INSERT INTO {hz}.progressive_worker_reports(sim_job_id,sequence,content_signature,report,acknowledged_at)
        VALUES('{no_start['id']}',1,'{'a' * 64}','{report_json}'::jsonb,'2026-10-31');""")
    no_start_sql = op["worker_locked_sql"](no_start_scope)
    with op["database"](False) as query:
        query(op["READ_ONLY_BEGIN"])
        try:
            rows = query(no_start_sql)
            by_id = {line.split("|")[0]: line.split("|") for line in rows}
            assert len(rows) == 61 and by_id[no_start["id"]][8:] == ["t", "t"]
        finally:
            query("ROLLBACK")
    sql(f"UPDATE {hz}.progressive_worker_reports SET acknowledged_at=NULL WHERE sim_job_id='{no_start['id']}'")
    with op["database"](False) as query:
        query(op["READ_ONLY_BEGIN"])
        try:
            changed = query(no_start_sql)
            changed_by_id = {line.split("|")[0]: line.split("|") for line in changed}
            assert len(changed) == 61 and changed_by_id[no_start["id"]][8:] == ["f", "t"]
        finally:
            query("ROLLBACK")
    sql(f"UPDATE {hz}.progressive_worker_reports SET acknowledged_at='2026-10-31' WHERE sim_job_id='{no_start['id']}'")
    # A new attempt on the SAME benchmark job is still outside the retained
    # exact attempt list. Job membership must never hide that dependency.
    extra = "ffffffff-ffff-4fff-8fff-fffffffffff1"
    attempt = p["attempts"][0]
    sql(f"""INSERT INTO {hub}.result_attempts(id,result_id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id,status)
      SELECT '{extra}',result_id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id,'failed'
      FROM {hub}.result_attempts WHERE id='{attempt}'""")
    extra_preview = _fast_v2_cli(p, monkeypatch, capsys)
    assert extra_preview['eligibleJobs'] == 0 and len(extra_preview['held']) == 61
    sql(f"DELETE FROM {hub}.result_attempts WHERE id='{extra}'")
    # Move one duplicate edge outside the proof while all 51 original result
    # IDs remain reachable. Selecting through proof IDs first would hide it.
    extra_result = "ffffffff-ffff-4fff-8fff-fffffffffff2"
    sql(f"""INSERT INTO {hub}.results(id,airfoil_id,bc_id,aoa_deg)
      SELECT '{extra_result}',airfoil_id,bc_id,999 FROM {hub}.results WHERE id='{p['results'][0]}';
      UPDATE {hub}.result_attempts SET result_id='{extra_result}',aoa_deg=999 WHERE id='{p['attempts'][51]}'""")
    with pytest.raises(ValueError, match="Hub retained benchmark.*"):
        _fast_v2_cli(p, monkeypatch, capsys)
    assert not list((p["volume"] / "submissions").glob("*/.retir*"))


def test_fast_v2_scratch_generation_readback_checks_all_bytes_without_cloud_access(monkeypatch):
    """Isolate the existing operator's streaming transport integrity boundary."""
    import runpy
    import google_crc32c
    from google.cloud import storage

    op = runpy.run_path(str(Path(__file__).parents[1] /
                           "scripts/deploy/retire-finished-fast-v2-hz-scratch.py"))
    payload = b"immutable generation fixture"
    blob = dict(id="00000000-0000-4000-8000-000000000001", backend="gcs", bucket="retention-fixture",
                object_key="fixture/archive.tar.zst", generation="18446744073709551615",
                sha256=hashlib.sha256(payload).hexdigest(), byte_size=len(payload),
                crc32c=base64.b64encode(google_crc32c.value(payload).to_bytes(4, "big")).decode(),
                uncompressed_tar_sha256="b" * 64, uncompressed_tar_byte_size=512,
                compression="zstd", verified_at="2026-10-31T00:00:00+00:00")
    calls, closed = [], []
    class RemoteBlob:
        def download_to_file(self, sink, **kwargs):
            assert kwargs == dict(if_generation_match=int(blob["generation"]), checksum="crc32c",
                                  raw_download=True, timeout=55, retry=None)
            assert self.chunk_size == 1024**2
            calls.append(kwargs)
            sink.write(payload[:4])
            sink.write(payload[4:])
    class Client:
        def bucket(self, name):
            assert name == blob["bucket"]
            return self
        def blob(self, key, *, generation):
            assert key == blob["object_key"] and generation == int(blob["generation"])
            return RemoteBlob()
        def close(self):
            closed.append(True)
    monkeypatch.setattr(storage, "Client", Client)
    op["verify_gcs_blob"](blob)
    for key, value in (("backend", "volume"), ("bucket", ""), ("generation", "0"),
                       ("generation", "18446744073709551616"), ("object_key", "../archive"),
                       ("sha256", None), ("byte_size", True), ("verified_at", None),
                       ("uncompressed_tar_sha256", "bad"), ("crc32c", "AAAAAB==")):
        with pytest.raises(ValueError, match="strict GCS custody"):
            op["verify_gcs_blob"]({**blob, key: value})
    assert len(calls) == 1
    for key, value in (("sha256", "0" * 64), ("crc32c", "AAAAAA=="),
                       ("byte_size", len(payload) + 1), ("byte_size", len(payload) - 1)):
        with pytest.raises(ValueError, match="GCS.*(differs|exceeds)"):
            op["verify_gcs_blob"]({**blob, key: value})
    assert len(calls) == len(closed) == 5


@pytest.mark.parametrize("reference", ["fd", "cwd"])
def test_fast_v2_scratch_staged_reader_refuses_a_real_live_process(tmp_path, monkeypatch, reference):
    import runpy
    import select
    import subprocess
    import sys

    op = runpy.run_path(str(Path(__file__).parents[1] /
                           "scripts/deploy/retire-finished-fast-v2-hz-scratch.py"))
    job = "00000000-0000-4000-8000-000000000001"
    stage = tmp_path / "submissions" / job / (".retiring-fast-v2-" + op["PROOF_HASH"])
    data = _write(stage / "native", b"live reader owns these bytes")
    command = [sys.executable, "-B", "-c",
               "import sys; handle=open(sys.argv[1],'rb'); print('ready',flush=True); sys.stdin.buffer.read(1)",
               str(data)]
    with subprocess.Popen(command, cwd=stage if reference == "cwd" else tmp_path,
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as child:
        try:
            assert select.select([child.stdout], [], [], 5)[0]
            assert child.stdout.readline() == "ready\n"
            original_glob = Path.glob
            def only_owned_process(path, pattern):
                if path == Path("/proc") and pattern == "[0-9]*":
                    return iter([path / str(child.pid)])
                return original_glob(path, pattern)
            monkeypatch.setattr(Path, "glob", only_owned_process)
            with pytest.raises(ValueError, match="live reader"):
                op["_stage_in_use"](stage, job)
            assert data.read_bytes() == b"live reader owns these bytes"
            child.communicate("x", timeout=5)
            op["_stage_in_use"](stage, job)
        finally:
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=5)


# Appended after the existing cancelled-v1 contract so the terminal failed
# point proof can evolve independently of the parallel diagnostic branch.
def _terminal_failed_point_fixture(module, completed, total):
    import copy

    job = "e07a1045-dfa6-4b93-b06a-67498a801328"
    points = []
    attempts = []
    for index in range(completed + 1):
        case, alpha = f"condition{index}", index - 1
        points.append({"case": case, "alpha": alpha, "method": "openfoam.rans",
                       "point": f"{index + 1:064x}", "remote": f"{index + 11:064x}",
                       "id": f"{index + 21:064x}", "upload": f"{index + 31:064x}"})
        attempts.append({"case_slug": case, "aoa_deg": alpha, "method_key": "openfoam.rans",
                         "converged": False, "error": "terminal point interrupted after failure",
                         "images": {}, "mean_images": {}, "video": {}, "cl": None, "cd": None,
                         "cm": None, "cl_cd": None, "cl_std": None, "cd_std": None,
                         "cm_std": None, "strouhal": None, "force_history": None,
                         "steady_history": None, "frame_track": None,
                         "evidence_artifacts": []})
    report = {"executionId": job, "status": {"job_id": job, "state": "cancelled",
              "total_cases": total, "completed_cases": completed},
              "result": {"job_id": job, "state": "cancelled",
                         "polars": [{"points": [], "attempts": attempts}]}}
    archive = {"bucket": "terminal-fixture", "objectKey": "reports/terminal.jsonl.gz",
               "generation": "1797638400000001", "storedSha256": "a" * 64,
               "storedByteSize": 4096, "crc32c": "AAAA", "memberCount": 1,
               "firstSequence": 9, "lastSequence": 9, "sourceKind": "remote",
               "memberKind": "report", "executionId": job, "sequence": 9,
               "signature": "b" * 64, "reportSha256": "c" * 64, "reportByteSize": 700}
    proof = {"sequence": 9, "contentSignature": "b" * 64, "member": "c" * 64,
             "memberSize": 700, "acknowledged": True, "sourceKind": "remote",
             "solverId": "00000000-0000-0000-0000-000000000001",
             "promiseId": "00000000-0000-0000-0000-000000000002",
             "assignmentSignature": "d" * 64,
             "envelope": {"scope": {"executionId": job}}, "jobTotalCases": total,
             "archiveIdentity": archive,
             "report": report}
    return job, points, proof


def _terminal_failed_compact_fixture(module, completed=0, total=8):
    import copy

    job, points, proof = _terminal_failed_point_fixture(module, completed, total)
    stop = {"version": 1, "job_id": job, "execution_stopped": True,
            "producer_stopped": True, "namespace_verified": True, "remaining": [],
            "observed_at": "2026-12-19T00:00:00Z", "error": None, "fence": "terminal_result"}
    full = copy.deepcopy(proof["report"])
    full.update({"version": 1, "solverId": proof["solverId"], "promiseId": proof["promiseId"],
                 "sequence": proof["sequence"], "assignmentSignature": proof["assignmentSignature"],
                 "stopProof": stop})
    compact = copy.deepcopy(proof)
    compact["report"] = {
        "archivedReport": True, "assignmentSignature": proof["assignmentSignature"],
        "executionId": job, "promiseId": proof["promiseId"], "result": {"state": "cancelled"},
        "sequence": proof["sequence"], "solverId": proof["solverId"],
        "status": {"job_id": job, "state": "cancelled", "total_cases": total,
                   "completed_cases": completed}, "stopProof": stop, "version": 1,
    }
    compact["dbStatus"] = {"jobId": job, "status": "cancelled", "engineState": "cancelled",
                            "completedCases": completed, "totalCases": total}
    return job, points, compact, full


@pytest.mark.parametrize("completed,total", [(0, 8), (1, 2)])
def test_cancelled_v1_terminal_failed_point_proof_accepts_only_the_exact_off_by_one_report(
    completed, total,
):
    import copy
    import runpy

    module = runpy.run_path(str(Path(__file__).parents[1] /
                                "scripts/deploy/retire-cancelled-delivered-hz.py"))
    job, points, proof = _terminal_failed_point_fixture(module, completed, total)
    summary = module["validate_terminal_failed_report"](job, points, proof, completed, total)
    assert summary["sequence"] == 9 and summary["reportSha256"] == "c" * 64

    for change, reason in (
        ({"status": {"job_id": job, "state": "failed", "total_cases": total,
                     "completed_cases": completed}}, "terminal report counters"),
        ({"status": {"job_id": job, "state": "cancelled", "total_cases": total + 1,
                     "completed_cases": completed}}, "terminal report counters"),
    ):
        candidate = copy.deepcopy(proof)
        candidate["report"]["status"] = change["status"]
        with pytest.raises(ValueError, match=reason):
            module["validate_terminal_failed_report"](job, points, candidate, completed, total)

    candidate = copy.deepcopy(proof)
    candidate["report"]["result"]["polars"][0]["attempts"].append(
        copy.deepcopy(candidate["report"]["result"]["polars"][0]["attempts"][0]))
    with pytest.raises(ValueError, match="terminal report point count"):
        module["validate_terminal_failed_report"](job, points, candidate, completed, total)

    candidate = copy.deepcopy(proof)
    candidate["report"]["result"]["polars"][0]["attempts"][0]["images"] = {"bad": "media.png"}
    with pytest.raises(ValueError, match="terminal point has output or media"):
        module["validate_terminal_failed_report"](job, points, candidate, completed, total)

    worker = copy.deepcopy(proof)
    worker["sourceKind"] = "worker"
    worker["archiveIdentity"]["sourceKind"] = "worker"
    hub_row = ["cancelled", completed, "promise", points, {}, proof]
    worker_row = ["cancelled", completed, "promise", points, {}, worker]
    assert module["compare_terminal_failed"](job, hub_row, worker_row)["sequence"] == 9
    changed = copy.deepcopy(worker_row)
    changed[5]["report"]["result"]["polars"][0]["attempts"][0]["error"] = "different"
    with pytest.raises(ValueError, match="terminal report differs"):
        module["compare_terminal_failed"](job, hub_row, changed)


def test_cancelled_v1_terminal_failed_point_compact_header_requires_exact_full_archive_report():
    import copy
    import runpy

    module = runpy.run_path(str(Path(__file__).parents[1] /
                                "scripts/deploy/retire-cancelled-delivered-hz.py"))
    job, points, compact, full = _terminal_failed_compact_fixture(module)
    assert module["validate_terminal_failed_header"](job, compact, 0, 8)["sequence"] == 9
    assert module["validate_terminal_failed_report"](
        job, points, compact, 0, 8, full_report=full)["sequence"] == 9
    with pytest.raises(ValueError, match="terminal full report missing"):
        module["validate_terminal_failed_report"](job, points, compact, 0, 8)

    for mutate in (
        lambda value: value["report"].update(extra=True),
        lambda value: value["report"].pop("stopProof"),
        lambda value: value["report"].update(result={"state": "cancelled", "job_id": job}),
        lambda value: value["dbStatus"].update(completedCases=1),
    ):
        candidate = copy.deepcopy(compact)
        mutate(candidate)
        with pytest.raises(ValueError, match="terminal (compact header|DB status)"):
            module["validate_terminal_failed_header"](job, candidate, 0, 8)


def test_cancelled_v1_terminal_failed_point_is_opt_in_and_keeps_scoped_checkpoint_locks():
    import runpy

    module = runpy.run_path(str(Path(__file__).parents[1] /
                                "scripts/deploy/retire-cancelled-delivered-hz.py"))
    pair = [["e07a1045-dfa6-4b93-b06a-67498a801328", "a" * 64]]
    ordinary = module["locked_sql"](pair, True)
    hub_terminal = module["locked_sql"](pair, True, terminal_failed=True)
    hz_terminal = module["locked_sql"](pair, False, terminal_failed=True)
    assert "j.completed_cases>0" in ordinary
    assert "j.total_cases>j.completed_cases" in hub_terminal
    assert "=j.completed_cases+1" in hub_terminal
    assert "j.strip_report#>>'{closedProgressiveFiles,complete}'='true'" not in hub_terminal
    assert "NOT COALESCE(j.strip_report ?| ARRAY[" in hub_terminal
    for key in ("closedProgressiveFiles", "closedProgressiveSiblingFiles", "closedWorkingFileRead",
                "historicalRawFiles", "terminalRanks", "postCloseRanks", "closedProcessorFileRead",
                "closedProgressiveScan", "workerRetirement"):
        assert f"'{key}'" in hub_terminal
    assert "d.content_signature=c.signature" in hub_terminal
    assert "j.status='cancelled' AND j.engine_state='cancelled'" in hub_terminal
    assert "j.strip_report#>>'{closedProgressiveFiles,complete}'='true'" in hz_terminal
    assert "j.strip_report#>>'{closedProgressiveFiles,mediaSha256}' IS NULL" in hz_terminal
    assert "i.assignment_signature=c.signature" in hz_terminal
    assert "j.request_payload#>>'{remoteProgressiveExecution,contentSignature}'=c.signature" in hz_terminal
    assert "NOT EXISTS (SELECT FROM progressive_remote_diagnostic_receipts d WHERE d.sim_job_id=j.id)" in hz_terminal
    assert "progressive_cfd_budget_extensions" in hz_terminal
    assert "FOR UPDATE OF j SKIP LOCKED" in hz_terminal
    assert "LOCK TABLE" not in hub_terminal.upper() and "LOCK TABLE" not in hz_terminal.upper()
    assert "j.completed_cases=(SELECT count(*) FROM result_attempts" in ordinary
    assert "j.total_cases>j.completed_cases" not in ordinary
    assert "j.completed_cases+1" not in ordinary
    assert "j.strip_report#>>'{closedProgressiveFiles,complete}'='true'" not in ordinary
    for hub in (True, False):
        assert "'attempt'," in module["points_sql"](pair, hub, terminal_failed=True)
        assert "'attempt'," not in module["points_sql"](pair, hub)
    assert "resolve_progressive_report" in module["terminal_report_sql"](pair, True)
    assert "FOR SHARE OF j,latest,b,m NOWAIT" in module["terminal_report_sql"](pair, True)
    assert "'dbStatus',jsonb_build_object" in module["terminal_report_sql"](pair, True)
    assert "'dbStatus',jsonb_build_object" in module["terminal_report_sql"](pair, False)
    assert module["complete_inventory"](
        [{"point": "a", "remote": "r", "id": "i", "upload": "u"}], 1, False,
        terminal_failed=True,
    )
    assert not module["complete_inventory"](
        [{"point": "a", "remote": "r", "id": "i", "upload": "u", "diagnostic": {}}],
        1, False, terminal_failed=True,
    )


def _terminal_failed_workspace(tmp_path, module, point, job):
    p = tmp_path / "jobs" / job
    sub = tmp_path / "submissions" / job
    _write_json(sub / ".submission-accepted.json", {"state": "accepted", "execution_id": job})
    _write_json(sub / ".submission-cancelled.json", {"state": "cancelled", "execution_id": job})
    _write(sub / ".submission.lock", b"")
    _write(p / ".execute.lock", b"")
    _write_json(p / "request.json", {"execution_id": job})
    _write_json(p / "status.json", {"job_id": job, "state": "cancelled", "active_pids": [],
                                     "completed_cases": 0, "total_cases": 8})
    evidence = p / "cases" / point["case"] / "a0" / "evidence"
    manifest = _write_json(evidence / "evidence_manifest.json", {
        "casePath": f"/data/airfoilfoam/jobs/{job}/cases/{point['case']}",
        "postPath": f"/data/airfoilfoam/jobs/{job}/cases/{point['case']}",
        "aoaDeg": point["alpha"], "methodKey": point["method"], "files": [],
        "media": {"instantaneous": {}, "mean": {}, "video": {}},
    })
    size, sha = 475, "e" * 64
    receipt = {"kind": "hub-progressive-evidence-custody", "version": 1}
    auth = {"caseSlug": point["case"], "jobId": job, "evidenceBase": "a0/evidence",
            "receiptHmac": "f" * 64, "receipt": receipt}
    _write_json(evidence / "brokered_hub_binding.database.json", {
        "authorization": auth, "state": "hub_progressive_custody"})
    intent = {"kind": "brokered-local-evidence-reclaim-intent", "authorization": auth,
              "plannedBytes": size, "paths": [{"name": "engine_evidence.tar.zst", "byteSize": size}]}
    _write_json(evidence / "brokered_local_reclaim.intent.json", intent)
    _write_json(evidence / "brokered_local_reclaim.json", {
        "authorization": auth, "intentSha256": module["digest"](intent), "state": "complete",
        "deletedPaths": ["engine_evidence.tar.zst"], "bytesDeleted": size})
    attempt = {"case_slug": point["case"], "aoa_deg": point["alpha"], "method_key": point["method"],
               "converged": False, "images": {}, "mean_images": {}, "video": {},
               "evidence_artifacts": [
                   {"path": "a0/evidence/evidence_manifest.json", "sha256": hashlib.sha256(manifest.read_bytes()).hexdigest(),
                    "byte_size": manifest.stat().st_size, "kind": "manifest"},
                   {"path": "a0/evidence/engine_evidence.tar.zst", "sha256": sha,
                    "byte_size": size, "kind": "engine_bundle"}]}
    _write_json(p / "result.json", {"job_id": job, "state": "cancelled",
        "polars": [{"points": [], "attempts": [attempt]}]})
    return p, sub


def test_cancelled_v1_terminal_failed_point_retirement_never_changes_completed_cases(tmp_path):
    import copy
    import runpy

    module = runpy.run_path(str(Path(__file__).parents[1] /
                                "scripts/deploy/retire-cancelled-delivered-hz.py"))
    job, points, compact, full = _terminal_failed_compact_fixture(module)
    root, sub = _terminal_failed_workspace(tmp_path, module, points[0], job)
    native = json.loads((root / "result.json").read_text())
    original = full["result"]["polars"][0]["attempts"][0]
    original.update(native["polars"][0]["attempts"][0])
    native["polars"][0]["attempts"][0] = copy.deepcopy(original)
    full["result"] = copy.deepcopy(native)
    _write_json(root / "result.json", native)
    args = (tmp_path, job, "cancelled", {
        (points[0]["case"], points[0]["alpha"]): {
            **points[0], "history": None, "bucket": "terminal-fixture", "key": "evidence/0",
            "generation": "1797638400000001", "crc": "AAAA", "size": 475, "sha": "e" * 64,
            "tarSize": 1, "tarSha": "1" * 64, "manifest": hashlib.sha256(
                (root / "cases" / points[0]["case"] / "a0/evidence/evidence_manifest.json").read_bytes()).hexdigest(),
            "manifestSize": (root / "cases" / points[0]["case"] / "a0/evidence/evidence_manifest.json").stat().st_size,
                "members": 1, "hmac": "f" * 64,
                "receipt": {"kind": "hub-progressive-evidence-custody", "version": 1},
        },
    }, "a" * 64, set(), lambda: True)
    with pytest.raises(ValueError, match="unsettled engine"):
        module["retire"](*args, False, None)
    with pytest.raises(ValueError, match="terminal full report missing"):
        module["retire"](*args, False, None, terminal_failed_proof=compact)
    before = json.loads((root / "status.json").read_text())
    preview = module["retire"](*args, False, None, terminal_failed_proof=compact,
                                 terminal_failed_full_report=full)
    assert preview["terminalFailedPoint"]["sequence"] == 9
    assert json.loads((root / "status.json").read_text()) == before
    assert preview["terminalFailedPoint"]["archiveByteSize"] == 4096
    assert module["retire"](*args, True, preview["plan"], terminal_failed_proof=compact,
                             terminal_failed_full_report=full) == preview
    assert not root.exists()
    module["confirm_retirement"](tmp_path, job, preview)
    assert not (sub / module["JOURNAL"]).exists()


def test_cancelled_v1_terminal_failed_point_cli_cannot_mix_existing_modes():
    import subprocess
    import sys

    script = Path(__file__).parents[1] / "scripts/deploy/retire-cancelled-delivered-hz.py"
    for flags in (("--include-terminal-failed-point", "--include-aborted"),
                  ("--include-terminal-failed-point", "--historical-working-files"),
                  ("--confirm-removed", "--include-terminal-failed-point")):
        argv = [sys.executable, "-B", str(script)]
        for flag in flags:
            argv.append(flag)
            if flag == "--confirm-removed":
                argv.append("a" * 64)
        result = subprocess.run(argv, input="not JSON", capture_output=True, text=True, timeout=10)
        assert result.returncode == 2
        assert "cannot be combined" in result.stderr or "not allowed with argument" in result.stderr
        assert result.stdout == ""


def _terminal_failed_history_projection(module):
    import copy

    job, points, proof = _terminal_failed_point_fixture(module, 0, 8)
    point = points[0]
    history = {"t": [0.0, 0.1], "cl": [0.1, 0.11], "cd": [0.02, 0.021],
               "cm": [-0.01, -0.011], "samples": 2, "period_s": 0.1,
               "window_start": 0.0, "window_end": 0.1, "retained_cycles": 1,
               "shedding_freq_hz": 10.0, "source_start_time": 0.0}
    frame = copy.deepcopy(module["MISSING_FRAME_TRACK"])
    payload = {"failure_disposition": "hard_solver", "error": "terminal point interrupted after failure",
               "force_history": history, "frame_track": frame}
    attempt = proof["report"]["result"]["polars"][0]["attempts"][0]
    attempt.update(cl=0.1, cd=0.02, cm=-0.01, failure_disposition="hard_solver",
                   force_history=history, frame_track=frame)
    point["attempt"] = {"projection": {
        "aoaDeg": point["alpha"], "status": "failed", "source": "queued", "regime": "rans",
        "cl": 0.1, "cd": 0.02, "cm": -0.01, "converged": False,
        "methodKey": point["method"], "engineCaseSlug": point["case"],
        "engineJobId": job,
        "evidencePayload": payload,
    }}
    return job, points, proof, history, frame


def test_cancelled_v1_terminal_failed_point_accepts_bounded_history_and_exact_missing_frame_marker():
    import copy
    import runpy

    module = runpy.run_path(str(Path(__file__).parents[1] /
                                "scripts/deploy/retire-cancelled-delivered-hz.py"))
    job, points, proof, history, frame = _terminal_failed_history_projection(module)
    assert module["validate_terminal_failed_report"](job, points, proof, 0, 8)
    assert "force_history" not in module["terminal_failed_attempt_guard"]() or "force_history' IS NOT NULL" not in module["terminal_failed_attempt_guard"]()
    with pytest.raises(ValueError, match="terminal frame marker"):
        changed = copy.deepcopy(proof)
        changed["report"]["result"]["polars"][0]["attempts"][0]["frame_track"] = {**frame, "frames": []}
        module["validate_terminal_failed_report"](job, points, changed, 0, 8)
    with pytest.raises(ValueError, match="terminal force history samples"):
        changed = copy.deepcopy(proof)
        changed["report"]["result"]["polars"][0]["attempts"][0]["force_history"]["cl"][0] = float("nan")
        module["validate_terminal_failed_report"](job, points, changed, 0, 8)


def test_cancelled_v1_terminal_failed_point_compares_both_normalized_host_projections():
    import copy
    import runpy

    module = runpy.run_path(str(Path(__file__).parents[1] /
                                "scripts/deploy/retire-cancelled-delivered-hz.py"))
    job, points, proof, _history, _frame = _terminal_failed_history_projection(module)
    worker = copy.deepcopy(proof)
    worker["sourceKind"] = "worker"
    worker["archiveIdentity"]["sourceKind"] = "worker"
    hub = ["cancelled", 0, "promise", points, {}, proof]
    worker_row = ["cancelled", 0, "promise", copy.deepcopy(points), {}, worker]
    normalized = points[0]["attempt"]["projection"]
    cloud = {"projections": [
        {"sourceKind": "remote", "points": [{"case": points[0]["case"], "alpha": points[0]["alpha"],
                                               "point": {"case_slug": points[0]["case"], "aoa_deg": points[0]["alpha"]},
                                               "projection": normalized}]},
        {"sourceKind": "worker", "points": [{"case": points[0]["case"], "alpha": points[0]["alpha"],
                                               "point": {"case_slug": points[0]["case"], "aoa_deg": points[0]["alpha"]},
                                               "projection": normalized}]},
    ], "reports": [proof["report"], proof["report"]]}
    module["compare_terminal_failed"](job, hub, worker_row, cloud)
    changed = copy.deepcopy(cloud)
    changed["projections"][1]["points"][0]["projection"]["evidencePayload"]["error"] = "changed"
    with pytest.raises(ValueError, match="terminal normalized projection differs"):
        module["compare_terminal_failed"](job, hub, worker_row, changed)


def test_cancelled_v1_terminal_failed_point_reports_preview_and_apply_as_distinct_operations():
    import runpy

    module = runpy.run_path(str(Path(__file__).parents[1] /
                                "scripts/deploy/retire-cancelled-delivered-hz.py"))
    source = Path(__file__).parents[1].joinpath("scripts/deploy/retire-cancelled-delivered-hz.py").read_text()
    assert "terminal-failed-point-" in source
    assert '"operation": "apply" if apply else "preview"' in source
    assert "FOR UPDATE OF j SKIP LOCKED" in module["locked_sql"](
        [["e07a1045-dfa6-4b93-b06a-67498a801328", "a" * 64]], False, terminal_failed=True)


def test_cancelled_v1_terminal_failed_point_json_null_uses_real_postgres_guard(obsolete_attempt_database):
    import copy
    import runpy
    import uuid

    module = runpy.run_path(str(Path(__file__).parents[1] /
                                "scripts/deploy/retire-cancelled-delivered-hz.py"))
    marker = module["MISSING_FRAME_TRACK"]
    cases = [
        ("absent", {}, True),
        ("json-null", {"frame_track": None}, True),
        ("missing-marker", {"frame_track": marker}, True),
        ("string-null", {"frame_track": "null"}, False),
        ("boolean", {"frame_track": False}, False),
        ("empty-object", {"frame_track": {}}, False),
        ("empty-array", {"frame_track": []}, False),
        ("frames", {"frame_track": {"frames": [{"time": 1}]}}, False),
        ("marker-with-frames", {"frame_track": {**marker, "frames": []}}, False),
        ("altered-marker", {"frame_track": {**marker, "reason": "other"}}, False),
        ("steady-history", {"frame_track": None, "steady_history": {}}, False),
        ("null-error", {"frame_track": None, "error": None}, False),
    ]
    fixtures, expected = [], {}
    for index, (name, payload, allowed) in enumerate(cases, 1):
        fixtures.append({"id": str(uuid.UUID(int=index)), "name": name,
                         "evidence_payload": {"error": "failed", "steady_history": None, **payload},
                         "status": "failed", "valid_for_polar": False, "converged": False,
                         "media": False, "repairs": False})
        expected[name] = allowed
    for field, value in (("status", "done"), ("valid_for_polar", True), ("converged", True),
                         ("media", True), ("repairs", True)):
        fixture = copy.deepcopy(fixtures[1])
        fixture.update(id=str(uuid.UUID(int=len(fixtures) + 1)), name=field, **{field: value})
        fixtures.append(fixture)
        expected[field] = False
    # Execute the entire production guard against PostgreSQL JSONB values.
    # CTE fixture rows shadow the real relations without mutating any data.
    result = json.loads(obsolete_attempt_database(f"""WITH fixture AS (
        SELECT * FROM jsonb_to_recordset({module['diagnostic_json_literal'](fixtures)}) AS input(
          id uuid,name text,evidence_payload jsonb,status text,valid_for_polar boolean,
          converged boolean,media boolean,repairs boolean)
      ), sim_jobs AS (SELECT id,0 completed_cases,8 total_cases FROM fixture),
      result_attempts AS (SELECT id,id sim_job_id,id::text engine_job_id,status,valid_for_polar,
        converged,evidence_payload FROM fixture),
      progressive_remote_diagnostic_receipts AS (SELECT id sim_job_id FROM fixture WHERE false),
      result_media AS (SELECT id result_attempt_id FROM fixture WHERE media),
      result_media_repairs AS (SELECT id result_attempt_id FROM fixture WHERE repairs)
      SELECT jsonb_object_agg(input.name,jsonb_build_object('allowed',
        ({module['terminal_failed_attempt_guard']()}) IS TRUE,'payload',input.evidence_payload))
      FROM sim_jobs j JOIN fixture input USING(id);"""))
    assert {name: row["allowed"] for name, row in result.items()} == expected
    assert {name: row["payload"] for name, row in result.items()} == {
        item["name"]: item["evidence_payload"] for item in fixtures}
    pairs = [[fixtures[0]["id"], "a" * 64]]
    for hub in (True, False):
        assert module["terminal_failed_attempt_guard"]() in module["locked_sql"](
            pairs, hub, terminal_failed=True)
        assert "NULLIF(a.evidence_payload->'frame_track','null'::jsonb)" not in module["locked_sql"](pairs, hub)


@pytest.mark.parametrize("frame_kind", ["absent", "json-null", "missing-marker"])
@pytest.mark.parametrize("unsteady", [False, True], ids=["steady", "shedding"])
def test_cancelled_v1_terminal_failed_point_null_conversion_preserves_signed_projections(frame_kind, unsteady):
    import copy
    import runpy
    import subprocess

    module = runpy.run_path(str(Path(__file__).parents[1] /
                                "scripts/deploy/retire-cancelled-delivered-hz.py"))
    job, points, compact, full = _terminal_failed_compact_fixture(module)
    attempt = full["result"]["polars"][0]["attempts"][0]
    attempt.update(unsteady=unsteady, first_order_fallback=False,
                   fidelity="urans_full" if unsteady else "rans")
    if unsteady:
        attempt["method_key"] = points[0]["method"] = "openfoam.urans"
    if frame_kind == "absent":
        attempt.pop("frame_track")
    elif frame_kind == "missing-marker":
        attempt["frame_track"] = copy.deepcopy(module["MISSING_FRAME_TRACK"])
    before = copy.deepcopy(full)
    source = """
import {readFileSync} from 'node:fs';
import {projectSignedProgressivePoint} from '@aerodb/db/progressive-remote-point-projection';
const input=JSON.parse(readFileSync(0,'utf8'));
console.log(JSON.stringify(projectSignedProgressivePoint(input.point,
  {chord:1,speed:30,reynolds:2000000,mach:null},
  {scope:{executionId:input.job},request:{solver:{force_transient:false}}},null,null)));
"""
    run = subprocess.run(["node", "--import", "tsx", "--input-type=module", "-e", source],
                         cwd=Path(__file__).parents[1] / "apps/api", text=True, capture_output=True,
                         input=json.dumps({"job": job, "point": attempt}), timeout=30)
    assert run.returncode == 0, run.stderr[-1200:]
    projection = json.loads(run.stdout)
    assert projection["status"] == "failed" and projection["converged"] is False
    expected_frame = module["MISSING_FRAME_TRACK"] if unsteady else attempt.get("frame_track")
    assert projection["frameTrack"] == projection["evidencePayload"]["frame_track"] == expected_frame
    assert projection["evidencePayload"]["steady_history"] is None
    assert "forceHistory" not in projection and projection["evidencePayload"]["force_history"] is None
    points[0]["attempt"] = {"projection": projection}
    module["validate_terminal_failed_report"](job, points, compact, 0, 8, full_report=full)
    worker = copy.deepcopy(compact)
    worker["sourceKind"] = worker["archiveIdentity"]["sourceKind"] = "worker"
    rows = [["cancelled", 0, "promise", points, {}, proof] for proof in (compact, worker)]
    cloud = {"reports": [full, copy.deepcopy(full)], "projections": [
        {"sourceKind": kind, "points": [{"case": points[0]["case"], "alpha": points[0]["alpha"],
           "point": copy.deepcopy(attempt), "projection": copy.deepcopy(projection)}]}
        for kind in ("remote", "worker")]}
    module["compare_terminal_failed"](job, *rows, cloud)
    assert full == before
    changed = copy.deepcopy(cloud)
    changed["projections"][1]["points"][0]["projection"]["evidencePayload"]["frame_track"] = "null"
    with pytest.raises(ValueError, match="terminal normalized projection differs"):
        module["compare_terminal_failed"](job, *rows, changed)
    with pytest.raises(ValueError, match="terminal full report missing"):
        module["validate_terminal_failed_report"](job, points, compact, 0, 8)


def _terminal_failed_deployed_status(job, cpu_held=4, active_solver=None):
    requested = {"family": "openfoam", "version": "2606", "distribution": "opencfd",
                 "numerics_revision": "2", "adapter_contract_version": 1}
    return {"phase": "cancelled", "state": "cancelled", "engine": {**requested,
        "build_id": "hz-march-checkpoint-05399527-20261112T214508Z", "architecture": "x86_64",
        "image_digest": None, "binary_sha256": "36b5e8b213ab5b968cd94bbbf464ea9681619192fe71550cfbd4bdb678108f6e",
        "package_sha256": "aa20712a33e41ad7cbe5ee895355aedd7fcbdaf456ae1d4f33db3135827bc07d",
        "source_revision": "0539952782d6f631a5e19961ae31bac03ca5d017",
        "application_source_sha256": "a4daec8cef8624e02de349b1c9948ce7d65a49b1348f1a95d11d38e08b62d895"},
        "job_id": job, "task_id": "isolated-cancelled-task", "queued_at": "2026-11-12T21:40:00Z",
        "started_at": "2026-11-12T21:41:00Z", "updated_at": "2026-11-12T21:45:00Z",
        "active_pids": [], "total_cases": 8, "active_solver": active_solver, "active_aoa_deg": -5,
        "execution_pool": "openfoam-opencfd-2606-numerics-2", "completed_cases": 0,
        "cpu_tokens_held": cpu_held, "active_case_slug": "c1_u90/a0",
        "last_progress_at": "2026-11-12T21:44:00Z", "phase_started_at": "2026-11-12T21:45:00Z",
        "requested_engine": requested, "cpu_tokens_waiting": 0, "failure_disposition": None,
        "solver_budget_error": None, "mesh_recovery_version": 3,
        "requested_execution_pool": "openfoam-opencfd-2606-numerics-2", "continuation_failure_kind": None,
        "message": "isolated cancellation after interrupted failed attempt"}


@contextlib.contextmanager
def _terminal_failed_zero_count_peer(sql, tmp_path, status_shape=None, *, authenticated=False,
                                    completed=0, total=8, history=None, redundant=False):
    import copy
    import re
    import runpy
    import subprocess
    import uuid

    m = runpy.run_path(str(Path(__file__).parents[1] / "scripts/deploy/retire-cancelled-delivered-hz.py"))
    job, points, proof, full = _terminal_failed_compact_fixture(m, completed, total)
    if status_shape is not None:
        full["status"] = {**_terminal_failed_deployed_status(job, *status_shape),
                          "solver_budget_progress": None, "scheduling": None,
                          "completed_cases": completed, "total_cases": total}
    for index, p in enumerate(points):
        root, sub = _terminal_failed_workspace(tmp_path, m, p, job)
        local = json.loads((root / "result.json").read_text())
        attempt = full["result"]["polars"][0]["attempts"][index]
        attempt.update(local["polars"][0]["attempts"][0])
        attempt.update(unsteady=False, first_order_fallback=False, fidelity="rans")
        if index == 0 and history is not None:
            attempt.update(force_history=copy.deepcopy(history), cl=0.1, cd=0.02, cm=-0.01)
    native_status = json.loads((root / "status.json").read_text())
    native_status.update(full["status"])
    _write_json(root / "status.json", native_status)
    p = points[0]
    attempt = full["result"]["polars"][0]["attempts"][0]
    full["result"]["polars"][0].update(chord=1, speed=30, reynolds=2000000, mach=None)
    full["solverId"] = proof["solverId"] = m["N"]["SOLVER"]
    _write_json(root / "result.json", full["result"])
    envelope = {"contentSignature": proof["assignmentSignature"], "solverId": proof["solverId"],
                "promiseId": proof["promiseId"], "request": {"solver": {"force_transient": False}},
                "scope": {"executionId": job, "generationId": m["GENERATION"], "epochId": m["N"]["CURRENT"]}}
    source = """
import {readFileSync} from 'node:fs';
import {analysisContentHash} from '@aerodb/db/analysis-target';
import {progressiveRemotePointProjection} from '@aerodb/db/progressive-remote-point-projection';
import {progressiveReportedPointSources} from '@aerodb/db/progressive-remote-report';
import {sealProgressiveRemoteExecution} from '@aerodb/db/progressive-remote-execution';
import {randomUUID} from 'node:crypto';
let {report,envelope,authenticated,redundant}=JSON.parse(readFileSync(0,'utf8'));
const polar=report.result.polars[0],point=polar.attempts[0];
if(authenticated) {
  const units=Array.from({length:report.status.total_cases},(_,i)=>({
    unitId:randomUUID(),token:randomUUID(),alpha:point.aoa_deg+i,activeBudgetSeconds:900}));
  envelope=sealProgressiveRemoteExecution({solverId:envelope.solverId,promiseId:envelope.promiseId,
    scope:{...envelope.scope,executionContract:'progressive-cfd-v1',targetId:'a'.repeat(64),
      recipeId:'b'.repeat(64),stage:2,tokens:units.map(u=>u.token),units},
    request:{execution_id:report.executionId,expected_engine:report.status.requested_engine,
      expected_execution_pool:report.status.execution_pool,expected_solver_budget_version:2,
      expected_mesh_recovery_version:3,airfoil:{name:'isolated-terminal-fixture'},chord_lengths:[1],speeds:[30],
      aoa:{angles:units.map(u=>u.alpha)},solver:{flow_solver_family:'simpleFoam',force_transient:false,warm_start:true},
      resources:{case_concurrency:1,case_solver_budget_seconds:900}}});
  report.assignmentSignature=envelope.contentSignature;
  Object.assign(report.result,{engine:report.status.engine,execution_pool:report.status.execution_pool,
    requested_engine:report.status.requested_engine,requested_execution_pool:report.status.execution_pool,
    mesh_recovery_version:3});
  for(const a of polar.attempts) Object.assign(a,{engine:report.status.engine,solver_active_seconds:0.1});
  report.stopProof.ownership_basis='recorded_execution_namespace';
}
if(redundant) polar.points=[structuredClone(point)];
console.log(JSON.stringify({signature:analysisContentHash(report),text:JSON.stringify(report),
  report,envelope, pointProjections:polar.attempts.map(point=>({
    signature:progressiveReportedPointSources(report.result).find(s=>s.point.case_slug===point.case_slug &&
      s.point.aoa_deg===point.aoa_deg).contentSignature,
    projection:progressiveRemotePointProjection({report,envelope,polar,point})})),
  pointSignature:progressiveReportedPointSources(report.result)[0].contentSignature,
  projection:progressiveRemotePointProjection({report,envelope,polar,point})}));
"""
    node = subprocess.run(["node", "--import", "tsx", "--input-type=module", "-e", source],
                          cwd=Path(__file__).parents[1] / "apps/api", capture_output=True, text=True,
                          input=json.dumps({"report": full, "envelope": envelope, "authenticated": authenticated,
                                            "redundant": redundant}), timeout=30)
    assert node.returncode == 0, node.stderr[-1200:]
    generated = json.loads(node.stdout)
    full, envelope = generated["report"], generated["envelope"]
    _write_json(root / "result.json", full["result"])
    proof["assignmentSignature"] = envelope["contentSignature"]
    raw = generated["text"].encode()
    proof.update(envelope=envelope, contentSignature=generated["signature"],
                 member=hashlib.sha256(raw).hexdigest(), memberSize=len(raw))
    proof["archiveIdentity"].update(signature=proof["contentSignature"], reportSha256=proof["member"],
                                     reportByteSize=len(raw), compression="gzip", archiveFormat="jsonl",
                                     mimeType="application/gzip")
    objects = {}
    if authenticated:
        import gzip
        import google_crc32c
        for kind in ("remote", "worker"):
            line = json.dumps({"sourceKind": kind, "kind": "report", "executionId": job,
                "sequence": proof["sequence"], "contentSignature": proof["contentSignature"],
                "reportSha256": proof["member"], "reportByteSize": len(raw)}, separators=(",", ":"))
            bundle = gzip.compress((line[:-1] + ',"report":' + generated["text"] + '}\n').encode(), mtime=0)
            objects[kind] = {"bytes": base64.b64encode(bundle).decode(), "identity": {
                **proof["archiveIdentity"], "sourceKind": kind, "objectKey": f"reports/{kind}.jsonl.gz",
                "storedByteSize": len(bundle), "storedSha256": hashlib.sha256(bundle).hexdigest(),
                "crc32c": base64.b64encode(google_crc32c.value(bundle).to_bytes(4, "big")).decode()}}
    for index, p in enumerate(points):
        folder = root / "cases" / p["case"] / "a0/evidence"
        manifest = (folder / "evidence_manifest.json").read_bytes()
        p.update(id=str(uuid.uuid4()), remote=str(uuid.uuid4()), rid=str(uuid.uuid4()),
                 result=str(uuid.uuid4()), archive=str(uuid.uuid4()), artifact=str(uuid.uuid4()),
                 upload=str(uuid.uuid4()), point=generated["pointProjections"][index]["signature"], seq=proof["sequence"], history=None,
                 bucket="terminal-fixture", key="evidence/zero" if index == 0 else f"evidence/{index}", generation="1797638400000001",
                 crc="AAAAAA==", size=475, sha="e" * 64, tarSize=512, tarSha="1" * 64,
                 manifest=hashlib.sha256(manifest).hexdigest(), manifestSize=len(manifest), members=1)
        receipt = {"kind": "hub-progressive-evidence-custody", "brokeredUploadId": p["upload"],
            "canonical": {"resultId": p["result"], "resultAttemptId": p["id"],
                          "archiveId": p["archive"], "artifactId": p["artifact"]},
            "remote": {original: p[field] for original, field in (
                ("generation", "generation"), ("objectKey", "key"), ("bucket", "bucket"), ("crc32c", "crc"),
                ("storedSha256", "sha"), ("storedByteSize", "size"), ("manifestSha256", "manifest"),
                ("manifestByteSize", "manifestSize"), ("bundledFileCount", "members"),
                ("tarSha256", "tarSha"), ("tarByteSize", "tarSize"))},
            "source": {"engineJobId": job, "engineCaseSlug": p["case"], "aoaDeg": p["alpha"],
                "remoteResultAttemptId": p["remote"], "remoteResultId": p["rid"],
                "promiseId": proof["promiseId"], "solverId": proof["solverId"],
                "progressiveEvidence": {"pointContentSignature": p["point"], "sequence": p["seq"],
                                        "reportContentSignature": proof["contentSignature"]}}}
        for name in ("brokered_hub_binding.database.json", "brokered_local_reclaim.intent.json",
                     "brokered_local_reclaim.json"):
            document = json.loads((folder / name).read_text())
            document["authorization"]["receipt"] = receipt
            if name == "brokered_local_reclaim.json":
                document["intentSha256"] = m["digest"](json.loads(
                    (folder / "brokered_local_reclaim.intent.json").read_text()))
            _write_json(folder / name, document)
        p["receipt"] = receipt
        p["projection"] = generated["pointProjections"][index]["projection"]
    p = points[0]
    receipt = p["receipt"]
    pairs = [[job, proof["assignmentSignature"]]]
    queries = "\n".join(m[name](pairs, hub, **options) for hub in (True, False)
        for name, options in (("locked_sql", {"terminal_failed": True}),
                              ("points_sql", {"terminal_failed": True}), ("terminal_report_sql", {})))
    relations = re.sub(r"\bIS\s+(?:NOT\s+)?DISTINCT\s+FROM\b", "", queries, flags=re.I)
    tables = sorted(set(re.findall(r"\b(?:FROM|JOIN)\s+([a-z_]\w*)", relations, re.I)) -
                    {"chosen", "LATERAL", "unnest"})
    schemas = ["terminal_zero_" + uuid.uuid4().hex for _ in range(2)]
    literal = m["diagnostic_json_literal"]
    instant = "2026-12-19T00:00:00Z"
    def insert(schema, table, row):
        return (f"INSERT INTO {schema}.{table} SELECT * FROM jsonb_populate_record("
                f"NULL::{schema}.{table},{literal(row)});")
    try:
        for hub, schema in zip((True, False), schemas):
            sql(f"BEGIN; CREATE SCHEMA {schema};" + "".join(
                f"CREATE TABLE {schema}.{table} AS SELECT * FROM public.{table} WITH NO DATA;"
                for table in tables) + "COMMIT;")
            attempt_id = p["id"] if hub else p["remote"]
            bundle = str(uuid.uuid4())
            archive = {**proof["archiveIdentity"], "sourceKind": "remote" if hub else "worker"}
            if authenticated:
                archive = objects[archive["sourceKind"]]["identity"]
            stored = json.loads(sql(f"SELECT progressive_report_compact_header({literal(full)});"))
            rows = {
                "sim_jobs": [{"id": job, "engine_job_id": job, "status": "cancelled", "engine_state": "cancelled",
                    "campaign_id": m["N"]["CAMPAIGN"], "completed_cases": completed, "total_cases": total,
                    "request_payload": {"remoteSolver": True, "syncPromiseId": proof["promiseId"],
                                        "remoteProgressiveExecution": envelope},
                    "finishedAt": instant, "ingestedAt": instant,
                    "strip_report": {} if hub else {"closedProgressiveFiles": {"complete": True}}}],
                "sync_sweep_promises": [{"id": proof["promiseId"], "registered_solver_id": proof["solverId"],
                                         "status": "cancelled"}],
                "progressive_remote_dispatches": [{"sim_job_id": job, "promise_id": proof["promiseId"],
                    "solver_id": proof["solverId"], "content_signature": proof["assignmentSignature"], "envelope": envelope}],
                "calculation_epochs": [{"id": m["N"]["CURRENT"], "current": True}],
                "progressive_generations": [{"id": m["GENERATION"], "epoch_id": m["N"]["CURRENT"],
                    "campaign_id": m["N"]["CAMPAIGN"], "status": "active", "benchmark_only": False}],
                "progressive_worker_submission_intents": [{"sim_job_id": job, "assignment_signature": proof["assignmentSignature"]}],
                "result_attempts": [{"id": attempt_id, "sim_job_id": job, "engine_job_id": job,
                    "result_id": p["result"] if hub else p["rid"], "engine_case_slug": p["case"],
                    "aoa_deg": p["alpha"], "method_key": p["method"], "status": "failed", "source": "queued",
                    "regime": "rans", "converged": False, "valid_for_polar": False, "unsteady": False,
                    "stalled": True, "first_order_fallback": False, "error": attempt["error"],
                    "evidence_payload": generated["projection"]["evidencePayload"],
                    "cl": generated["projection"]["cl"], "cd": generated["projection"]["cd"],
                    "cm": generated["projection"]["cm"]}],
                "progressive_remote_reports" if hub else "progressive_worker_reports": [{
                    "sim_job_id": job, "sequence": proof["sequence"], "content_signature": proof["contentSignature"],
                    "report": stored, "archive_bundle_id": bundle, "archived_at": instant,
                    **({} if hub else {"acknowledged_at": instant, "stopped_engine_job_id": job,
                                       "assignment_signature": proof["assignmentSignature"]})}],
                "progressive_report_archive_bundles": [{"id": bundle, "sim_job_id": job,
                    "source_kind": archive["sourceKind"], "bucket": archive["bucket"], "object_key": archive["objectKey"],
                    "generation": archive["generation"], "mime_type": "application/gzip", "compression": "gzip",
                    "archive_format": "jsonl", "stored_sha256": archive["storedSha256"],
                    "stored_byte_size": archive["storedByteSize"], "crc32c": archive["crc32c"], "member_count": 1,
                    "first_sequence": proof["sequence"], "last_sequence": proof["sequence"], "verified_at": instant}],
                "progressive_report_archive_members": [{"bundle_id": bundle, "source_kind": archive["sourceKind"],
                    "sim_job_id": job, "member_kind": "report", "sequence": proof["sequence"],
                    "content_signature": proof["contentSignature"], "report_sha256": proof["member"],
                    "report_byte_size": proof["memberSize"]}],
            }
            if hub:
                blob = str(uuid.uuid4())
                rows.update({
                    "progressive_remote_evidence_receipts": [{"sim_job_id": job, "result_attempt_id": p["id"],
                        "remote_result_attempt_id": p["remote"], "remote_result_id": p["rid"],
                        "sequence": p["seq"], "point_content_signature": p["point"]}],
                    "sync_brokered_evidence_uploads": [{"id": p["upload"], "engine_job_id": job,
                        "canonical_result_attempt_id": p["id"], "canonical_result_id": p["result"],
                        "canonical_artifact_id": p["artifact"], "promise_id": proof["promiseId"], "solver_id": proof["solverId"],
                        "engine_case_slug": p["case"], "remote_result_attempt_id": p["remote"], "remote_result_id": p["rid"],
                        "aoa_deg": p["alpha"], "bucket": p["bucket"], "object_key": p["key"], "generation": p["generation"],
                        "crc32c": p["crc"], "stored_byte_size": p["size"], "stored_sha256": p["sha"],
                        "tar_byte_size": p["tarSize"], "tar_sha256": p["tarSha"], "manifest_sha256": p["manifest"],
                        "manifest_byte_size": p["manifestSize"], "bundled_file_count": 1, "state": "bound",
                        "bound_at": instant, "verified_at": instant}],
                    "solver_evidence_archives": [{"id": p["archive"], "result_attempt_id": p["id"],
                        "source_artifact_id": p["artifact"], "blob_id": blob, "state": "current"}],
                    "solver_evidence_blobs": [{"id": blob, "bucket": p["bucket"], "object_key": p["key"],
                        "generation": p["generation"], "crc32c": p["crc"], "sha256": p["sha"], "byte_size": p["size"],
                        "backend": "gcs", "compression": "zstd", "uncompressed_tar_sha256": p["tarSha"],
                        "uncompressed_tar_byte_size": p["tarSize"], "verifiedAt": instant}],
                })
            else:
                rows.update({
                    "progressive_worker_hub_receipts": [{"sim_job_id": job, "result_attempt_id": p["remote"],
                        "sequence": p["seq"], "point_content_signature": p["point"], "delivered_at": instant,
                        "receipt": {"resultAttemptId": p["id"]}}],
                    "progressive_worker_archive_receipts": [{"sim_job_id": job, "point_content_signature": p["point"],
                        "brokered_upload_id": p["upload"], "received_at": instant,
                        "receipt": {"receipt": receipt, "receiptHmac": "f" * 64}}],
                    "progressive_worker_archive_reclaims": [{"sim_job_id": job, "point_content_signature": p["point"],
                                                             "completed_at": instant}],
                })
            # Additional genuine fixture attempts keep distinct canonical,
            # worker, archive and physical identities throughout the real SQL.
            point_tables = {"result_attempts", "progressive_remote_evidence_receipts", "sync_brokered_evidence_uploads",
                "solver_evidence_archives", "solver_evidence_blobs", "progressive_worker_hub_receipts",
                "progressive_worker_archive_receipts", "progressive_worker_archive_reclaims"}
            for extra in points[1:]:
                replacement = {p[key]: extra[key] for key in (
                    "id", "remote", "rid", "result", "archive", "artifact", "upload", "point", "case", "alpha", "key",
                    "manifest", "manifestSize") if p[key] != extra[key]}
                if hub:
                    replacement[blob] = str(uuid.uuid4())
                def remap(value):
                    if type(value) is dict:
                        return {key: remap(item) for key, item in value.items()}
                    if type(value) is list:
                        return [remap(item) for item in value]
                    return replacement.get(value, value)
                for table in point_tables & rows.keys():
                    added = remap(rows[table][0])
                    if table == "result_attempts":
                        added.update(evidence_payload=extra["projection"]["evidencePayload"],
                                     cl=extra["projection"]["cl"], cd=extra["projection"]["cd"], cm=extra["projection"]["cm"])
                    if table == "progressive_worker_archive_receipts":
                        added["receipt"]["receipt"] = extra["receipt"]
                    rows[table].append(added)
            sql("BEGIN;" + "".join(insert(schema, table, row)
                for table, records in rows.items() for row in records) + "COMMIT;")
        yield {"module": m, "data": {"job": job}, "pairs": pairs, "schemas": schemas, "sql": sql,
               "root": root, "sub": sub, "full": full, "projection": generated["projection"], "tables": tables,
               "objects": objects, "fixturePoints": points}
    finally:
        for schema in schemas:
            sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE;")


@pytest.mark.parametrize("status_shape", [None, (2, None), (2, "rhoPimpleFoam"), (4, None), (4, "rhoPimpleFoam")],
                         ids=["legacy", "two-idle", "two-stale-solver", "four-idle", "four-stale-solver"])
def test_cancelled_v1_terminal_failed_point_zero_count_sql_through_replay_and_confirmation(
        obsolete_attempt_database, tmp_path, monkeypatch, capsys, status_shape):
    import copy

    with _terminal_failed_zero_count_peer(obsolete_attempt_database, tmp_path, status_shape) as peer:
        m, job = peer["module"], peer["data"]["job"]
        snapshots = []
        for hub in (True, False):
            with _terminal_failed_transaction(peer, hub) as query:
                ordinary, held = m["snapshot"](query, peer["pairs"], hub)
                assert ordinary == {} and held == {job: "hub-owner" if hub else "worker-owner"}
                ready, held = m["snapshot"](query, peer["pairs"], hub, terminal_failed=True)
                assert not held and ready[job][1] == 0 and len(ready[job][3]) == 1
                assert m["same_diagnostic_body"](peer["full"], ready[job][5]["report"], query)
                snapshots.append(ready[job])
            for change in (
                "DELETE FROM result_attempts",
                "INSERT INTO result_attempts SELECT * FROM result_attempts",
                "UPDATE sim_jobs SET total_cases=0",
                "UPDATE sim_jobs SET engine_state='failed'",
                "UPDATE result_attempts SET valid_for_polar=true",
                f"INSERT INTO progressive_cfd_budget_extensions(source_engine_job_id,state) VALUES('{job}','pending')",
            ):
                with _terminal_failed_transaction(peer, hub, change) as query:
                    ready, held = m["snapshot"](query, peer["pairs"], hub, terminal_failed=True)
                    assert ready == {} and held == {job: "hub-owner" if hub else "worker-owner"}
        hub_row, worker_row = snapshots
        assert hub_row[3][0]["attempt"]["id"] != worker_row[3][0]["attempt"]["id"]
        cloud = {"reports": [peer["full"], peer["full"]], "projections": [
            {"sourceKind": kind, "points": [{"case": row[3][0]["case"], "alpha": row[3][0]["alpha"],
              "point": peer["full"]["result"]["polars"][0]["attempts"][0], "projection": peer["projection"]}]}
            for kind, row in zip(("remote", "worker"), snapshots)]}
        for row in snapshots:
            m["validate_terminal_failed_report"](job, row[3], row[5], 0, 8, full_report=peer["full"])
            if status_shape is not None:
                assert row[5]["report"]["status"]["active_solver"] == status_shape[1]
                assert row[5]["report"]["status"]["cpu_tokens_held"] == status_shape[0]
        m["compare_terminal_failed"](job, hub_row, worker_row, cloud)
        for fault in ("id", "remote", "case", "alpha", "attempt"):
            changed = copy.deepcopy(worker_row)
            if fault == "attempt":
                changed[3][0]["attempt"]["id"] = hub_row[3][0]["attempt"]["id"]
            else:
                changed[3][0][fault] = "different" if fault != "alpha" else 99
            with pytest.raises((ValueError, KeyError)):
                m["compare"](job, copy.deepcopy(hub_row), changed)
        points = m["compare"](job, copy.deepcopy(hub_row), worker_row)
        assert len(points) == 1 and not peer["full"]["result"]["polars"][0]["points"]
        kwargs = {"terminal_failed_proof": worker_row[5], "terminal_failed_full_report": peer["full"]}
        args = (tmp_path, job, "cancelled", points, m["digest"]([hub_row, worker_row, cloud]), set(), lambda: True)
        before = (peer["root"] / "status.json").read_bytes()
        active_status = json.loads(before)
        active_status["active_pids"] = [12345]
        _write_json(peer["root"] / "status.json", active_status)
        with pytest.raises(ValueError, match="unsettled engine"):
            m["retire"](*args, False, None, **kwargs)
        (peer["root"] / "status.json").write_bytes(before)
        with pytest.raises(ValueError, match="invalid or active execution"):
            m["retire"](*args[:5], {job}, args[6], False, None, **kwargs)
        result = json.loads((peer["root"] / "result.json").read_text())
        result["polars"][0]["points"] = copy.deepcopy(result["polars"][0]["attempts"])
        _write_json(peer["root"] / "result.json", result)
        with pytest.raises(ValueError, match="terminal local result differs from signed report"):
            m["retire"](*args, False, None, **kwargs)
        _write_json(peer["root"] / "result.json", peer["full"]["result"])
        preview = m["retire"](*args, False, None, **kwargs)
        assert m["retire"](*args, False, None, **kwargs) == preview
        assert (peer["root"] / "status.json").read_bytes() == before
        with pytest.raises(ValueError, match="workspace changed since preview"):
            m["retire"](*args, True, "0" * 64, **kwargs)
        fresh_volume = tmp_path / 'fresh-retirement'
        fresh_root, fresh_sub = fresh_volume / 'jobs' / job, fresh_volume / 'submissions' / job
        shutil.copytree(peer['root'], fresh_root)
        shutil.copytree(peer['sub'], fresh_sub)
        def interrupted_unlink(path):
            raise OSError("isolated unlink interruption")
        interrupted_unlink.avoids_symlink_attacks = m["shutil"].rmtree.avoids_symlink_attacks
        with monkeypatch.context() as patch:
            patch.setattr(m["shutil"], "rmtree", interrupted_unlink)
            with pytest.raises(OSError, match="isolated unlink interruption"):
                m["retire"](*args, True, preview["plan"], **kwargs)
        assert not peer["root"].exists() and (peer["sub"] / m["STAGE"]).is_dir()
        held_stage = peer['sub'] / m['STAGE']
        held_snapshot = _retention_snapshot(held_stage)
        with pytest.raises(ValueError, match='staged retirement requires preserved-file reconciliation'):
            m['retire'](*args, True, preview['plan'], **kwargs)
        assert _retention_snapshot(held_stage) == held_snapshot
        assert (peer['sub'] / m['JOURNAL']).is_file()
        # Verify the uninterrupted DB acknowledgement/confirmation journey on
        # a separate fresh fixture; never turn the held stage into deletion authority.
        peer['root'], peer['sub'] = fresh_root, fresh_sub
        args = (fresh_volume, *args[1:])
        preview = m['retire'](*args, False, None, **kwargs)
        assert m["retire"](*args, True, preview["plan"], **kwargs) == preview
        assert not peer["root"].exists() and not (peer["sub"] / m["STAGE"]).exists()
        sql, hz = peer["sql"], peer["schemas"][1]
        assert sql(f"SET search_path={hz},public;" + m["record_sql"](job, preview)) == job
        assert sql(f"SELECT completed_cases FROM {hz}.sim_jobs WHERE id='{job}'") == "0"
        assert sql(f"SELECT count(*) FROM {hz}.result_attempts WHERE status='failed' AND NOT valid_for_polar") == "1"
        assert sql(f"SELECT count(*) FROM {peer['schemas'][0]}.solver_evidence_archives") == "1"
        assert sql(f"SELECT count(*) FROM {hz}.progressive_report_archive_members") == "1"
        @contextlib.contextmanager
        def database(hub):
            assert hub is False
            with _terminal_failed_transaction(peer, False) as query:
                yield query
        namespace = m["confirm_committed"].__globals__
        with monkeypatch.context() as patch:
            patch.setitem(namespace, "database", database)
            patch.setitem(namespace, "VOLUME", fresh_volume)
            patch.setitem(namespace, "check_volume", lambda: None)
            m["confirm_committed"](peer["pairs"], {job: preview["plan"]})
            m["confirm_committed"](peer["pairs"], {job: preview["plan"]})
        assert not (peer["sub"] / m["JOURNAL"]).exists()
        assert (peer["sub"] / ".submission-cancelled.json").is_file()
        assert _retention_snapshot(held_stage) == held_snapshot
        assert (held_stage.parent / m['JOURNAL']).is_file()
        assert '"confirmed":1' in capsys.readouterr().out
        with _terminal_failed_transaction(peer, False) as query:
            ready, held = m["snapshot"](query, peer["pairs"], False, terminal_failed=True)
            assert ready == {} and held == {job: "worker-owner"}


def test_cancelled_v1_terminal_failed_point_deployed_status_requires_exact_signed_snapshot(obsolete_attempt_database):
    import copy
    import runpy

    m = runpy.run_path(str(Path(__file__).parents[1] / "scripts/deploy/retire-cancelled-delivered-hz.py"))
    job, points, proof, full = _terminal_failed_compact_fixture(m)
    full["status"] = {**_terminal_failed_deployed_status(job),
                      "solver_budget_progress": None, "scheduling": None}
    proof["report"] = json.loads(obsolete_attempt_database(
        f"SELECT progressive_report_compact_header({m['diagnostic_json_literal'](full)});"))
    before = copy.deepcopy(proof)
    m["validate_terminal_failed_header"](job, proof, 0, 8)
    m["validate_terminal_failed_report"](job, points, proof, 0, 8, full_report=full)
    assert m["same_diagnostic_body"](full, proof["report"], lambda query: [obsolete_attempt_database(query)])
    assert proof == before
    with pytest.raises(ValueError, match="terminal full report missing"):
        m["validate_terminal_failed_report"](job, points, proof, 0, 8)
    for fields in (
        {"phase": "solving_urans"}, {"active_pids": [12345]}, {"cpu_tokens_waiting": 1},
        {"cpu_tokens_held": True}, {"cpu_tokens_held": 8}, {"active_solver": "simpleFoam"},
        {"active_aoa_deg": float("nan")}, {"solver_budget_error": "unsettled"},
        {"execution_pool": "another-pool"}, {"unverified_extra": True},
    ):
        candidate = copy.deepcopy(proof)
        candidate["report"]["status"].update(fields)
        with pytest.raises(ValueError, match="terminal closed snapshot"):
            m["validate_terminal_failed_header"](job, candidate, 0, 8)
    for field in ("message", "active_case_slug", "cpu_tokens_held", "engine"):
        changed = copy.deepcopy(full)
        changed["status"][field] = (2 if field == "cpu_tokens_held" else
            {**changed["status"]["engine"], "build_id": "changed"} if field == "engine" else "changed")
        with pytest.raises(ValueError, match="terminal compact status differs from signed report"):
            m["validate_terminal_failed_report"](job, points, proof, 0, 8, full_report=changed)
        assert not m["same_diagnostic_body"](changed, proof["report"],
                                             lambda query: [obsolete_attempt_database(query)])
    for field in ("execution_stopped", "producer_stopped", "namespace_verified"):
        candidate = copy.deepcopy(proof)
        candidate["report"]["stopProof"][field] = False
        with pytest.raises(ValueError, match="terminal closed snapshot stop proof"):
            m["validate_terminal_failed_header"](job, candidate, 0, 8)
    changed = copy.deepcopy(full)
    changed["stopProof"]["observed_at"] = "2026-12-19T00:01:00Z"
    with pytest.raises(ValueError, match="terminal compact stop differs from signed report"):
        m["validate_terminal_failed_report"](job, points, proof, 0, 8, full_report=changed)


@contextlib.contextmanager
def _terminal_failed_transaction(peer, hub, change=""):
    # Match database() in the operator; large custody predicates otherwise
    # compile unnecessary JIT programs for each disposable connection.
    with _cancelled_diagnostic_transaction(peer, hub, "SET LOCAL jit=off;" + change) as query:
        yield query


@contextlib.contextmanager
def _terminal_staged_database(peer, hub, trace=None):
    import subprocess

    schema = peer["schemas"][0 if hub else 1]
    with subprocess.Popen(["psql", "-X", "-qAtw", "-v", "ON_ERROR_STOP=1"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as db:
        def query(text):
            if trace is not None:
                with Path(trace).open("a") as out:
                    out.write(json.dumps({"hub": hub, "sql": text}) + "\n")
            db.stdin.write(text + ";\n\\echo END-TERMINAL-FIXTURE\n")
            db.stdin.flush()
            rows = []
            while True:
                row = db.stdout.readline()
                if not row:
                    raise ValueError(db.stderr.read()[-1200:])
                if row == "END-TERMINAL-FIXTURE\n":
                    return rows
                rows.append(row.rstrip("\n"))
        try:
            query(f"SET search_path={schema},public; SET statement_timeout='30s'; SET lock_timeout='1s'; SET jit=off")
            yield query
        finally:
            if db.poll() is None:
                query("ROLLBACK")
            db.stdin.close()
            db.wait(timeout=10)


@contextlib.contextmanager
def _terminal_staged_transport(peer, tmp_path, monkeypatch):
    """Run the actual bootstrap/remote child and actual cloud JS; replace external transports only."""
    import copy
    import inspect
    import shlex
    import subprocess
    import sys

    m = peer["module"]
    source = Path(__file__).parents[1].joinpath("scripts/deploy/retire-cancelled-delivered-hz.py").read_text()
    source = source.split("# operator entry point\n")[0].replace(
        "exec(shared_code(), N)", "exec(" + repr(m["shared_code"]()) + ", N)", 1)
    source = source.replace("def checkpoint_hold():", "def checkpoint_hold():\n    return " + repr(m["checkpoint_hold"]()), 1)
    trace = tmp_path / "worker-transactions.jsonl"
    # The worker child has no Hub transport. Any accidental reader call in
    # transported remote() fails before it can touch another host.
    source += "\n" + inspect.getsource(_terminal_staged_database) + f'''
@contextlib.contextmanager
def database(hub):
    require(hub is False, "worker must not connect to Hub")
    with _terminal_staged_database({{"schemas":{peer["schemas"]!r}}}, False, {str(trace)!r}) as query:
        yield query
VOLUME = Path({str(tmp_path)!r})
def check_volume():
    require(VOLUME.is_dir(), "fixture volume missing")
N["in_use"] = lambda volume: set()
def forbidden_ssh(*args):
    raise ValueError("nested SSH forbidden")
N["ssh"] = forbidden_ssh
'''
    original_run, original_popen = subprocess.run, subprocess.Popen
    state = {"fault": None, "cloud": [], "hz": [], "leases": 0}

    def offline_popen(command, *args, **kwargs):
        if command[:2] == ["terminal-fixture-ssh", "hz-solver2"]:
            invocation = shlex.split(command[-1])
            assert invocation == ["ionice", "-c3", "nice", "-n19", "python3", "-IB", "-c", m["TERMINAL_BOOTSTRAP"]]
            state["hz"].append(True)
            if len(state["hz"]) % 2 == 0 and state.get("before_action"):
                state["before_action"]()
            return original_popen([sys.executable, "-IB", "-c", invocation[-1]], *args, **kwargs)
        return original_popen(command, *args, **kwargs)

    def offline_run(command, *args, **kwargs):
        if command[:2] != ["terminal-fixture-ssh", "airfoils.pro"]:
            return original_run(command, *args, **kwargs)
        parsed = shlex.split(command[-1])
        assert parsed[:8] == ["docker", "exec", "-i", "-w", "/app/apps/api", "app-node-api-1", "node", "--import"]
        script = parsed[-1]
        assert script in (m["CLOUD"], m["TERMINAL_REPORT_CLOUD"])
        terminal = script == m["TERMINAL_REPORT_CLOUD"]
        groups = json.loads(kwargs["input"])
        # Discovery has released both DB transactions before either cloud read.
        assert peer["sql"]("SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid=l.relation "
            f"WHERE c.relnamespace IN ('{peer['schemas'][0]}'::regnamespace,'{peer['schemas'][1]}'::regnamespace) "
            "AND l.mode IN ('RowShareLock','RowExclusiveLock')") == "0"
        objects = {}
        if terminal:
            assert [p["sourceKind"] for p in groups[peer["data"]["job"]]] == ["remote", "worker"]
            assert len(groups) == 1
            for value in peer["objects"].values():
                item = copy.deepcopy(value)
                objects[item["identity"]["objectKey"]] = item
            worker = objects[peer["objects"]["worker"]["identity"]["objectKey"]]
            if state["fault"] == "worker-truncated":
                worker["bytes"] = base64.b64encode(base64.b64decode(worker["bytes"])[:-4]).decode()
            if state["fault"] == "worker-generation":
                worker["identity"]["generation"] = "1797638400000002"
        else:
            for points in groups.values():
                for p in points:
                    objects[p["key"]] = {"identity": {"bucket": p["bucket"], "objectKey": p["key"],
                        "generation": p["generation"], "crc32c": p["crc"], "storedByteSize": p["size"]},
                        "metadata": {name: str(p[key]) for name, key in (
                            ("stored-sha256", "sha"), ("stored-size", "size"), ("tar-sha256", "tarSha"),
                            ("tar-size", "tarSize"), ("manifest-sha256", "manifest"),
                            ("manifest-size", "manifestSize"), ("bundled-file-count", "members"))}}
                    if p.get("history"):
                        archive = peer["historyObjects"][p["history"]["key"]]
                        objects[p["history"]["key"]] = copy.deepcopy(archive)
        storage = '''
import {Readable as FixtureReadable} from 'node:stream';
const objects=FIXTURE;
process.env.AIRFOILFOAM_EVIDENCE_BUCKET='terminal-fixture';
process.env.AIRFOILFOAM_DEPLOYMENT_ROLE='hub';
class Storage {
  bucket(bucket) { return {file(key,options) {
    const x=objects[key], a=x?.identity;
    if(!a || bucket!==a.bucket) throw Error('foreign object');
    return {
      async getMetadata() {return [{bucket,name:key,generation:a.generation,crc32c:a.crc32c,
        size:String(a.storedByteSize),metadata:x.metadata}];},
      createReadStream(opts) {
        if(options.generation!==a.generation || opts.validation!=='crc32c' || opts.decompress!==false)
          throw Error('unpinned read');
        return FixtureReadable.from(Buffer.from(x.bytes,'base64'));
      },
      async download() {
        if(!x.history) throw Error('must stream original reports');
        return [Buffer.from(x.bytes,'base64')];
      },
    };
  }};}
}
'''.replace("FIXTURE", json.dumps(objects))
        script = script.replace('import {Storage} from "@google-cloud/storage";', storage)
        run = original_run(["node", "--import", "tsx", "--input-type=module", "-e", script],
            input=kwargs["input"], capture_output=True, text=True,
            cwd=Path(__file__).parents[1] / "apps/api", timeout=60)
        assert run.returncode == 0, run.stderr[-1200:]
        state["cloud"].append("both-originals" if terminal else "evidence")
        if terminal:
            output = json.loads(run.stdout)
            entry = output[peer["data"]["job"]]
            state["terminalError"] = entry.get("error")
            if state["fault"] == "one-receipt":
                entry["checked"] = 1
                entry["receipts"].pop()
            if state["fault"] == "swapped-receipts":
                entry["receipts"].reverse()
            if state["fault"] == "byte-count":
                entry["bytes"] += 1
            run.stdout = json.dumps(output)
            if state.get("after_cloud"):
                state["after_cloud"]()
        return run

    with monkeypatch.context() as scoped:
        scoped.setitem(m["N"], "ssh", lambda host: ["terminal-fixture-ssh", host])
        scoped.setattr(subprocess, "Popen", offline_popen)
        scoped.setattr(subprocess, "run", offline_run)
        yield source, state, trace


@pytest.mark.parametrize("media", [None, "canonical-empty"], ids=["null-media", "signed-empty-media"])
def test_cancelled_v1_terminal_failed_point_transported_action_verifies_both_originals(
        obsolete_attempt_database, tmp_path, monkeypatch, media):
    with _terminal_failed_zero_count_peer(obsolete_attempt_database, tmp_path, (4, "rhoPimpleFoam"),
                                         authenticated=True) as peer:
        m, job = peer["module"], peer["data"]["job"]
        assert m["TERMINAL_EMPTY_MEDIA_SHA256"] == m["digest"]({"files": [], "media": []})
        if media:
            peer["sql"](f"UPDATE {peer['schemas'][1]}.sim_jobs SET strip_report=jsonb_set(strip_report,"
                f"'{{closedProgressiveFiles,mediaSha256}}','\"{m['TERMINAL_EMPTY_MEDIA_SHA256']}\"')")
        originals = json.dumps(peer["objects"], sort_keys=True)
        with _terminal_staged_transport(peer, tmp_path, monkeypatch) as (source, state, trace):
            with _terminal_staged_database(peer, True) as query:
                preview = m["inspect_group"](query, peer["pairs"], None, source, terminal_failed=True)
                assert preview["held"] == {} and set(preview["ok"]) == {job}
                assert preview["operation"] == "preview" and preview["terminalReportObjects"] == 2
                assert preview["objects"] == 1 and peer["root"].is_dir()
                again = m["inspect_group"](query, peer["pairs"], None, source, terminal_failed=True)
                assert again["ok"] == preview["ok"]  # Staging contributes no clock or nonce to the plan.
                applied = m["inspect_group"](query, peer["pairs"], {job: preview["ok"][job][0]}, source,
                                              terminal_failed=True)
                assert applied["held"] == {} and applied["operation"] == "apply"
                assert applied["ok"] == preview["ok"] and applied["terminalReportObjects"] == 2
        assert state["cloud"] == ["evidence", "both-originals"] * 3 and len(state["hz"]) == 6
        assert json.dumps(peer["objects"], sort_keys=True) == originals
        assert not peer["root"].exists() and not (peer["sub"] / m["JOURNAL"]).exists()
        assert (peer["sub"] / ".submission-cancelled.json").is_file()
        statements = [json.loads(line)["sql"] for line in trace.read_text().splitlines()]
        assert statements.count("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY") == 3
        assert any("FOR UPDATE OF j SKIP LOCKED" in sql for sql in statements)
        for schema in peer["schemas"]:
            assert peer["sql"](f"SELECT completed_cases||'|'||total_cases FROM {schema}.sim_jobs") == "0|8"
            assert peer["sql"](f"SELECT count(*) FROM {schema}.result_attempts") == "1"
            assert peer["sql"](f"SELECT count(*) FROM {schema}.progressive_report_archive_members") == "1"


def test_cancelled_v1_terminal_failed_point_staged_transport_refuses_stale_or_partial_proofs(
        obsolete_attempt_database, tmp_path, monkeypatch):
    with _terminal_failed_zero_count_peer(obsolete_attempt_database, tmp_path, (2, None), authenticated=True) as peer:
        m, job = peer["module"], peer["data"]["job"]
        before = _inventory_snapshot(peer["root"])
        with _terminal_staged_transport(peer, tmp_path, monkeypatch) as (source, state, _):
            with _terminal_staged_database(peer, True) as query:
                for fault in ("one-receipt", "swapped-receipts", "byte-count", "worker-truncated", "worker-generation"):
                    state["fault"] = fault
                    with pytest.raises(ValueError, match="terminal report cloud (custody differs|receipts differ)"):
                        m["inspect_group"](query, peer["pairs"], None, source, terminal_failed=True)
                    assert _inventory_snapshot(peer["root"]) == before
                    assert not (peer["sub"] / m["JOURNAL"]).exists()
                state["fault"] = None
                with (peer["root"] / ".execute.lock").open("rb") as running_preview:
                    fcntl.flock(running_preview, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    result = m["inspect_group"](query, peer["pairs"], None, source, terminal_failed=True)
                    assert not result["ok"] and job in result["held"]
                    assert _inventory_snapshot(peer["root"]) == before
                for hub in (True, False):
                    schema = peer["schemas"][0 if hub else 1]
                    state["after_cloud"] = lambda: peer["sql"](
                        f"UPDATE {schema}.progressive_report_archive_bundles SET generation='1797638400000002'")
                    state["hz"].clear()
                    result = m["inspect_group"](query, peer["pairs"], None, source, terminal_failed=True)
                    assert not result["ok"] and job in result["held"]
                    assert result["held"][job] == ("hub-stage-changed" if hub else "worker terminal authority changed")
                    assert _inventory_snapshot(peer["root"]) == before
                    peer["sql"](f"UPDATE {schema}.progressive_report_archive_bundles SET generation='1797638400000001'")
                    state.pop("after_cloud")
                # The Hub loses authority after final handoff but before the
                # native detach. The child must use its same-channel lease.
                state["hz"].clear()
                state["before_action"] = lambda: peer["sql"](
                    f"UPDATE {peer['schemas'][0]}.calculation_epochs SET current=false")
                try:
                    with pytest.raises(ValueError, match="Hub terminal authority changed"):
                        m["inspect_group"](query, peer["pairs"], None, source, terminal_failed=True)
                    assert _inventory_snapshot(peer["root"]) == before
                    assert not (peer["sub"] / m["JOURNAL"]).exists()
                finally:
                    peer["sql"](f"UPDATE {peer['schemas'][0]}.calculation_epochs SET current=true")


def test_cancelled_v1_terminal_failed_point_media_guard_runs_in_read_only_postgres(
        obsolete_attempt_database, tmp_path):
    with _terminal_failed_zero_count_peer(obsolete_attempt_database, tmp_path, (2, None)) as peer:
        m, job = peer["module"], peer["data"]["job"]
        schema = peer["schemas"][1]
        for value, accepted in ((None, True), (m["TERMINAL_EMPTY_MEDIA_SHA256"], True),
                                ("f" * 64, False), ("", False), ("null", False), ({}, False)):
            peer["sql"](f"UPDATE {schema}.sim_jobs SET strip_report=jsonb_set(strip_report,"
                f"'{{closedProgressiveFiles,mediaSha256}}',{m['diagnostic_json_literal'](value)})")
            with _terminal_staged_database(peer, False) as query:
                ready, held = m["terminal_read_snapshot"](query, peer["pairs"], False)
                assert (job in ready) is accepted
                assert held == ({} if accepted else {job: "worker-owner"})
        for hub in (True, False):
            for builder in (m["locked_sql"], m["points_sql"]):
                assert "FOR UPDATE" not in builder(peer["pairs"], hub, terminal_failed=True, read_only=True)
                assert "FOR SHARE" not in builder(peer["pairs"], hub, terminal_failed=True, read_only=True)
            assert "FOR SHARE" not in m["terminal_report_sql"](peer["pairs"], hub, read_only=True)


def test_cancelled_v1_terminal_failed_point_transport_pins_content_size_and_request():
    import copy
    import runpy

    m = runpy.run_path(str(Path(__file__).parents[1] / "scripts/deploy/retire-cancelled-delivered-hz.py"))
    request = "a" * 64
    packet = m["terminal_packet"]("proof", request, {"ready": {}, "held": {}})
    assert m["terminal_unpack"](packet, "proof", request) == packet["payload"]
    for fields in ({"kind": "action"}, {"requestSha256": "b" * 64}, {"payloadByteSize": True},
                   {"payloadByteSize": packet["payloadByteSize"] + 1}, {"payloadSha256": "b" * 64},
                   {"payload": {"ready": {"extra": []}, "held": {}}}, {"extra": True}):
        changed = copy.deepcopy(packet)
        changed.update(fields)
        with pytest.raises(ValueError, match="terminal response"):
            m["terminal_unpack"](changed, "proof", request)


def _terminal_failed_force_series():
    return {"t": [i / 100 for i in range(400)], "cl": [0.1 + i / 10000 for i in range(400)],
            "cd": [0.02 + i / 100000 for i in range(400)], "cm": [-0.01 - i / 100000 for i in range(400)],
            "samples": 400, "period_s": 0.2, "window_start": 0, "window_end": 3.99,
            "retained_cycles": 19, "shedding_freq_hz": 5, "source_start_time": 0}


def _terminal_failed_offload_fixture(peer, hub, *, short=False):
    import gzip
    import uuid
    import google_crc32c

    m, sql = peer["module"], peer["sql"]
    schema, kind = (peer["schemas"][0], "remote") if hub else (peer["schemas"][1], "worker")
    point = peer["fixturePoints"][0]
    attempt = point["id"] if hub else point["remote"]
    archive_id, event_id = str(uuid.uuid4()), str(uuid.uuid4())
    payload = sql(f"SELECT evidence_payload::text FROM {schema}.result_attempts WHERE id='{attempt}'")
    bundle = gzip.compress(payload.encode(), mtime=0)
    series = json.loads(sql(f"SELECT attempt_evidence_series_inventory({m['diagnostic_json_literal'](json.loads(payload))})"))
    archive = {"id": archive_id, "source_instance": f"isolated-{kind}", "result_attempt_id": attempt,
        "result_id": point["result"] if hub else point["rid"], "sim_job_id": peer["data"]["job"],
        "source_sha256": hashlib.sha256(payload.encode()).hexdigest(), "source_byte_size": len(payload.encode()),
        "history_series": series, "history_byte_size": sum(item["byteSize"] for item in series),
        "envelope_sha256": hashlib.sha256(payload.encode()).hexdigest(), "envelope_byte_size": len(payload.encode()),
        "stored_sha256": hashlib.sha256(bundle).hexdigest(), "stored_byte_size": len(bundle),
        "bucket": "terminal-fixture", "object_key": f"attempts/{kind}/{archive_id}.json.gz",
        "generation": "1797638400000001",
        "crc32c": base64.b64encode(google_crc32c.value(bundle).to_bytes(4, "big")).decode(),
        "verified_at": "2026-12-19T00:00:00Z"}
    literal = m["diagnostic_json_literal"]
    sql(f"""BEGIN;
      INSERT INTO {schema}.attempt_evidence_archives SELECT * FROM jsonb_populate_record(
        NULL::{schema}.attempt_evidence_archives,{literal(archive)});
      INSERT INTO {schema}.attempt_evidence_history_projections(result_attempt_id,archive_id,projection)
        SELECT id,'{archive_id}',attempt_evidence_make_projection(evidence_payload,id,'{archive_id}')
        FROM {schema}.result_attempts WHERE id='{attempt}';
      INSERT INTO {schema}.attempt_evidence_storage_events(id,result_attempt_id,archive_id,action,completed)
        VALUES('{event_id}','{attempt}','{archive_id}','shorten',true);
      UPDATE {schema}.result_attempts SET evidence_payload=attempt_evidence_compact(evidence_payload),
        evidence_archive_id='{archive_id}',evidence_storage_event_id='{event_id}' WHERE id='{attempt}';
      COMMIT;""")
    if short:
        sql(f"""UPDATE {schema}.attempt_evidence_history_projections hp SET projection=attempt_evidence_pack_projection(
          hp.projection,jsonb_populate_record(NULL::public.attempt_evidence_archives,to_jsonb(ar)))
          FROM {schema}.attempt_evidence_archives ar WHERE hp.archive_id=ar.id AND ar.id='{archive_id}'""")
    peer.setdefault("historyObjects", {})[archive["object_key"]] = {"history": True,
        "bytes": base64.b64encode(bundle).decode(), "identity": {"bucket": archive["bucket"],
        "objectKey": archive["object_key"], "generation": archive["generation"],
        "storedByteSize": archive["stored_byte_size"], "crc32c": archive["crc32c"]}}
    return archive_id, event_id


@pytest.mark.parametrize("completed,total,roles,short", [
    (0, 8, (True,), False), (0, 8, (False,), False),
    (1, 2, (True, False), False), (1, 2, (True, False), True),
], ids=["hub-offload-zero", "worker-offload-zero", "both-offload-redundant-point", "both-short-facts"])
def test_cancelled_v1_terminal_failed_point_offloaded_force_roundtrip_through_transported_apply(
        obsolete_attempt_database, tmp_path, monkeypatch, completed, total, roles, short):
    with _terminal_failed_zero_count_peer(obsolete_attempt_database, tmp_path, (4, "rhoPimpleFoam"),
            authenticated=True, completed=completed, total=total,
            history=_terminal_failed_force_series(), redundant=bool(completed)) as peer:
        m, job = peer["module"], peer["data"]["job"]
        for hub in roles:
            _terminal_failed_offload_fixture(peer, hub, short=short)
        retained = {schema: {table: peer["sql"](f"SELECT coalesce(jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)::text),'[]') "
            f"FROM {schema}.{table} t") for table in ("result_attempts", "attempt_evidence_archives",
                "attempt_evidence_history_projections", "attempt_evidence_storage_events", "progressive_report_archive_members")}
            for schema in peer["schemas"]}
        signed_before = json.dumps(peer["objects"], sort_keys=True)
        native_before = _inventory_snapshot(peer["root"])
        with _terminal_staged_transport(peer, tmp_path, monkeypatch) as (source, state, _):
            with _terminal_staged_database(peer, True) as query:
                preview = m["inspect_group"](query, peer["pairs"], None, source, terminal_failed=True)
                assert preview["held"] == {}, preview["held"]
                assert set(preview["ok"]) == {job} and preview["terminalReportObjects"] == 2
                assert _inventory_snapshot(peer["root"]) == native_before
                repeat = m["inspect_group"](query, peer["pairs"], None, source, terminal_failed=True)
                assert repeat["ok"] == preview["ok"]
                applied = m["inspect_group"](query, peer["pairs"], {job: preview["ok"][job][0]}, source,
                                              terminal_failed=True)
                assert applied["held"] == {} and applied["ok"] == preview["ok"]
                assert applied["terminalReportObjects"] == 2 and applied["operation"] == "apply"
        assert state["cloud"] == ["evidence", "both-originals"] * 3 and len(state["hz"]) == 6
        assert json.dumps(peer["objects"], sort_keys=True) == signed_before
        assert not peer["root"].exists() and not (peer["sub"] / m["JOURNAL"]).exists()
        for schema, tables in retained.items():
            for table, before in tables.items():
                assert peer["sql"](f"SELECT coalesce(jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)::text),'[]') "
                    f"FROM {schema}.{table} t") == before
            assert peer["sql"](f"SELECT completed_cases||'|'||total_cases FROM {schema}.sim_jobs") == f"{completed}|{total}"


def test_cancelled_v1_terminal_failed_point_offloaded_force_refuses_unproved_deltas(
        obsolete_attempt_database, tmp_path):
    import copy

    with _terminal_failed_zero_count_peer(obsolete_attempt_database, tmp_path, (2, None),
            authenticated=True, history=_terminal_failed_force_series()) as peer:
        m, job = peer["module"], peer["data"]["job"]
        for hub in (True, False):
            _terminal_failed_offload_fixture(peer, hub)
        rows = []
        for hub in (True, False):
            with _terminal_staged_database(peer, hub) as query:
                current, held = m["terminal_read_snapshot"](query, peer["pairs"], hub)
                assert not held
                rows.append(current[job])
        point = peer["full"]["result"]["polars"][0]["attempts"][0]
        cloud = {"reports": [peer["full"], peer["full"]], "projections": [
            {"sourceKind": kind, "points": [{"case": point["case_slug"], "alpha": point["aoa_deg"],
              "point": point, "projection": peer["projection"]}]} for kind in ("remote", "worker")]}
        original = copy.deepcopy(rows)
        with _terminal_staged_database(peer, False) as query:
            restored = m["terminal_rehydrated_rows"](job, *rows, cloud, query)
            assert rows == original
            assert restored[0][3][0]["attempt"]["storedProjection"] == rows[0][3][0]["attempt"]["projection"]
            for side in (0, 1):
                for fault in ("array", "metadata", "missing-proof", "owner", "source-sha", "compact-sha", "paths", "incomplete"):
                    changed, evidence = copy.deepcopy(rows), copy.deepcopy(cloud)
                    attempt = changed[side][3][0]["attempt"]
                    if fault == "array":
                        evidence["projections"][side]["points"][0]["projection"]["evidencePayload"]["force_history"]["cl"][0] += 0.5
                    elif fault == "metadata":
                        attempt["projection"]["evidencePayload"]["force_history"]["samples"] += 1
                    elif fault == "missing-proof":
                        attempt.pop("historyStorage")
                    elif fault == "owner":
                        attempt["historyStorage"]["archive"]["job"] = "00000000-0000-0000-0000-000000000001"
                    elif fault == "source-sha":
                        attempt["historyStorage"]["archive"]["sourceSha256"] = "f" * 64
                    elif fault == "compact-sha":
                        attempt["historyStorage"]["projection"]["compactSha256"] = "f" * 64
                    elif fault == "paths":
                        attempt["historyStorage"]["projection"]["removedPaths"].pop()
                    else:
                        attempt["historyStorage"]["event"]["completed"] = False
                    with pytest.raises(ValueError, match="terminal"):
                        m["terminal_rehydrated_rows"](job, *changed, evidence, query)
            assert rows == original
        assert peer["root"].is_dir() and not (peer["sub"] / m["JOURNAL"]).exists()


def test_cancelled_v1_terminal_failed_point_redundant_points_are_exact_failed_subset():
    import copy
    import runpy

    m = runpy.run_path(str(Path(__file__).parents[1] / "scripts/deploy/retire-cancelled-delivered-hz.py"))
    job, points, proof, full = _terminal_failed_compact_fixture(m, 1, 2)
    polar = full["result"]["polars"][0]
    polar["points"] = [copy.deepcopy(polar["attempts"][0])]
    m["validate_terminal_failed_report"](job, points, proof, 1, 2, full_report=full)
    for fault in ("successful", "media", "different-array", "extra-point", "duplicate-point", "different-body"):
        changed = copy.deepcopy(full)
        p = changed["result"]["polars"][0]
        if fault == "successful":
            p["points"][0]["converged"] = True
        elif fault == "media":
            p["points"][0]["images"] = {"pressure": "valuable.png"}
        elif fault == "different-array":
            p["points"][0]["force_history"] = _terminal_failed_force_series()
        elif fault == "extra-point":
            p["points"][0]["aoa_deg"] = 42
        elif fault == "duplicate-point":
            p["points"].append(copy.deepcopy(p["points"][0]))
        else:
            p["points"][0]["error"] = "different original body"
        with pytest.raises(ValueError, match="terminal"):
            m["validate_terminal_failed_report"](job, points, proof, 1, 2, full_report=changed)


def test_cancelled_v1_terminal_failed_point_cloud_refuses_reordered_redundant_original_body(
        obsolete_attempt_database, tmp_path, monkeypatch):
    import gzip
    import google_crc32c

    with _terminal_failed_zero_count_peer(obsolete_attempt_database, tmp_path, (2, None),
            authenticated=True, completed=1, total=2, redundant=True) as peer:
        m = peer["module"]
        for hub, kind in ((True, "remote"), (False, "worker")):
            schema = peer["schemas"][0 if hub else 1]
            obj = peer["objects"][kind]
            line = json.loads(gzip.decompress(base64.b64decode(obj["bytes"])))
            point = line["report"]["result"]["polars"][0]["points"][0]
            key = next(iter(point))
            point[key] = point.pop(key)  # Same values and content signature; different original body bytes.
            report_text = json.dumps(line["report"], separators=(",", ":"))
            line.update(reportSha256=hashlib.sha256(report_text.encode()).hexdigest(),
                        reportByteSize=len(report_text.encode()))
            bundle = gzip.compress((json.dumps(line, separators=(",", ":")) + "\n").encode(), mtime=0)
            obj["bytes"] = base64.b64encode(bundle).decode()
            obj["identity"].update(storedByteSize=len(bundle), storedSha256=hashlib.sha256(bundle).hexdigest(),
                crc32c=base64.b64encode(google_crc32c.value(bundle).to_bytes(4, "big")).decode(),
                reportSha256=line["reportSha256"], reportByteSize=line["reportByteSize"])
            peer["sql"](f"""BEGIN;
              UPDATE {schema}.progressive_report_archive_bundles SET stored_sha256='{obj['identity']['storedSha256']}',
                stored_byte_size={len(bundle)},crc32c='{obj['identity']['crc32c']}';
              UPDATE {schema}.progressive_report_archive_members SET report_sha256='{line['reportSha256']}',
                report_byte_size={line['reportByteSize']}; COMMIT;""")
        before = _inventory_snapshot(peer["root"])
        with _terminal_staged_transport(peer, tmp_path, monkeypatch) as (source, state, _):
            with _terminal_staged_database(peer, True) as query:
                with pytest.raises(ValueError, match="terminal report cloud custody differs"):
                    m["inspect_group"](query, peer["pairs"], None, source, terminal_failed=True)
                assert state["terminalError"] == "redundant-point"
        assert _inventory_snapshot(peer["root"]) == before
        assert not (peer["sub"] / m["JOURNAL"]).exists()
