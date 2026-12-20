from __future__ import annotations

from contextlib import contextmanager
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time
from types import SimpleNamespace
from urllib.parse import unquote, urlsplit

import pytest
from fastapi.testclient import TestClient

import airfoilfoam.api.main as api_main
from airfoilfoam.config import get_settings


def test_brokered_reclaim_accepts_only_completed_inactive_case_from_running_job(
    tmp_path, monkeypatch
) -> None:
    token = "r" * 40
    monkeypatch.setenv("AIRFOILFOAM_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("AIRFOILFOAM_CONTROL_PLANE_TOKEN", token)
    get_settings.cache_clear()
    calls: list[str] = []

    lock_modes: list[bool] = []

    def reclaim(job_root, evidence_dir, authorization, *, acquire_job_lock=True):
        calls.append(authorization.case_slug)
        lock_modes.append(acquire_job_lock)
        return SimpleNamespace(
            to_dict=lambda: {
                "state": "complete",
                "bytes_freed": 4096,
                "files_removed": 2,
            }
        )

    monkeypatch.setattr(api_main, "reclaim_brokered_remote_evidence", reclaim)
    try:
        settings = get_settings()
        job_id = "running-partial-reclaim"
        job_root = settings.job_dir(job_id)
        completed_slug = "condition_a0"
        active_slug = "condition_a1"
        for slug in (completed_slug, active_slug):
            (job_root / "cases" / slug / "evidence").mkdir(
                parents=True, exist_ok=True
            )
        (job_root / "status.json").write_text(
            json.dumps(
                {
                    "job_id": job_id,
                    "state": "running",
                    "phase": "solving_urans",
                    "total_cases": 2,
                    "completed_cases": 1,
                    "active_case_slug": active_slug,
                }
            ),
            encoding="utf-8",
        )
        (job_root / "result.json").write_text(
            json.dumps(
                {
                    "job_id": job_id,
                    "state": "running",
                    "polars": [
                        {
                            "speed": 30.0,
                            "chord": 1.0,
                            "reynolds": 1_000_000,
                            "points": [
                                {"case_slug": completed_slug, "aoa_deg": 0.0}
                            ],
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )
        client = TestClient(api_main.create_app())
        headers = {"authorization": f"Bearer {token}"}

        accepted = client.post(
            "/internal/evidence-uploads/reclaim",
            headers=headers,
            json={
                "jobId": job_id,
                "caseSlug": completed_slug,
                "evidenceBase": "evidence",
                "receipt": {"aoaDeg": 0.0},
                "receiptHmac": "a" * 64,
            },
        )
        active = client.post(
            "/internal/evidence-uploads/reclaim",
            headers=headers,
            json={
                "jobId": job_id,
                "caseSlug": active_slug,
                "evidenceBase": "evidence",
                "receipt": {"aoaDeg": 1.0},
                "receiptHmac": "a" * 64,
            },
        )
        missing = client.post(
            "/internal/evidence-uploads/reclaim",
            headers=headers,
            json={
                "jobId": job_id,
                "caseSlug": "condition_missing",
                "evidenceBase": "evidence",
                "receipt": {"aoaDeg": 2.0},
                "receiptHmac": "a" * 64,
            },
        )

        assert accepted.status_code == 200, accepted.text
        assert accepted.json()["bytes_freed"] == 4096
        assert active.status_code == 409
        assert missing.status_code == 409
        progressive = client.post(
            "/internal/evidence-uploads/reclaim",
            headers=headers,
            json={
                "jobId": job_id,
                "caseSlug": completed_slug,
                "evidenceBase": "evidence",
                "receipt": {"kind": "hub-progressive-evidence-custody", "aoaDeg": 0.0},
                "receiptHmac": "a" * 64,
            },
        )
        assert progressive.status_code == 409
        assert calls == [completed_slug]
        assert lock_modes == [False]
        for name in ("status.json", "result.json"):
            path = job_root / name
            payload = json.loads(path.read_text())
            payload["state"] = "completed"
            path.write_text(json.dumps(payload), encoding="utf-8")
        terminal_custody = client.post(
            "/internal/evidence-uploads/reclaim",
            headers=headers,
            json={
                "jobId": job_id,
                "caseSlug": completed_slug,
                "evidenceBase": "evidence",
                "receipt": {"kind": "hub-progressive-evidence-custody"},
                "receiptHmac": "a" * 64,
            },
        )
        assert terminal_custody.status_code == 200
        assert calls == [completed_slug, completed_slug]
        assert lock_modes == [False, True]
    finally:
        get_settings.cache_clear()


def _raw_operator():
    path = Path(__file__).resolve().parents[1] / "scripts/deploy/raw_interrupted_release.py"
    spec = importlib.util.spec_from_file_location("raw_release", path)
    tool = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tool)
    return tool


def _fixture_query(schema, statement):
    assert os.environ["DEVCOORDINATOR_RUN_ID"] and re.fullmatch("raw_owner_[0-9a-f]{32}", schema)
    script = """
import {createRequire} from 'node:module';
import {readFileSync} from 'node:fs';
const schema=process.argv[1];
if (!/^raw_owner_[a-f0-9]{32}$/.test(schema)) throw Error();
const db=createRequire(process.cwd()+'/packages/db/package.json')('postgres')(process.env.DATABASE_URL,
  {max:1,onnotice:()=>{},connection:{search_path:schema,statement_timeout:'5s'}});
try{await db.unsafe(readFileSync(0,'utf8'));}finally{await db.end();}
"""
    subprocess.run([shutil.which("node"), "--input-type=module", "-e", script, schema],
                   input=statement, text=True, timeout=15, check=True, cwd=Path(__file__).resolve().parents[1])


def _raw_release_records(p):
    for path in p.submission.glob(".submission-*.json"):
        path.write_text(json.dumps({**json.loads(path.read_bytes()), "recorded_at":"2025-12-31T23:59:59+00:00"}))
    if p.stop["fence"] == "cancel_marker":
        (p.source / "cancelled").write_bytes(b"cancelled")
    (p.source / "status.json").write_text(json.dumps({
        "requested_engine":json.loads((p.source / "request.json").read_bytes())["expected_engine"], "phase":"cancelled",
        "active_pids":[], "cpu_tokens_waiting":0, "cpu_tokens_held":0,
        **json.loads(p.terminal)["status"],
    }))


def _registered_raw(tmp_path, monkeypatch, p, tool):
    """Reuse the actual owner bootstrap, two PG schemas, native locks and fake
    generation-pinned storage of test_evidence_store's registered raw journey."""
    d = p.driver
    root = Path(__file__).resolve().parents[1]
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root).decode().strip()
    for server in (p.servers["hz"], p.servers["hub"]):
        server.update(deploymentRevision=revision, engineRevision=revision,
                      databaseName=unquote(urlsplit(os.environ["DATABASE_URL"]).path[1:]))
    history, sources = d.ack.historical_package(d, root, revision, p.servers)
    # Replace the synthetic transport placeholder with the complete reviewed
    # package. The shared fixture checks equality of the entire dictionary.
    p.package.clear()
    p.package.update(history)
    _raw_release_records(p)
    with p.cloud(p.scope) as bucket:
        store = bucket

    @contextmanager
    def binding(server, work):
        assert not p.source_peer.held and server == p.servers["hub"]
        yield store
    monkeypatch.setattr(d, "HUB_PRIVATE", tmp_path / "hub")
    monkeypatch.setattr(d, "cloud_binding", binding)
    monkeypatch.setattr(d, "engine_runtime", lambda *args: {"fixture": "private restored source"})
    monkeypatch.setitem(d.M, "release", tool)
    review = d.collect(history, p.servers, p.raw, p.pins, p.terminal, p.operation)
    capture = d.collect(history, p.servers, p.raw, p.pins, p.terminal, p.operation, reviewed=review)
    def cloud(message):
        out = []
        transfer = d.transfer
        def receive(source, destination, size, deadline):
            with (p.operation / ("snapshot" + d.SUFFIX)).open("rb") as stream:
                return transfer(stream, destination, size, deadline)
        with monkeypatch.context() as adapter:
            adapter.chdir("/")
            adapter.setattr(d, "frame_read", lambda *args: message)
            adapter.setattr(d, "frame_send", lambda pipe, data, deadline: out.append(data))
            adapter.setattr(d, "transfer", receive)
            d.cloud_engine({"package": history, "servers": p.servers, "deadlineAt": d.host.Deadline().end_at})
        return out[-1]
    records = {}
    for key, value in (("capture",capture), ("review",review)):
        raw = d.raw.canonical(value)
        records[key] = tool.encode(raw)
        records[key+"Sha256"] = d.write_private(p.operation / (key+".json"), raw)
    copied = d.raw.canonical(cloud({"op":"copy", **records}))
    cloud_hash = d.write_private(p.operation / "cloud.json", copied)
    restored = cloud({"op":"restore", **records, "cloud":tool.encode(copied), "cloudSha256":cloud_hash})
    restore_name = "restore-" + "0"*32 + ".json"
    context = d.ack.context_from_operation(d, p.operation, {**records,"cloudSha256":cloud_hash,
        "manualRestoreFile":restore_name, "manualRestoreSha256":d.write_private(p.operation / restore_name, d.raw.canonical(restored))}, history)
    context["historicalVersions"] = p.servers
    assert len(p.client.objects) == 3
    base_endpoint, child = d.endpoint, d.host.child
    monkeypatch.setattr(d.host, "containers", lambda *args: {"sweeper":{"id":"fixture"}})
    monkeypatch.setattr(d, "marker", lambda *args: "fixture")
    # Keep the actual private Node bootstrap, Drizzle, signed readers and
    # transaction protocol. Relocate only the container root and SQL schema.
    def local(argv):
        if argv[0] == "git":
            return child(argv)
        assert argv[:3] == ["docker","exec","-i"]
        side = local.side
        schema = p.fixture_schemas[side]
        assert re.fullmatch("raw_owner_[0-9a-f]{32}", schema)
        code = d.NODE_BOOT.replace("'/app/", "'" + root.as_posix() + "/")
        code = code.replace("connection:{application_name:", "connection:{search_path:'" + schema + "',application_name:")
        code = code.replace("database.schema==='public'", "database.schema==='" + schema + "'")
        return child([shutil.which("env"), "--chdir="+str(root/"apps/sweeper"),
            "AIRFOILFOAM_DEPLOYMENT_ROLE="+("remote-solver" if side=="hz" else "hub"),
            "TSX_DISABLE_CACHE=1", "NODE_DISABLE_COMPILE_CACHE=1", "TSX_TSCONFIG_PATH="+str(root/"apps/sweeper/tsconfig.json"),
            shutil.which("node"), "--import", "tsx", "--input-type=module", "-e", code, argv[-1]])
    monkeypatch.setattr(d.host, "child", local)
    events = []
    @contextmanager
    def endpoint(role, package, servers, deadline):
        assert len(d.host.canonical({"package":package,"servers":servers,"deadlineAt":deadline.end_at}))+1 <= d.BOOT_LIMIT
        if role == "cloud":
            def ask(message):
                return d.ack.cloud_execute(d, {"package":package, "servers":servers}, message, d.engine_runtime(package, "hub"))
            yield SimpleNamespace(ask=ask)
        elif role == "source":
            with base_endpoint(role, history, servers, deadline) as source:
                if not package.get("release"):
                    yield source
                    return
                turn = first = None
                def ask(message):
                    nonlocal first,turn
                    op = message["op"]
                    if op == "open":
                        first = message
                        return source.ask(message)
                    if op == "check":
                        return source.ask(message)
                    if op == "raw-plan":
                        turn = tool.native_turn(d, first, source.root, source.identity, source.recheck,
                                                source.inspect_inventory, source.authority, message)
                        return next(turn)
                    if op == "finish":
                        with pytest.raises(StopIteration):
                            turn.send(message)
                        source.close()
                        return {"released":True,"source":source.identity}
                    return turn.send(message)
                try:
                    yield SimpleNamespace(ask=ask)
                finally:
                    if turn:
                        turn.close()
        else:
            local.side = side = role.removeprefix("owner-")
            with d.owner_channel({"servers":servers,"package":package,"deadlineAt":deadline.end_at}, side) as send:
                def ask(message):
                    events.append((side,message["op"]))
                    if message["op"] == "raw-lock":
                        assert p.source_peer.held
                        if side == "hz" and hasattr(p, "race"):
                            p.race()
                    try:
                        return send(message)
                    except d.OperatorFailure as error:
                        error.add_note(f"{side} {message['op']} {error.phase} {error.reason}")
                        raise
                yield SimpleNamespace(ask=ask)
    monkeypatch.setattr(d, "endpoint", endpoint)
    operator = {"operationId":"73000000-2222-4222-8222-222222222222","actor":"governed","reason":"raw capture"}
    review = d.ack.acknowledgement_flow(d,history,p.servers,history,sources,context,p.terminal,operator)
    registered = d.ack.acknowledgement_flow(d,history,p.servers,history,sources,context,p.terminal,operator,review)
    assert registered["authorizesCleanup"] is False
    package = tool.release_package(d,root,revision,p.servers)
    anchor = {k:registered[k] for k in ("id","acknowledgementSha256")}
    anchor["terminalSha256"] = d.digest(p.terminal)
    action = {**operator,"job":p.source.name,"operationId":"74000000-2222-4222-8222-222222222222","reason":"working files"}
    def run(mode, plan=None):
        before = p.client.downloads
        if mode == "preview-cli":
            directory = p.operation / "raw-release"
            manifest = p.operation / "servers.json"
            report = p.operation / "terminal.json"
            args = ["preview", "--repository", str(root), "--tool-revision", revision,
                    "--operation-dir", str(directory), "--job", p.source.name,
                    "--operation-id", action["operationId"], "--actor", action["actor"], "--reason", action["reason"],
                    "--servers", str(manifest), "--servers-sha256", d.write_private(manifest, d.raw.canonical(p.servers)),
                    "--terminal-report", str(report), "--terminal-sha256", d.write_private(report, p.terminal),
                    "--acknowledgement-id", anchor["id"], "--acknowledgement-sha256", anchor["acknowledgementSha256"]]
            assert tool.main(d,args) == 0
            item = d.decode((directory / "plan.json").read_bytes())
            assert p.client.downloads == before + 3 and d.digest((directory / "inventory.json").read_bytes()) == item["inventorySha256"]
            return item
        item, inventory = tool.run(d,package,p.servers,history,sources,anchor,registered["anchors"],
                                   p.terminal,action,mode,plan,d.host.Deadline())
        assert p.client.downloads == before + 3 and d.digest(inventory)==item["inventorySha256"]
        return item
    return run, events


@pytest.mark.parametrize("watchdog", [False, True])
def test_manual_zero_angle_raw_release_uses_registered_restore_and_real_owner_gates(tmp_path, monkeypatch, watchdog, capsys):
    from test_evidence_store import _raw_driver_fixture, _sha
    assert os.environ["DEVCOORDINATOR_RUN_ID"] and os.environ["DATABASE_URL"]
    started = time.monotonic()

    def progress(phase):
        # Report between real operations, outside the short database fence.
        with capsys.disabled():
            print(f"\nRaw release watchdog={watchdog} phase={phase} elapsed={time.monotonic()-started:.1f}s", flush=True)

    progress("postgres-fixture")
    tool = _raw_operator()
    root = Path(__file__).resolve().parents[1]
    d = tool.load(root / "scripts/deploy/raw_interrupted_operator.py")
    hashes = {key:_sha((root / "src/airfoilfoam" / (key+".py")).read_bytes()) for key in d.ENGINE}
    monkeypatch.setenv("XFOIL_TEST_RAW_RELEASE","1")
    p = _raw_driver_fixture(tmp_path, monkeypatch, database=True, persistent=True,
                            engine_hashes_override=hashes, watchdog=watchdog)
    try:
        progress("capture-and-register")
        run, events = _registered_raw(tmp_path, monkeypatch, p, tool)
        journal = p.submission / tool.JOURNAL
        def tree():
            return {f.relative_to(p.source).as_posix():os.readlink(f) if f.is_symlink() else f.read_bytes()
                    for f in p.source.rglob("*") if f.is_symlink() or f.is_file()}
        before = tree()
        fences = {f.name:f.read_bytes() for f in p.submission.iterdir()}
        progress("preview")
        plan = run("preview")
        assert plan["files"] == (9 if watchdog else 4) and plan["links"] == 2
        assert tree() == before and not journal.exists()
        assert ("hz","raw-lock") not in events
        if not watchdog:
            progress("preview-cli")
            assert run("preview-cli") == plan
            progress("reject-drift-and-corruption")
            with pytest.raises(ValueError):
                run("apply", {**plan, "files":plan["files"]+1})
            for obj in p.client.objects.values():
                with monkeypatch.context() as broken:
                    broken.setattr(obj, "data", bytes([obj.data[0] ^ 1]) + obj.data[1:])
                    with pytest.raises(ValueError):
                        run("apply", plan)
                assert tree() == before and not journal.exists()
            progress("reject-owner-changes")
            job = p.source.name
            for role, insert, remove in (
                ("hub",f"INSERT INTO progressive_cfd_budget_extensions(source_engine_job_id,state) VALUES ('{job}','exhausted')",
                 "DELETE FROM progressive_cfd_budget_extensions"),
                ("hz",f"INSERT INTO remote_asset_references(remote_download_url) VALUES ('/jobs/%31{job[1:]}/files/cases/raw')",
                 "DELETE FROM remote_asset_references"),
                ("hub","UPDATE calculation_epochs SET current=false","UPDATE calculation_epochs SET current=true"),
                ("hz","UPDATE progressive_worker_reports SET report=jsonb_set(report,'{status,completed_cases}','1')",
                 "UPDATE progressive_worker_reports SET report=jsonb_set(report,'{status,completed_cases}','0')"),
                ("hz","UPDATE sim_jobs SET strip_report='{\"workerRetirement\":{}}'","UPDATE sim_jobs SET strip_report=NULL"),
                ("hub","UPDATE progressive_cfd_execution_stops SET acknowledged_at=observed_at-interval '1 microsecond'",
                 "UPDATE progressive_cfd_execution_stops SET acknowledged_at=clock_timestamp()"),
            ):
                _fixture_query(p.fixture_schemas[role], insert)
                with pytest.raises(p.driver.OperatorFailure):
                    run("apply", plan)
                _fixture_query(p.fixture_schemas[role], remove)
                assert tree() == before and not journal.exists()
            progress("reject-late-reference-and-active-source")
            # A reference inserted after both standalone proofs must also
            # refuse at the actual commit fence, before the first unlink.
            with monkeypatch.context() as change:
                change.setattr(p, "race", lambda: _fixture_query(p.fixture_schemas["hz"],
                    f"INSERT INTO result_media(storage_key) VALUES ('jobs/{job}/cases/owned')"), raising=False)
                with pytest.raises(p.driver.OperatorFailure):
                    run("apply", plan)
            _fixture_query(p.fixture_schemas["hz"], "DELETE FROM result_media")
            assert tree() == before and not journal.exists()
            p.process_ids.append(10000)
            with pytest.raises(ValueError):
                run("apply", plan)
            p.process_ids.clear()
            extra = p.source / "cases/unlisted"
            extra.write_bytes(b"unacknowledged case")
            with pytest.raises(ValueError):
                run("apply", plan)
            extra.unlink()
            assert tree() == before and not journal.exists()
            progress("interruption-and-recovery")
            unlink = tool.unlink_leaf
            def interrupted(*args):
                unlink(*args)
                raise InterruptedError("after first durable unlink")
            with monkeypatch.context() as crash:
                crash.setattr(tool,"unlink_leaf",interrupted)
                with pytest.raises(InterruptedError):
                    run("apply", plan)
            assert journal.exists() and len(tree()) == len(before)-1
            survivor = tree()
            extra.write_bytes(b"new")
            with pytest.raises(ValueError):
                run("recover", plan)
            extra.unlink()
            assert tree() == survivor
            assert run("recover",plan) == plan
        else:
            progress("apply")
            assert run("apply",plan) == plan
        assert not journal.exists()
        assert tree() == {name:data for name,data in before.items() if not name.startswith(("cases/","meshes/"))}
        assert {f.name:f.read_bytes() for f in p.submission.iterdir()} == fences
        assert events.count(("hz","raw-commit")) == events.count(("hub","raw-commit")) == 1
        progress("replay")
        assert run("recover",plan) == plan and events.count(("hz","raw-commit")) == 1
        assert len(p.client.objects) == 3
    finally:
        for schema in p.fixture_schemas.values():
            _fixture_query(schema, f'DROP SCHEMA "{schema}" CASCADE')


def test_raw_release_refuses_mixed_or_partial_and_independently_recounts_restored_bytes(tmp_path,monkeypatch):
    from test_evidence_store import _raw_forensic
    tool = _raw_operator()
    p = _raw_forensic(tmp_path,monkeypatch,partial=True)
    with pytest.raises(ValueError):
        tool.whole(p.scope,p.source.name)
    p.scope["binding"]["completedCases"] = 0
    with pytest.raises(ValueError):
        tool.whole(p.scope,p.source.name)
    other = tmp_path / "restored"
    other.mkdir()
    p = _raw_forensic(other,monkeypatch)
    with p.module.directory(p.source) as fd:
        rows, _ = p.module.snapshot(fd,p.scope)
        mapped = {r["path"]:r for r in rows}
        assert tool.census(fd,mapped)
        next(p.source.rglob("log.solver")).write_bytes(b"same length drift".ljust(len(b"original interrupted solver log\n")))
        with pytest.raises(ValueError):
            tool.census(fd,mapped)


def test_raw_release_watchdog_scale_durable_prefix_and_exact_recovery(tmp_path, monkeypatch, capsys):
    """Measure native metadata cost only. PG and both registered readers are
    exercised separately above. Never synthesize a receipt for the large tree.
    """
    from test_evidence_store import _raw_driver_fixture

    p = _raw_driver_fixture(tmp_path, monkeypatch, watchdog=True)
    _raw_release_records(p)
    d, peer, tool = p.driver, p.source_peer, _raw_operator()
    parents = [p.source / f"cases/c12_u34/transient_a0/processor{i}/postProcessing/surfaceSampling" for i in range(2)]
    for parent in parents:
        parent.mkdir(parents=True)
    existing = sum(1 for path in p.source.rglob("*") if not path.is_symlink() and path.is_dir())
    times = [parents[i % 2] / f"0.{i:09d}" for i in range(6093 - existing)]
    for directory in times:
        directory.mkdir()
    fields = ("pressure", "velocity", "wallShearStress", "vorticity", "temperature")
    for i in range(24_249 - len(p.files)):
        (times[i % len(times)] / f"airfoil_{fields[i // len(times)]}.raw").write_bytes(b"field\n")

    terminal = d.decode(p.terminal)
    opening = d.source_request({"scope": tool.encode(p.raw), "terminalSha256": d.digest(p.terminal)},
                               p.pins, [owner.value for owner in p.owner_peers], p.terminal)
    opening.update(terminalState="failed", nativeResultSha256=d.digest(d.raw.canonical(terminal["result"])))
    journal = p.submission / tool.JOURNAL
    try:
        source = peer.ask(opening)
        inventory = peer.ask({"op": "inventory"})
        body = tool.decoded(inventory["inventory"])
        expected, order = tool.working_set(d, p.scope, body, p.request, True)
        assert len(expected) == 30_344 and len(order) == 24_251
        assert sum(row["kind"] == "directory" for row in expected.values()) == 6093
        assert 4_831_285 <= len(body) <= d.raw.MAX_JSON
        # Account for the measured logical bytes without generating 13 GB.
        # Charge a full header and worst-case padding for each USTAR member.
        logical = 13_084_630_400
        bound = logical + len(body) + len(p.raw) + (24_249 + 2) * 1023 + 1024 + 10239
        assert logical <= d.raw.MAX_BYTES and bound <= d.raw.MAX_STREAM
        assert d.raw.envelope_limit(bound) <= d.MAX_ENVELOPE
        proof = {"job": p.source.name, "inventorySha256": inventory["inventorySha256"],
                 "nativeSha256": d.digest(d.raw.canonical(source))}

        def turn(action, approved=None):
            return tool.native_turn(d, opening, p.source, source, peer.recheck, peer.inspect_inventory,
                                    peer.authority, {"op": "raw-plan", "action": action,
                                    "proof": proof, "inventory": inventory["inventory"], "approved": approved})

        preview = turn("preview")
        plan = next(preview)
        assert (plan["files"], plan["links"]) == (24_249, 2)
        with pytest.raises(StopIteration):
            preview.send({"op": "finish"})
        assert not journal.exists()
        pin = d.digest(d.raw.canonical(plan))
        apply = turn("apply", pin)
        assert next(apply) == plan
        # Advance only the native monotonic clock, only after an exact durable
        # prefix. Real time and the absolute outer deadline remain in force.
        unlink, removed, sample = tool.unlink_leaf, [], 512
        def measure(*args):
            if not removed:
                measure.start = time.monotonic()
            unlink(*args)
            removed.append(args[1])
        def clock():
            return time.monotonic() + (5 if len(removed) == sample else 0)
        with monkeypatch.context() as expiry:
            expiry.setattr(tool, "time", SimpleNamespace(time=time.time, monotonic=clock))
            expiry.setattr(tool, "unlink_leaf", measure)
            start = time.monotonic()
            assert apply.send({"op": "raw-arm", "planSha256": pin}) == {"armed": True, "planSha256": pin}
            with pytest.raises(ValueError, match="Raw working-file release refused"):
                apply.send({"op": "raw-unlink", "planSha256": pin, "expiresAt": int(time.time()*1000)+4500})
            stopped = time.monotonic()
        assert removed == order[:sample]
        saved = d.host.read_regular(journal, tool.MAX_JOURNAL, private=True)
        assert 4 * 1024**2 < len(saved) <= tool.MAX_JOURNAL == 8 * 1024**2
        assert d.decode(saved)["planSha256"] == pin
        with capsys.disabled():
            print(f"\nRaw native scale entries={len(expected)} inventoryBytes={len(body)} journalBytes={len(saved)} "
                  f"censusAndIntentMs={(measure.start-start)*1000:.1f} "
                  f"durableUnlinks={sample} unlinkMs={(stopped-measure.start)*1000:.1f}", flush=True)
        replay = turn("recover", pin)
        assert next(replay) == plan
        replay.close()
        # A hole beyond the authorized prefix must stop before any more work.
        (p.source / order[-1]).unlink()
        with pytest.raises(ValueError, match="Raw working-file release refused"):
            next(turn("recover", pin))
        assert journal.read_bytes() == saved and (p.source / order[sample]).is_file()
    finally:
        peer.close()
