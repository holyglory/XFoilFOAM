"""Manual one-job release of fully restored, unreported HZ raw working files.

Run this module directly in isolated mode. The normal raw driver never loads
it. Only the exact deployment-pinned worker executes the native operation.
"""
import base64
from contextlib import contextmanager, ExitStack
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import stat
import sys
import time

BASIS = "raw-interrupted-working-files-v1"
JOURNAL = ".retiring-" + BASIS + ".json"
UUID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
SHA = re.compile(r"[a-f0-9]{64}")
# Keep the entire sealed metadata pass and in-place unlink bounded. No
# pagination or partial approval is possible for a larger source.
MAX_ENTRIES = 32_768
MAX_JOURNAL = 8 * 1024**2
EXTRAS = {"release": "scripts/deploy/raw_interrupted_release.py",
          "node": "scripts/deploy/raw-interrupted-release.mjs",
          "guards": "scripts/deploy/cancelled_historical_receipts.py"}


def need(ok):
    if not ok:
        raise ValueError("Raw working-file release refused")


def encode(body):
    return base64.b64encode(body).decode("ascii")


def decoded(value):
    body = base64.b64decode(value, validate=True)
    need(encode(body) == value)
    return body


def whole(scope, job):
    b = scope["binding"]
    need(UUID.fullmatch(job) and b["engineJobId"] == job and type(b["completedCases"]) is int
         and b["completedCases"] == 0 and scope["selection"] == {
             "kind": "whole-unreported-job", "unitId": None, "roots": ["cases", "meshes"]})


def stamp(st):
    # Directory size/mtime change when a child is removed. Every directory
    # itself and every surviving leaf must keep its exact original identity.
    ids = [st.st_dev, st.st_ino, st.st_mode, st.st_uid, st.st_gid]
    if not stat.S_ISDIR(st.st_mode):
        ids.extend((st.st_nlink, st.st_size, st.st_ctime_ns, st.st_mtime_ns, st.st_blocks))
    return ids


@contextmanager
def child(parent, name, before):
    fd = os.open(name, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW, dir_fd=parent)
    try:
        need(stamp(os.fstat(fd)) == before)
        yield fd
        need(stamp(os.stat(name, dir_fd=parent, follow_symlinks=False)) == before)
    finally:
        os.close(fd)


def census(root_fd, expected, *, hash_files=True, remaining=False, deadline=None):
    """Independent no-follow enumeration, including empty directories.

    A restore has no materialized symlinks. A recovering worker must still
    have every directory and exactly a suffix of the ordered original leaves.
    """
    seen = {}
    device = os.fstat(root_fd).st_dev

    def visit(parent, name, path):
        if deadline is not None:
            deadline()
        need(path in expected and path not in seen)
        row = expected[path]
        st = os.stat(name, dir_fd=parent, follow_symlinks=False)
        need(st.st_dev == device and st.st_uid == os.geteuid())
        seen[path] = stamp(st)
        if row["kind"] == "directory":
            need(stat.S_ISDIR(st.st_mode))
            with child(parent, name, seen[path]) as fd:
                with os.scandir(fd) as entries:
                    for part in entries:
                        visit(fd, part.name, path + "/" + part.name)
                need(st.st_ctime_ns == os.fstat(fd).st_ctime_ns)
        elif row["kind"] == "symlink":
            need(stat.S_ISLNK(st.st_mode) and st.st_nlink == 1 and os.readlink(name, dir_fd=parent) == row["target"])
        else:
            need(row["kind"] == "file" and stat.S_ISREG(st.st_mode)
                 and st.st_nlink == 1 and st.st_size == row["byteSize"])
            if hash_files:
                with os.fdopen(os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent), "rb") as stream:
                    need(stamp(os.fstat(stream.fileno())) == seen[path])
                    digest = hashlib.sha256()
                    left = st.st_size
                    while left:
                        block = stream.read(min(left, 1024**2))
                        need(block)
                        digest.update(block)
                        left -= len(block)
                    need(not stream.read(1) and digest.hexdigest() == row["sha256"]
                         and stamp(os.fstat(stream.fileno())) == seen[path])
        need(stamp(os.stat(name, dir_fd=parent, follow_symlinks=False)) == seen[path])

    for name in ("cases", "meshes"):
        visit(root_fd, name, name)
    need(all(name in seen or (remaining and row["kind"] != "directory") for name, row in expected.items()))
    return seen


def restored_census(d, destination, scope_bytes, inventory):
    """Called after each independent pinned reader's complete EOF verification."""
    scope = d.decode(scope_bytes)
    whole(scope, scope["binding"]["engineJobId"])
    rows = d.decode(inventory)["entries"]
    need(len(rows) <= MAX_ENTRIES)
    with d.raw.directory(destination, private=True) as restored:
        need(set(os.listdir(restored)) == {d.raw.SCOPE, d.raw.INVENTORY, "files"})
        for name, body in ((d.raw.SCOPE, scope_bytes), (d.raw.INVENTORY, inventory)):
            with d.raw.base._regular(restored, name, len(body)) as (fd, info):
                need(d.raw.base._read(fd, len(body)) == body
                     and stamp(os.stat(name, dir_fd=restored, follow_symlinks=False)) == stamp(info))
        with d.raw.directory(destination / "files", private=True) as files:
            need(set(os.listdir(files)) == {"cases", "meshes"})
            census(files, {r["path"]: r for r in rows if r["kind"] != "symlink"})


def working_set(d, scope, inventory, request, watchdog):
    rows = d.raw.inventory_input(inventory, d.digest(inventory), scope, d.digest(d.raw.canonical(scope)))
    need(len(rows) <= MAX_ENTRIES)
    d.review_inventory(scope, inventory)
    expected = {r["path"]: r for r in rows}
    chord, speed = request["chord_lengths"][0], request["speeds"][0]
    case = "cases/" + f"c{chord:g}_u{speed:g}".replace("-", "m").replace(".", "p")
    for path, row in expected.items():
        parts = path.split("/")
        if parts[0] == "cases" and len(parts) > 1:
            need(path == case or path.startswith(case + "/"))
            if len(parts) > 2 and re.fullmatch(r"(?:transient_)?a\d+", parts[2]):
                need(parts[2] in ("a0", "transient_a0"))
        # No canonical package, alternate retention owner, or published
        # attempt. The watchdog's opaque interrupted frame and sidecar must
        # pass the existing complete watchdog inventory check before sealing.
        need(not re.search(r"(\.tar(?:\.[^.]+)?$|quarantine|forensic|retention[-_]?hold|\.intent\.json$|\.complete\.json$)", path, re.I))
        if "evidence" in parts or parts[-1] == "evidence_manifest.json" or parts[-1].startswith(".engine_evidence."):
            need(watchdog and (path == case + "/a0/evidence" or path.startswith(case + "/a0/evidence/")))
        need(not {"images", "scaled_media"}.intersection(parts))
        if row["kind"] == "symlink":
            need(parts[-1] in ("uniform", "polyMesh")
                 and expected[d.raw.link_target(row, scope)]["kind"] == "directory")
    # Links are removed first, never followed. Directories, including their
    # entry points, stay in place for independent recovery identity checks.
    order = sorted((p for p in expected if expected[p]["kind"] != "directory"),
                   key=lambda p: (expected[p]["kind"] != "symlink", p))
    return expected, order


def controls(d, root, submission, first, journal):
    required = {".execution-owner.json", ".execute.lock", ".publication.lock", "request.json",
                "status.json", "runtime.json", "cases", "meshes"}
    need(required <= set(os.listdir(root)) <= required | {"result.json", "cancelled"})
    permanent = {".submission.lock", ".submission-accepted.json", ".submission-dispatching.json"}
    names = set(os.listdir(submission))
    need(permanent <= names <= permanent | {".submission-cancelled.json", JOURNAL}
         and (JOURNAL in names) == journal)
    for path in (root / ".execute.lock", root / ".publication.lock", submission / ".submission.lock"):
        need(path.lstat().st_size == 0)
    for name in names - {".submission.lock", JOURNAL}:
        entry = d.decode(d.host.read_regular(submission / name, 65536))
        need(isinstance(entry.get("recorded_at"), str) and entry["recorded_at"].strip())
    if os.path.lexists(root / "cancelled"):
        need(d.host.read_regular(root / "cancelled", 9) == b"cancelled")
    request = d.decode(d.host.read_regular(root / "request.json", 2 * 1024**2))
    status = d.decode(d.host.read_regular(root / "status.json", 2 * 1024**2))
    need(request["execution_id"] == root.name and request["expected_engine"] == status["requested_engine"]
         and status["state"] == status["phase"] == first["terminalState"] and status["active_pids"] == []
         and status.get("cpu_tokens_waiting", 0) == status.get("cpu_tokens_held", 0) == 0
         and type(status["completed_cases"]) is int and status["completed_cases"] == 0
         and type(status["total_cases"]) is int and status["total_cases"] == len(first["engineRequest"]["aoa"]["angles"])
         and not any(status.get(k) for k in ("forces", "polars", "results", "evidence_artifacts", "frame_track", "steady_history")))
    if os.path.lexists(root / "result.json"):
        result = d.decode(d.host.read_regular(root / "result.json", 2 * 1024**2))
        need(result["job_id"] == root.name and result["state"] == status["state"] and result["polars"] == []
             and not any(result.get(k) for k in ("points", "attempts", "evidence_artifacts"))
             and d.digest(d.raw.canonical(result)) == first["nativeResultSha256"])
    runtime = d.decode(d.host.read_regular(root / "runtime.json", 2 * 1024**2))
    if first["terminalState"] == "failed":
        need(first.get("watchdogSha256") and runtime["phase"] == "postprocessing"
             and first["stopProof"]["fence"] == "terminal_result")
    else:
        need(first["terminalState"] == "cancelled" and runtime["phase"] == "cancelled"
             and status.get("active_solver") is None and status.get("active_case_slug") is None
             and first["stopProof"]["fence"] == "cancel_marker" and ".submission-cancelled.json" in names)


def publish(submission_fd, body, deadline):
    # Same linkable anonymous inode protocol as worker_retirement._publish_journal.
    # An unsupported filesystem fails before any source can be removed.
    need(len(body) <= MAX_JOURNAL)
    with os.fdopen(os.open(".", os.O_TMPFILE | os.O_RDWR, 0o600, dir_fd=submission_fd), "w+b") as output:
        need(output.write(body) == len(body))
        output.flush()
        os.fsync(output.fileno())
        deadline()
        os.link(f"/proc/self/fd/{output.fileno()}", JOURNAL, dst_dir_fd=submission_fd, follow_symlinks=True)
        os.fsync(submission_fd)


def unlink_leaf(root_fd, path, identities, held, deadline):
    with ExitStack() as stack:
        parent = root_fd
        parts = path.split("/")
        for i, part in enumerate(parts[:-1], 1):
            parent = stack.enter_context(child(parent, part, identities["/".join(parts[:i])]))
        held()
        need(stamp(os.stat(parts[-1], dir_fd=parent, follow_symlinks=False)) == identities[path])
        deadline()
        os.unlink(parts[-1], dir_fd=parent)
        os.fsync(parent)


def native_turn(d, first, root, source, recheck, inspect_inventory, authority, request):
    """Yield the plan, then accept at most one bounded commit and confirmation."""
    action = request["action"]
    need(request["op"] == "raw-plan" and action in ("preview", "apply", "recover"))
    scope = d.raw.scope_input(decoded(first["scope"]), first["pins"])
    whole(scope, root.name)
    proof = request["proof"]
    inventory = decoded(request["inventory"])
    need(proof["job"] == root.name and proof["inventorySha256"] == d.digest(inventory)
         and proof["nativeSha256"] == d.digest(d.raw.canonical(source)))
    expected, order = working_set(d, scope, inventory, first["engineRequest"], bool(first.get("watchdogSha256")))
    submission = root.parent.parent / "submissions" / root.name
    journal = submission / JOURNAL
    recovering = action == "recover"
    committed = request.get("confirmed")
    with d.raw.directory(root) as root_fd, d.raw.directory(submission) as sub_fd:
        def check(journal_exists):
            need(recheck() is True)
            controls(d, root, submission, first, journal_exists)
            for name, fd in (("job", root_fd), ("submission", sub_fd)):
                st = os.fstat(fd)
                volume = source["native"]["volume"][name]
                need((st.st_dev, st.st_ino) == (volume["device"], volume["inode"]))

        if committed is not None and not os.path.lexists(journal):
            # Lost confirmation after pruning. Never start a second unlink.
            need(recovering and request["approved"] == d.digest(d.raw.canonical(committed)))
            check(False)
            remaining = census(root_fd, expected, remaining=True)
            need(not remaining.keys() & set(order)
                 and d.digest(d.raw.canonical(remaining)) == committed["directoriesSha256"])
            command = yield committed
            need(command == {"op": "finish"})
            return
        check(recovering)
        if not recovering:
            need(inspect_inventory(authority) == inventory)
        found = census(root_fd, expected, remaining=recovering)
        if recovering:
            previous = d.host.read_regular(journal, MAX_JOURNAL, private=True)
            saved = d.decode(previous)
            identities = saved["identities"]
            need(identities.keys() == expected.keys() and all(identities[p] == s for p, s in found.items()))
        else:
            identities = found
        # A reviewed journal permits a missing prefix only, never arbitrary
        # gaps, extra names, or a replacement with an identical digest.
        pending = [p for p in order if p in found]
        need(pending == order[len(order) - len(pending):])
        empty = {k: v for k, v in identities.items() if expected[k]["kind"] == "directory"}
        item = {"basis": BASIS, **proof, "entriesSha256": d.digest(d.raw.canonical(identities)),
                "directoriesSha256": d.digest(d.raw.canonical(empty)),
                "allocatedBytes": sum(identities[p][-1] * 512 for p in order),
                "files": sum(expected[p]["kind"] == "file" for p in order),
                "links": sum(expected[p]["kind"] == "symlink" for p in order)}
        plan = d.digest(d.raw.canonical(item))
        body = d.raw.canonical({"planSha256": plan, "identities": identities})
        need(len(body) <= MAX_JOURNAL and item["allocatedBytes"] > 0)
        if recovering:
            need(previous == body)
        check(recovering)
        if committed is not None:
            need(recovering and committed == item and not pending and request["approved"] == plan)
            intent = stamp(journal.lstat())
            command = yield item
            need(command == {"op": "finish"})
            check(True)
            need(census(root_fd, expected, hash_files=False, remaining=True) == empty
                 and d.host.read_regular(journal, MAX_JOURNAL, private=True) == body and stamp(journal.lstat()) == intent)
            os.unlink(JOURNAL, dir_fd=sub_fd)
            os.fsync(sub_fd)
            check(False)
            return
        command = yield item
        if action == "preview":
            need(command == {"op": "finish"})
            check(False)
            need(census(root_fd, expected, hash_files=False) == found)
            return
        # A non-renewable local monotonic lease starts BEFORE either DB gate.
        # Peer clock offsets or delay in a network leg cannot extend it.
        need(command == {"op": "raw-arm", "planSha256": plan} and plan == request["approved"])
        until = time.monotonic() + 4.5
        command = yield {"armed": True, "planSha256": plan}
        need(command["op"] == "raw-unlink" and command["planSha256"] == plan)
        end = command["expiresAt"] / 1000
        left = end - time.time()
        need(0 < left <= 5)
        until = min(until, time.monotonic() + left)

        def deadline():
            need(time.monotonic() < until and time.time() < end)

        def held():
            deadline()
            for fd, path in ((sub_fd, submission), (root_fd, root)):
                need(os.path.samestat(os.fstat(fd), path.lstat()))
            need(stamp(journal.lstat()) == intent)

        check(recovering)
        need(census(root_fd, expected, hash_files=False, remaining=recovering, deadline=deadline) == found)
        if not recovering:
            deadline()
            publish(sub_fd, body, deadline)
        intent = stamp(journal.lstat())
        need(d.host.read_regular(journal, MAX_JOURNAL, private=True) == body)
        held()
        for path in pending:
            unlink_leaf(root_fd, path, identities, held, deadline)
        deadline()
        check(True)
        need(census(root_fd, expected, hash_files=False, remaining=True, deadline=deadline) == empty)
        held()
        confirmation = yield {"removed": True, "planSha256": plan}
        need(confirmation == {"op": "raw-confirm", "planSha256": plan})
        check(True)
        need(census(root_fd, expected, hash_files=False, remaining=True) == empty
             and d.host.read_regular(journal, MAX_JOURNAL, private=True) == body and stamp(journal.lstat()) == intent)
        os.unlink(JOURNAL, dir_fd=sub_fd)
        os.fsync(sub_fd)
        check(False)
        command = yield {"confirmed": True}
        need(command == {"op": "finish"})


def source_session(d, first, root, source, recheck, inspect_inventory, authority, deadline):
    request = d.frame_read(sys.stdin.buffer, deadline)
    turn = native_turn(d, first, root, source, recheck, inspect_inventory, authority, request)
    try:
        answer = next(turn)
        while True:
            d.frame_send(sys.stdout.buffer, answer, deadline)
            command = d.frame_read(sys.stdin.buffer, deadline)
            if command == {"op": "check"}:
                need(recheck() is True)
                answer = source
                continue
            try:
                answer = turn.send(command)
            except StopIteration:
                need(command == {"op": "finish"})
                return
    finally:
        turn.close()


def load(path):
    spec = importlib.util.spec_from_file_location("_manual_" + path.stem, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def release_package(d, repository, revision, servers):
    """Pin these extras separately. Do not change any historical reader layout."""
    package = d.source_package(repository, revision, servers)
    need(Path(__file__).resolve() == repository / EXTRAS["release"])
    deadline = d.host.Deadline()
    for key, path in EXTRAS.items():
        body = d.host.command(["git", "-C", str(repository), "show", revision + ":" + path], deadline=deadline)
        need(body == d.host.read_regular(repository / path, d.BOOT_LIMIT))
        package["sources"][key] = encode(body)
        package["hashes"][key] = d.digest(body)
    return {**package, "release": True, "custody": True}


def gates(d, package, scope, campaign):
    """Compile the historical FK/row/NOWAIT and non-key barriers unchanged.

    No operation frame supplies SQL. Only typed IDs from the authenticated
    anchor and captured campaign enter this private, hash-pinned bootstrap.
    """
    import types
    h = types.ModuleType("_historical_locks")
    code = decoded(package["sources"]["guards"])
    need(d.digest(code) == package["hashes"]["guards"])
    exec(compile(code, "<pinned historical locks>", "exec"), h.__dict__)
    b = scope["binding"]
    job = b["engineJobId"]
    need(all(UUID.fullmatch(v) for v in (job, b["registeredSolverId"], b["epochId"], b["generationId"], campaign)))
    need(SHA.fullmatch(b["assignmentSignature"]))
    spec = {"N": {"CURRENT": b["epochId"], "CAMPAIGN": campaign, "SOLVER": b["registeredSolverId"]},
            "GENERATION": b["generationId"],
            "selection": lambda _: f"(VALUES ('{job}'::uuid,'{b['assignmentSignature']}'::text))"}
    result = {}
    for side in ("hz", "hub"):
        statements = []
        h.fence(spec, statements.append, [(job, b["assignmentSignature"])], side == "hub")
        foreign_keys, *locks = statements
        need("pg_constraint" in foreign_keys and all("NOWAIT" in s for s in locks))
        commit = []
        h.commit_fence(commit.append, side == "hub")
        need(len(commit) == 2 and commit[0].startswith("SET LOCAL") and commit[1].endswith("IN SHARE MODE NOWAIT"))
        # The private Node peer supplies its own stricter time limits.
        sql = {"foreignKeys": foreign_keys, "locks": locks + [commit[1]], "checkpoints": h.checkpoint_free_sql()}
        result[side] = {"job": job, "campaign": campaign, "queries": encode(d.raw.canonical(sql)),
                        "source": package["sources"]["node"], "sha256": package["hashes"]["node"]}
    return result


def receipt(item, pin):
    return {**{k: item[k] for k in ("basis", "job", "acknowledgementId", "files", "links", "allocatedBytes")},
            "planSha256": pin}


def restore(d, package, servers, deadline, anchor, doc):
    pins = doc["pins"]
    with d.endpoint("cloud", package, servers, deadline) as cloud:
        value = cloud.ask({"op": "ack-restore", "id": anchor["id"],
            "acknowledgementSha256": anchor["acknowledgementSha256"], "anchors": doc,
            "scope": doc["scope"], "scopeSha256": pins["scopeSha256"]})
    need(value["kind"] == "raw-ack-verified-v1" and "restoreDirectory" not in value
         and value["authorizesCleanup"] is value["authorizesReplay"] is value["authorizesPublication"] is False
         and value["scope"] == doc["scope"] and value["binding"] == doc["binding"]
         and value["objects"] == doc["objects"] and value["inventorySha256"] == pins["inventorySha256"]
         and value["rawReceiptSha256"] == pins["rawReceiptSha256"]
         and d.digest(decoded(value["inventory"])) == pins["inventorySha256"])
    check = value["verification"]
    need(all(check[key] == expected for key, expected in doc["verification"].items() if key != "dualReaderSha256"))
    capture = value["capture"]
    need(capture["ownerBefore"] == capture["ownerAfter"]
         and d.digest(d.raw.canonical(capture)) == pins["captureSha256"])
    for original in capture["ownerBefore"]:
        need(not original["points"] and all(original[k] == v for k, v in doc["owners"]["captured"][original["role"]].items()))
        need(all(original[k] == pins[k] for k in ("authorizationSha256", "envelopeSha256", "reportsSha256")))
    return value


def stage(d, peers, doc, terminal, original, anchor, committed):
    responses = [peer.ask({"op": "raw-stage", "scope": doc["scope"], "terminal": encode(terminal),
        "anchor": anchor, "original": original[i], "committed": committed if i == 0 else None})
        for i, peer in enumerate(peers)]
    groups = {"captured": original, "current": [r["current"] for r in responses],
              "historical": [r["previous"] for r in responses]}
    for pair in groups.values():
        d.compare_owners(*pair, doc["pins"])
    bridge = peers[1].ask({"op": "owner-bridge", "groups": groups,
                           "terminal": encode(terminal), "terminalSha256": d.digest(terminal)})
    for key in ("semanticOwnerSha256", "hzSemanticSha256", "hubSemanticSha256",
                "resultSha256", "statusSha256", "stopSha256", "pointsSha256"):
        need(bridge[key] == doc["pins"][key])
    return responses


def apply(d, peers, native, item, pin, deadline):
    # The same absolute deadline covers BOTH DB gates and the native commit.
    # No retry or second unlink on an exception or an uncertain transaction.
    expires = min(deadline.end_at, int(time.time() * 1000) + 4500)
    end = time.monotonic() + 4.5
    need(native.ask({"op": "raw-arm", "planSha256": pin}) == {"armed": True, "planSha256": pin})
    for role, peer in zip(("hz", "hub"), peers):
        need(time.monotonic() < end and time.time() * 1000 < expires)
        answer = peer.ask({"op": "raw-lock", "item": item, "planSha256": pin, "expiresAt": expires})
        need(answer == {"held": role, "planSha256": pin, "expiresAt": expires})
    need(time.monotonic() < end and time.time() * 1000 < expires)
    need(native.ask({"op": "raw-unlink", "planSha256": pin, "expiresAt": expires})
         == {"removed": True, "planSha256": pin})
    for role, peer in zip(("hz", "hub"), peers):
        need(time.monotonic() < end and time.time() * 1000 < expires)
        need(peer.ask({"op": "raw-commit", "planSha256": pin}) == {"released": role, "planSha256": pin})
    # Read the committed HZ receipt outside the write transaction before
    # pruning anything from submissions. A lost answer leaves the intent.
    need(peers[0].ask({"op": "raw-receipt"}) == {"receipt": receipt(item, pin)})
    need(native.ask({"op": "raw-confirm", "planSha256": pin}) == {"confirmed": True})


def run(d, package, servers, history, sources, anchor, doc, terminal, operator, action, approved, deadline):
    scope = d.raw.scope_input(decoded(doc["scope"]), {k: doc["pins"][k] for k in ("scopeSha256","bindingSha256")})
    whole(scope, operator["job"])
    d.validate_servers(servers, scope)
    need(action in ("preview", "apply", "recover") and (approved is None) == (action == "preview")
         and doc["hubInstanceId"] == servers["hub"]["instanceId"]
         and d.digest(terminal) == anchor["terminalSha256"] == doc["pins"]["terminalSha256"]
         and d.ack.sha_json(doc) == anchor["acknowledgementSha256"])
    package = {**package, "history": history}
    verified = restore(d, package, servers, deadline, anchor, doc)
    capture = verified["capture"]
    original = capture["ownerBefore"]
    package["gates"] = gates(d, package, scope, original[1]["campaignOwner"]["campaignId"])
    pin = d.digest(d.raw.canonical(approved)) if approved else None
    with ExitStack() as stack:
        peers = [stack.enter_context(d.endpoint("owner-" + role, package, servers, deadline)) for role in ("hz", "hub")]
        for role, peer in zip(("hz","hub"), peers):
            loaded = peer.ask({"op": "reader-load", "sources": sources[role]})
            need(loaded["loaded"] is True and SHA.fullmatch(loaded["runtimeSha256"]))
        committed = peers[0].ask({"op": "raw-receipt"})["receipt"]
        if committed is not None:
            need(action == "recover" and committed == receipt(approved, pin))
        fresh = stage(d, peers, doc, terminal, original, anchor, committed)
        opening = d.source_request({"scope": doc["scope"], "terminalSha256": anchor["terminalSha256"]},
            capture["pins"], [r["current"] for r in fresh], terminal)
        report = d.decode(terminal)
        opening.update(terminalState=report["status"]["state"], nativeResultSha256=d.digest(d.raw.canonical(report["result"])))
        native = stack.enter_context(d.endpoint("source", package, servers, deadline))
        opened = native.ask(opening)
        source = {key: opened[key] for key in ("native", "runtime")}
        need(all(source[key] == capture["source"][key] for key in source))
        proof = {**operator, "acknowledgementId": anchor["id"], "acknowledgementSha256": anchor["acknowledgementSha256"],
                 "inventorySha256": doc["pins"]["inventorySha256"], "terminalSha256": anchor["terminalSha256"],
                 "hzPin": fresh[0]["pin"], "hubPin": fresh[1]["pin"],
                 "nativeSha256": d.digest(d.raw.canonical(source)), "openedSha256": d.digest(d.raw.canonical(opened)),
                 "serversSha256": d.digest(d.raw.canonical(servers)), "toolRevision": package["revision"],
                 "dualReaderSha256": verified["dualReaderSha256"]}
        item = native.ask({"op": "raw-plan", "action": action, "inventory": verified["inventory"], "proof": proof,
                           "approved": pin, "confirmed": approved if committed else None})
        need(all(item[key] == value for key, value in proof.items()) and item["basis"] == BASIS
             and item["files"] == doc["verification"]["restoredFiles"]
             and item["links"] == doc["verification"]["verifiedLinks"])
        need(approved is None or (item == approved and d.digest(d.raw.canonical(item)) == pin))
        need(fresh == stage(d, peers, doc, terminal, original, anchor, committed))
        need(native.ask({"op": "check"}) == opened)
        if approved is not None and committed is None:
            apply(d, peers, native, item, pin, deadline)
        if committed is not None:
            need(peers[0].ask({"op": "raw-receipt"}) == {"receipt": committed})
        need(native.ask({"op": "finish"}) == {"released": True, "source": opened})
    return item, decoded(verified["inventory"])


def main(d, argv):
    parser = d.PrivateParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("action", choices=("preview", "apply", "recover"))
    for name in ("repository", "operation-dir", "servers", "terminal-report"):
        parser.add_argument("--" + name, type=Path, required=True)
    for name in ("tool-revision", "servers-sha256", "terminal-sha256", "acknowledgement-id",
                 "acknowledgement-sha256", "job", "operation-id", "actor", "reason"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--plan-sha256")
    args = parser.parse_args(argv)
    need(all(UUID.fullmatch(x) for x in (args.acknowledgement_id, args.job, args.operation_id))
         and all(SHA.fullmatch(x) for x in (args.servers_sha256, args.terminal_sha256, args.acknowledgement_sha256))
         and all(0 < len(x) <= 500 and x.strip() and x.isascii() and x.isprintable() for x in (args.actor, args.reason)))
    operator = {"job": args.job, "operationId": args.operation_id, "actor": args.actor, "reason": args.reason}
    anchor = {"id": args.acknowledgement_id, "acknowledgementSha256": args.acknowledgement_sha256,
              "terminalSha256": args.terminal_sha256}
    repository = args.repository.absolute()
    directory = args.operation_dir.absolute()
    servers = d.raw.parsed(d.read_private(args.servers, args.servers_sha256), args.servers_sha256)
    terminal = d.read_private(args.terminal_report, args.terminal_sha256, d.MAX_REPORT)
    approved = None
    if args.action == "preview":
        need(args.plan_sha256 is None)
        with d.raw.directory(directory.parent, private=True) as parent:
            os.mkdir(directory.name, mode=0o700, dir_fd=parent)
    else:
        need(SHA.fullmatch(args.plan_sha256 or ""))
        approved = d.raw.parsed(d.read_private(directory / "plan.json", args.plan_sha256), args.plan_sha256)
        need(all(approved[k] == v for k,v in operator.items()) and approved["basis"] == BASIS
             and approved["acknowledgementId"] == anchor["id"] and approved["acknowledgementSha256"] == anchor["acknowledgementSha256"])
    with d.raw.directory(directory, private=True):
        package = release_package(d, repository, args.tool_revision, servers)
        deadline = d.host.Deadline()
        with d.endpoint("owner-hub", package, servers, deadline) as peer:
            stored = peer.ask({"op": "ack-read", "id": anchor["id"], "acknowledgementSha256": anchor["acknowledgementSha256"]})
        doc = stored["anchors"]
        need(stored["id"] == anchor["id"] and stored["acknowledgementSha256"] == anchor["acknowledgementSha256"]
             and d.ack.sha_json(doc) == anchor["acknowledgementSha256"] and args.operation_id != doc["operator"]["operationId"])
        whole(d.decode(decoded(doc["scope"])), args.job)
        historical = doc["readers"]["historical"]
        versions = d.ack.versions_from_reader(historical)
        history, sources = d.ack.historical_package(d, repository, historical["revision"], versions, doc["pins"]["historicalPackageSha256"])
        need(d.ack.reader(history, versions) == historical)
        item, inventory = run(d, package, servers, history, sources, anchor, doc, terminal, operator,
                              args.action, approved, deadline)
        pin = d.digest(d.raw.canonical(item))
        if approved is None:
            need(d.write_private(directory / "inventory.json", inventory) == item["inventorySha256"])
            need(d.write_private(directory / "plan.json", d.raw.canonical(item)) == pin)
    print(json.dumps({**receipt(item, pin), "status": "preview" if approved is None else "confirmed",
                      "authorizesPublication": False, "authorizesReplay": False}, sort_keys=True))
    return 0


if __name__ == "__main__":
    try:
        driver = load(Path(__file__).with_name("raw_interrupted_operator.py"))
        raise SystemExit(main(driver, sys.argv[1:]))
    except Exception as error:
        # Never echo paths, SQL, proof contents, request bodies or provider text.
        if "driver" in globals() and isinstance(error, driver.OperatorFailure):
            print(json.dumps(error.frame(), sort_keys=True), file=sys.stderr)
        else:
            print("Raw release refused or incomplete. Preserve source, plan and journal.", file=sys.stderr)
        raise SystemExit(1) from None
