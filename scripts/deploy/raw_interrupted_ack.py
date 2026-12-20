"""Private raw-custody bridge. No IO starts on import; no HZ write or cleanup.

Historical source is read from the independently pinned Git object, never from
an archive, request-supplied filename or downloaded executable. Existing v2
capture objects remain unchanged. The Hub catalogue is metadata only.
"""
import ast
import base64
from contextlib import contextmanager, ExitStack
import hashlib
import json
import os
from pathlib import Path
import random
import re
import sys
import tarfile
import tempfile
import time
import types

PURPOSE = "raw-interrupted-hub-custody-ack-v1"
HISTORICAL_FILES = {"host": "scripts/deploy/hz-held-maintenance.py", "frames": "scripts/deploy/hz-held-node.mjs",
    "base": "scripts/deploy/backup-held-hz-evidence.py", "raw": "scripts/deploy/raw_interrupted_forensic.py",
    "source": "scripts/deploy/raw_interrupted_source.py", "owner": "scripts/deploy/raw-interrupted-owner.mjs",
    "driver": "scripts/deploy/raw_interrupted_operator.py"}
READER_FIELDS = "revision packageSha256 ownerSha256 rawSha256 baseSha256 hzNodeRevision hubNodeRevision hzEngineRevision hubEngineRevision"
PIN_FIELDS = ("scopeSha256 bindingSha256 inventorySha256 reviewSha256 captureSha256 cloudSha256 manualRestoreSha256 "
    "rawReceiptSha256 historicalCloudRuntimeSha256 terminalSha256 resultSha256 statusSha256 stopSha256 authorizationSha256 "
    "envelopeSha256 reportsSha256 pointsSha256 semanticOwnerSha256 hzSemanticSha256 hubSemanticSha256 historicalPackageSha256 historicalServersSha256").split()


def sha(body):
    return hashlib.sha256(body).hexdigest()


def historical_package(d, repository, revision, versions, expected=None):
    d.require(type(revision) is str and re.fullmatch(r"[a-f0-9]{40}", revision))
    repository = Path(repository).absolute()
    d.require(repository.resolve(strict=True) == repository)
    deadline = d.host.Deadline()
    def git(*args):
        return d.host.command(["git", "-C", str(repository), *args], deadline=deadline)
    d.require(git("rev-parse", "--show-toplevel").decode().strip() == str(repository))
    sources = {key: git("show", revision + ":" + path) for key, path in HISTORICAL_FILES.items()}
    tree = ast.parse(sources["driver"])
    literal = lambda name: ast.literal_eval(next(node.value for node in tree.body if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == name for target in node.targets)))
    # Pre-catalogue v2 captures pinned seven files. New captures also pin the
    # two acknowledgement helpers, even though neither is a historical codec.
    # Reconstruct the entire original package before comparing its digest.
    layout = literal("FILES")
    additions = {"ack": "scripts/deploy/raw_interrupted_ack.py", "ack_node": "scripts/deploy/raw-interrupted-ack.mjs"}
    d.require(layout in (HISTORICAL_FILES, HISTORICAL_FILES | additions) and tuple(literal("ENGINE")) == tuple(d.ENGINE))
    if layout != HISTORICAL_FILES:
        sources.update({key: git("show", revision + ":" + path) for key, path in additions.items()})
    d.require(literal("FORMAT") == d.FORMAT and literal("SUFFIX") == d.SUFFIX)
    runtimes, node_sources = {}, {}
    for role in ("hz", "hub"):
        node_revision, engine_revision = versions[role]["deploymentRevision"], versions[role]["engineRevision"]
        d.require(all(type(value) is str and re.fullmatch(r"[a-f0-9]{40}", value) for value in (node_revision, engine_revision)))
        paths = git("ls-tree", "-r", "--name-only", node_revision, "--", "packages/db/src", "packages/core/src", "packages/engine-client/src").decode().splitlines()
        paths = sorted({path for path in paths if path.endswith(".ts")} | {"pnpm-lock.yaml", "package.json",
            "apps/sweeper/package.json", "tsconfig.base.json", "apps/sweeper/tsconfig.json", "packages/db/package.json",
            "packages/core/package.json", "packages/engine-client/package.json"})
        bodies = {path: git("show", node_revision + ":" + path) for path in paths}
        node_sources[role] = {path: base64.b64encode(body).decode() for path, body in bodies.items()}
        runtimes[role] = {"nodeHashes": {path: sha(body) for path, body in bodies.items()},
            "engineHashes": {name: sha(git("show", engine_revision + ":src/airfoilfoam/" + name.replace(".", "/") + ".py")) for name in d.ENGINE}}
    package = {"revision": revision, "sources": {key: base64.b64encode(body).decode() for key, body in sources.items()},
        "hashes": {key: sha(body) for key, body in sources.items()}, "runtimes": runtimes}
    digest = sha(d.raw.canonical(package))
    d.require(expected is None or digest == expected)
    return package, node_sources


def reader(package, versions):
    return {"revision": package["revision"], "packageSha256": sha_json(package),
        **{key + "Sha256": package["hashes"][key] for key in ("owner", "raw", "base")},
        **{role + suffix: versions[role][field] for role in ("hz", "hub")
           for suffix, field in (("NodeRevision", "deploymentRevision"), ("EngineRevision", "engineRevision"))}}


def sha_json(value):
    return sha((json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False) + "\n").encode())


def history_codec(d, package):
    modules = {}
    for key in ("base", "raw"):
        body = base64.b64decode(package["sources"][key], validate=True)
        d.require(sha(body) == package["hashes"][key])
        module = types.ModuleType("_raw_ack_historical_" + key)
        module.__file__ = "<pinned raw custody historical " + key + ">"
        if key == "raw":
            module._pinned_raw_contract = modules["base"]
        sys.modules[module.__name__] = module
        exec(compile(body, module.__file__, "exec"), module.__dict__)
        modules[key] = module
    result = modules["raw"]
    d.require(result.FORMAT == d.raw.FORMAT and result.PREFIX == d.raw.PREFIX
        and result.GZIP_HEADER == d.raw.GZIP_HEADER and result.MAX_BYTES == d.raw.MAX_BYTES
        and result.SCOPE == d.raw.SCOPE and result.INVENTORY == d.raw.INVENTORY)
    return result


def context_from_operation(d, directory, pins, history):
    directory = Path(directory)
    d.require(type(pins["manualRestoreFile"]) is str and re.fullmatch(r"restore-[a-f0-9]{32}\.json", pins["manualRestoreFile"]))
    values = {}
    for name, field in (("review", "reviewSha256"), ("capture", "captureSha256"), ("cloud", "cloudSha256")):
        values[name] = d.raw.parsed(d.read_private(directory / (name + ".json"), pins[field]), pins[field])
    # The manually completed legacy restore is provenance, not sufficient
    # authority. Every acknowledgement repeats provider reads and both codecs.
    restore = d.raw.parsed(d.read_private(directory / pins["manualRestoreFile"], pins["manualRestoreSha256"]), pins["manualRestoreSha256"])
    review, capture, cloud = (values[key] for key in ("review", "capture", "cloud"))
    d.require(review["kind"] == "reviewed-raw-scope-v2" and capture["kind"] == "sealed-raw-capture-v2"
        and cloud["kind"] == "private-raw-cloud-v2" and restore["kind"] == "private-raw-restored-v2")
    d.require(capture["reviewSha256"] == pins["reviewSha256"] == cloud["reviewSha256"]
        and capture["packageSha256"] == review["packageSha256"] == sha_json(history)
        and cloud["captureSha256"] == restore["captureSha256"] == pins["captureSha256"]
        and restore["cloudSha256"] == pins["cloudSha256"] and restore["verified"] == cloud_receipt(d, cloud)["verification"])
    d.require(capture["ownerBefore"] == capture["ownerAfter"] == review["owners"]
        and capture["source"] == review["source"] and capture["pins"] == review["pins"])
    for value in (capture, cloud, restore):
        d.require(value["authorizesRegistration"] is False and value["authorizesCleanup"] is False)
    scope_bytes = base64.b64decode(review["scope"], validate=True)
    scope = d.raw.scope_input(scope_bytes, review["pins"])
    d.require(sha_json(history["runtimes"]["hz"]["engineHashes"]) == scope["binding"]["engineSourceSha256"]
        == capture["source"]["runtime"]["sourceSha256"])
    inventory = base64.b64decode(review["inventory"], validate=True)
    d.raw.inventory_input(inventory, review["inventorySha256"], scope, review["pins"]["scopeSha256"])
    d.raw.envelope_proof(capture["envelope"], scope_bytes, inventory, review["pins"], review["inventorySha256"])
    d.require(capture["envelope"] == {key: value for key, value in cloud_receipt(d, cloud)["verification"].items()
        if key not in {"restoredFiles", "verifiedLinks"}})
    return {**values, "manualRestoreSha256": pins["manualRestoreSha256"]}


def cloud_receipt(d, cloud):
    body = base64.b64decode(cloud["rawReceipt"], validate=True)
    return d.raw.parsed(body, cloud["rawReceiptSha256"])


def bootstrap_inventory(d, archive, scope_bytes, pins, inventory_sha, verification, work):
    """Recover metadata only AFTER authenticating the entire bounded stream.

    This is not extraction or trust discovery: independent DB/approved pins
    authenticate lengths and both hashes before scope or inventory is parsed.
    """
    d.raw.base._digest(verification["streamSha256"])
    d.require(type(verification["streamBytes"]) is int and 0 < verification["streamBytes"] <= d.raw.MAX_STREAM)
    tar_path = work / "verified-metadata.tar"
    with d.raw.directory(Path(archive).parent, private=True) as parent, d.raw.base._regular(parent, Path(archive).name, verification["envelopeBytes"]) as (fd, before):
        d.require(d.raw.base._file_digests(fd, verification["envelopeBytes"])[:2]
            == (verification["envelopeBytes"], verification["envelopeSha256"]))
        with tar_path.open("xb") as output:
            os.fchmod(output.fileno(), 0o400)
            d.raw._inflate_verified(fd, output, stream_sha256=verification["streamSha256"], stream_bytes=verification["streamBytes"])
        d.require(d.raw.base._identity(before) == d.raw.base._identity(os.fstat(fd)))
    with d.raw.directory(work, private=True) as unpacked, d.raw.base._regular(unpacked, tar_path.name, verification["streamBytes"]) as (tar_fd, tar_before):
        d.require(d.raw.base._file_digests(tar_fd, verification["streamBytes"])[:2]
            == (verification["streamBytes"], verification["streamSha256"]))
        os.lseek(tar_fd, 0, os.SEEK_SET)
        with os.fdopen(os.dup(tar_fd), "rb") as source, tarfile.open(fileobj=source, mode="r:") as tar:
            result = []
            for expected, pin in ((d.raw.SCOPE, pins["scopeSha256"]), (d.raw.INVENTORY, inventory_sha)):
                member = tar.next()
                d.require(member is not None and member.name == expected and member.type == tarfile.REGTYPE
                    and not member.pax_headers and 0 < member.size <= d.raw.MAX_JSON)
                body = tar.extractfile(member).read(member.size + 1)
                d.require(len(body) == member.size and sha(body) == pin)
                result.append(body)
        d.require(d.raw.base._identity(tar_before) == d.raw.base._identity(os.fstat(tar_fd)))
    d.require(result[0] == scope_bytes)
    scope = d.raw.scope_input(scope_bytes, pins)
    d.raw.inventory_input(result[1], inventory_sha, scope, pins["scopeSha256"])
    d.require(d.raw.stream_size(scope_bytes, result[1]) == verification["streamBytes"])
    return result[1]


def verify_objects(d, request, package, server, work, destination=None):
    """Read three exact generations once; run BOTH pinned codec implementations.

    No GCS write, HZ access, DB lock or native source operation occurs here.
    """
    historical = history_codec(d, package["history"])
    if request["op"] == "ack-verify":
        context = request["context"]
        review, cloud = context["review"], context["cloud"]
        receipt = cloud_receipt(d, cloud)
        scope_bytes = base64.b64decode(review["scope"], validate=True)
        pins, inventory_sha = review["pins"], review["inventorySha256"]
        capture_sha, review_sha = cloud["captureSha256"], cloud["reviewSha256"]
        objects = {"archive": receipt["object"], "proof": receipt["proofObject"], "capture": cloud["captureObject"]}
        verification = receipt["verification"]
    else:
        doc = request["anchors"]
        scope_bytes = base64.b64decode(doc["scope"], validate=True)
        pins = {key: doc["pins"][key] for key in ("scopeSha256", "bindingSha256")}
        inventory_sha, capture_sha, review_sha = (doc["pins"][key] for key in ("inventorySha256", "captureSha256", "reviewSha256"))
        objects = doc["objects"]
        verification = {**{key: value for key, value in doc["verification"].items() if key != "dualReaderSha256"},
            "scopeSha256": pins["scopeSha256"], "inventorySha256": inventory_sha,
            "authorizesRegistration": False, "authorizesCleanup": False}
    scope = d.raw.scope_input(scope_bytes, pins)
    historical.scope_input(scope_bytes, pins)
    if request["op"] == "ack-verify":
        # The pinned review already supplies the exact inventory. Authenticate
        # it here on Hub before deriving any stream bounds from its file sizes.
        inventory = base64.b64decode(review["inventory"], validate=True)
        d.raw.inventory_input(inventory, inventory_sha, scope, pins["scopeSha256"])
        d.require(type(verification["streamBytes"]) is int and 0 < verification["streamBytes"] <= d.raw.MAX_STREAM)
        for codec in (historical, d.raw):
            codec.envelope_proof(context["capture"]["envelope"], scope_bytes, inventory, pins, inventory_sha)
    d.require(sha_json(package["history"]) == (request["context"]["capture"]["packageSha256"]
        if request["op"] == "ack-verify" else request["anchors"]["pins"]["historicalPackageSha256"]))
    metadata = d.raw.cloud_metadata(pins, inventory_sha, verification)
    checks = []
    with d.cloud_binding(server, work) as store:
        for name, suffix in (("capture", ".capture.json"), ("proof", ".json"), ("archive", ".tar.gz")):
            ref = objects[name]
            d.require(ref["bucket"] == server["bucket"] and ref["key"]
                == f'{d.raw.PREFIX}/{pins["scopeSha256"]}/{ref["sha256"]}{suffix}')
            blob, etag = d.raw.fresh_download(store, ref, metadata, work / name)
            checks.append((blob, ref, etag))
        capture = d.raw.parsed((work / "capture").read_bytes(), capture_sha)
        proof = d.raw.parsed((work / "proof").read_bytes(), objects["proof"]["sha256"])
        d.require(capture["kind"] == "sealed-raw-capture-v2" and capture["reviewSha256"] == review_sha
            and capture["pins"] == pins and capture["packageSha256"] == sha_json(package["history"])
            and capture["ownerBefore"] == capture["ownerAfter"]
            and capture["authorizesRegistration"] is False and capture["authorizesCleanup"] is False)
        d.require(proof["object"] == objects["archive"] and proof["pins"] == pins
            and proof["inventorySha256"] == inventory_sha and proof["verification"] == verification
            and proof["schemaVersion"] == 2 and proof["purpose"] == d.raw.PURPOSE
            and proof["authorizesRegistration"] is False and proof["authorizesCleanup"] is False)
        d.require(capture["envelope"] == {key: value for key, value in verification.items() if key not in {"restoredFiles", "verifiedLinks"}})
        if request["op"] == "ack-verify":
            d.require(capture == request["context"]["capture"] and proof == {key: value for key, value in receipt.items() if key != "proofObject"})
        else:
            # A registered restore has only the inventory hash. Recover the
            # original metadata from a separately authenticated full stream.
            inventory = bootstrap_inventory(d, work / "archive", scope_bytes, pins, inventory_sha, verification, work)
        parameters = {"envelope_sha256": verification["envelopeSha256"], "envelope_bytes": verification["envelopeBytes"],
            "stream_sha256": verification["streamSha256"], "stream_bytes": verification["streamBytes"]}
        @contextmanager
        def authority(value):
            d.require(d.raw.canonical(value) == scope_bytes)
            yield lambda: d.raw.canonical(value) == scope_bytes
            d.require(d.raw.canonical(value) == scope_bytes)
        results = []
        for name, codec in (("historical", historical), ("current", d.raw)):
            target = destination if name == "current" and destination is not None else work / (name + "-restore")
            result = codec.restore(work / "archive", scope_bytes, inventory, target, pins=pins,
                inventory_sha256=inventory_sha, authority=authority, **parameters)
            d.require(result == verification)
            if package.get("release"):
                d.require(request["op"] == "ack-restore" and destination is None)
                d.M["release"].restored_census(d, target, scope_bytes, inventory)
            if request["op"] == "ack-verify":
                # Each restore has authenticated the full TAR and read back
                # every member. Compare the two metadata members byte for byte
                # with the review without inflating a third copy of the TAR.
                with d.raw.directory(target, private=True) as root:
                    for member, expected in ((d.raw.SCOPE, scope_bytes), (d.raw.INVENTORY, inventory)):
                        with d.raw.base._regular(root, member, len(expected)) as (fd, before):
                            d.require(d.raw.base._read(fd, len(expected)) == expected)
                            d.require(d.raw.base._identity(before) == d.raw.base._identity(os.fstat(fd)))
            results.append({"reader": name, "rawSha256": package["history"]["hashes"]["raw"] if name == "historical" else package["hashes"]["raw"],
                "verificationSha256": sha_json(result)})
        for blob, ref, etag in checks:
            d.raw.check_blob(store, blob, ref, metadata, etag)
    return {**({"inventory": base64.b64encode(inventory).decode()} if package.get("release") else {}),
        "scope": base64.b64encode(scope_bytes).decode(), "binding": base64.b64encode(d.raw.canonical(scope["binding"])).decode(),
        "inventorySha256": inventory_sha, "capture": capture, "objects": objects, "verification": verification,
        "rawReceiptSha256": sha_json({**proof, "proofObject": objects["proof"]}), "dualReaderSha256": sha_json(results)}


def cloud_execute(d, boot, request, runtime):
    d.require(request["op"] in {"ack-verify", "ack-restore"} and boot["package"].get("history"))
    d.HUB_PRIVATE.mkdir(mode=0o700, exist_ok=True)
    destination = None
    with d.raw.directory(d.HUB_PRIVATE, private=True):
        if request["op"] == "ack-restore":
            d.require(sha_json(request["anchors"]) == request["acknowledgementSha256"])
            if not boot["package"].get("release"):
                destination = d.HUB_PRIVATE / ("registered-restore-" + os.urandom(16).hex())
        with tempfile.TemporaryDirectory(prefix="ack-verification-", dir=d.HUB_PRIVATE) as temporary:
            work = Path(temporary)
            result = verify_objects(d, request, boot["package"], boot["servers"]["hub"], work, destination)
    runtime_sha = sha_json(runtime)
    result["dualReaderSha256"] = sha_json({"codecs": result["dualReaderSha256"], "runtimeSha256": runtime_sha,
        "packageSha256": sha_json({key: value for key, value in boot["package"].items() if key not in {"custody", "history"}})})
    return {"kind": "raw-ack-verified-v1", **result, "runtimeSha256": runtime_sha,
        **({"restoreDirectory": str(destination)} if destination is not None else {}),
        "authorizesCleanup": False, "authorizesPublication": False, "authorizesReplay": False}


def versions_from_reader(value):
    return {role: {"deploymentRevision": value[role + "NodeRevision"], "engineRevision": value[role + "EngineRevision"]}
        for role in ("hz", "hub")}


def owner_request(d, context, terminal, hub):
    review = context["review"]
    d.require(sha(terminal) == review["terminalSha256"])
    return {"scope": review["scope"], "scopeSha256": review["pins"]["scopeSha256"],
        "terminal": base64.b64encode(terminal).decode(), "terminalSha256": sha(terminal), "hubInstanceId": hub}


def inspect_pair(d, peers, request, captured):
    d.require(type(captured) is list and len(captured) == len(peers) == 2)
    pairs = [peer.ask({"op": "inspect-both", **request, "capturedOwner": original})
        for peer, original in zip(peers, captured)]
    groups = {name: [pair[name] for pair in pairs] for name in ("historical", "current")}
    pins = {"scopeSha256": request["scopeSha256"]}
    for pair in groups.values():
        d.compare_owners(*pair, pins)
    return groups


@contextmanager
def native_review(d, package, servers, context, opening, expected=None, deadline=None):
    review = context["review"]
    deadline = deadline or d.host.Deadline()
    with d.endpoint("source", package, servers, deadline) as source:
        opened = source.ask(opening)
        # A Node-only deployment may change deployment/reader fingerprints.
        # Native namespace, records, source bytes and installed engine remain exact.
        d.require(opened["native"] == context["capture"]["source"]["native"])
        d.require(opened["runtime"] == context["capture"]["source"]["runtime"])
        d.require(expected is None or opened == expected)
        inventory = source.ask({"op": "inventory"})
        d.require(inventory["inventorySha256"] == review["inventorySha256"]
            and inventory["inventory"] == review["inventory"])
        yield opened
        with d.phase("source-check", "integrity", deadline):
            d.require(source.ask({"op": "check"}) == opened)
        with d.phase("source-finalize", "ack-release-unconfirmed", deadline):
            finished = source.ask({"op": "finish"})
            d.require(finished == {"released": True, "source": opened} and finished["released"] is True)


def document(d, context, verified, groups, bridge, current_reader, historical_reader, operator):
    review, capture, cloud = (context[key] for key in ("review", "capture", "cloud"))
    d.require(verified["kind"] == "raw-ack-verified-v1" and verified["capture"] == capture)
    original = capture["ownerBefore"][0]
    pins = {**review["pins"], "inventorySha256": review["inventorySha256"], "reviewSha256": capture["reviewSha256"],
        "captureSha256": cloud["captureSha256"], "cloudSha256": sha_json(cloud),
        "manualRestoreSha256": context["manualRestoreSha256"], "rawReceiptSha256": verified["rawReceiptSha256"],
        "historicalCloudRuntimeSha256": sha_json(cloud["runtime"]), "terminalSha256": review["terminalSha256"],
        "authorizationSha256": original["authorizationSha256"], "envelopeSha256": original["envelopeSha256"],
        "reportsSha256": original["reportsSha256"], "historicalPackageSha256": historical_reader["packageSha256"],
        "historicalServersSha256": review["serversSha256"], **bridge}
    d.require(set(pins) == set(PIN_FIELDS) and verified["rawReceiptSha256"] == cloud["rawReceiptSha256"])
    owners = {name: {owner["role"]: {key: owner[key] for key in ("ownerSha256", "nodeRuntimeSha256")}
        for owner in pair} for name, pair in {"captured": capture["ownerBefore"], **groups}.items()}
    v = verified["verification"]
    return {"schemaVersion": 1, "purpose": PURPOSE, "hubInstanceId": original["hubInstanceId"],
        "scope": verified["scope"], "binding": verified["binding"], "pins": pins, "objects": verified["objects"],
        "verification": {**{key: v[key] for key in ("envelopeFormat", "envelopeSha256", "envelopeBytes", "streamSha256", "streamBytes", "restoredFiles", "verifiedLinks")},
            "dualReaderSha256": verified["dualReaderSha256"]},
        "readers": {"historical": historical_reader, "current": current_reader}, "owners": owners,
        "operator": operator, "authorizesCleanup": False, "authorizesPublication": False, "authorizesReplay": False}


def retry_pause(deadline):
    # Interruptible by controller cancellation, never extends the original budget.
    until = time.monotonic() + random.SystemRandom().uniform(0.1, 0.35)
    while (remaining := until - time.monotonic()) > 0:
        time.sleep(min(0.05, remaining, deadline.remaining()))
    deadline.remaining()


def acknowledgement_flow(d, current_package, servers, history, node_sources, context, terminal, operator, reviewed=None):
    package = {**current_package, "custody": True, "history": history}
    req = owner_request(d, context, terminal, servers["hub"]["instanceId"])
    # One original absolute deadline, including verification and every retry.
    deadline = d.host.Deadline()
    with ExitStack() as stack:
        peers = [stack.enter_context(d.endpoint("owner-" + role, package, servers, deadline)) for role in ("hz", "hub")]
        for role, peer in zip(("hz", "hub"), peers):
            with d.phase("historical-reader", "integrity"):
                loaded = peer.ask({"op": "reader-load", "sources": node_sources[role]})
                d.require(loaded["loaded"] is True and re.fullmatch(r"[a-f0-9]{64}", loaded["runtimeSha256"]))
        before = inspect_pair(d, peers, req, context["capture"]["ownerBefore"])
        opening = d.source_request(req, context["review"]["pins"], before["current"], terminal)
        with native_review(d, package, servers, context, opening, deadline=deadline) as source:
            initial_source = source
        # All HZ native/deployment locks above are RELEASED during bulk GCS IO.
        with d.endpoint("cloud", package, servers, deadline) as cloud:
            verified = cloud.ask({"op": "ack-verify", "scope": req["scope"], "scopeSha256": req["scopeSha256"], "context": context})
        for attempt in range(5):
            with d.phase("hub-ack", "deadline", deadline):
                deadline.remaining()
            after = inspect_pair(d, peers, req, verified["capture"]["ownerBefore"])
            d.require(after == before)
            message = {"op": "owner-bridge", "groups": {"captured": verified["capture"]["ownerBefore"], **after},
                "terminal": req["terminal"], "terminalSha256": req["terminalSha256"]}
            if reviewed is not None:
                message["acknowledgementSha256"] = reviewed["acknowledgementSha256"]
            response = peers[1].ask(message)  # Bulk transfer BEFORE native/HZ owner locks.
            handle = None
            if reviewed is not None:
                d.require(type(response) is dict and set(response) == {"bridge", "terminalStage"}
                    and type(response["terminalStage"]) is str and re.fullmatch(r"[a-f0-9]{64}", response["terminalStage"]))
                bridge, handle = response["bridge"], response["terminalStage"]
            else:
                bridge = response
            doc = document(d, context, verified, after, bridge, reader(current_package, servers),
                reader(history, context["historicalVersions"]), operator)
            pin = sha_json(doc)
            if reviewed is not None:
                d.require(reviewed["kind"] == "raw-ack-review-v1" and reviewed["anchors"] == doc
                    and reviewed["acknowledgementSha256"] == pin)
            retry = False
            with native_review(d, package, servers, context, opening, initial_source, deadline):
                if reviewed is None:
                    return {"kind": "raw-ack-review-v1", "anchors": doc, "acknowledgementSha256": pin,
                        "authorizesCleanup": False, "authorizesPublication": False, "authorizesReplay": False}
                with d.phase("hub-ack", "not-eligible"):
                    locked = peers[0].ask({"op": "lock", **req, "expected": after["current"][0]})
                    try:
                        d.require(locked == after["current"][0])
                        result = peers[1].ask({"op": "ack-register", "anchors": doc,
                            "acknowledgementSha256": pin, "terminalStage": handle})
                        d.require(type(result) is dict)
                        if result.get("kind") == "raw-ack-nowait-rolled-back-v1":
                            d.require(set(result) == {"kind", "acknowledgementSha256", "terminalStageSha256"}
                                and result["acknowledgementSha256"] == pin and result["terminalStageSha256"] == sha(handle.encode()))
                            retry = True
                        else:
                            d.require(set(result) == {"id", "acknowledgementSha256", "anchors"}
                                and type(result["id"]) is str and re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", result["id"])
                                and result["acknowledgementSha256"] == pin and result["anchors"] == doc)
                    finally:
                        with d.phase("owner-recheck", "ack-release-unconfirmed", deadline):
                            release = peers[0].ask({"op": "release"})
                            d.require(release == {"released": True} and release["released"] is True)
            # Normal exit above positively checked and released native locks too.
            if not retry:
                return {"kind": "raw-hub-acknowledgement-v1", **result,
                    "authorizesCleanup": False, "authorizesPublication": False, "authorizesReplay": False}
            if attempt == 4:
                raise d.OperatorFailure("hub-ack", "ack-nowait-exhausted")
            with d.phase("hub-ack", "deadline", deadline):
                retry_pause(deadline)


def main(d, argv):
    parser = d.PrivateParser(description=__doc__)
    parser.add_argument("action", choices=("ack-review", "acknowledge", "restore-acknowledgement"))
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--tool-revision", required=True)
    parser.add_argument("--servers", type=Path, required=True)
    parser.add_argument("--servers-sha256", required=True)
    parser.add_argument("--operation-dir", type=Path, required=True)
    for name in ("historical-tool-revision", "historical-servers", "historical-servers-sha256", "capture-operation-dir",
                 "review-sha256", "capture-sha256", "cloud-sha256", "manual-restore-file", "manual-restore-sha256",
                 "terminal-report", "terminal-sha256", "operation-id", "actor", "reason", "ack-review-sha256",
                 "acknowledgement-id", "acknowledgement-sha256"):
        parser.add_argument("--" + name)
    args = parser.parse_args(argv)
    servers = d.raw.parsed(d.read_private(args.servers, args.servers_sha256), args.servers_sha256)
    current_package = d.source_package(args.repository, args.tool_revision, servers)
    directory = args.operation_dir.absolute()
    if args.action in {"ack-review", "restore-acknowledgement"}:
        with d.raw.directory(directory.parent, private=True) as parent:
            os.mkdir(directory.name, 0o700, dir_fd=parent)
    with d.raw.directory(directory, private=True):
        if args.action == "restore-acknowledgement":
            with d.endpoint("owner-hub", {**current_package, "custody": True}, servers, d.host.Deadline()) as peer:
                stored = peer.ask({"op": "ack-read", "id": args.acknowledgement_id, "acknowledgementSha256": args.acknowledgement_sha256})
            doc = stored["anchors"]
            d.require(sha_json(doc) == args.acknowledgement_sha256 and stored["id"] == args.acknowledgement_id)
            scope = d.raw.scope_input(base64.b64decode(doc["scope"], validate=True),
                {key: doc["pins"][key] for key in ("scopeSha256", "bindingSha256")})
            d.validate_servers(servers, scope)
            d.require(doc["hubInstanceId"] == servers["hub"]["instanceId"] and doc["objects"]["archive"]["bucket"] == servers["hub"]["bucket"])
            history, _ = historical_package(d, args.repository, doc["readers"]["historical"]["revision"],
                versions_from_reader(doc["readers"]["historical"]), doc["pins"]["historicalPackageSha256"])
            d.require(reader(history, versions_from_reader(doc["readers"]["historical"])) == doc["readers"]["historical"])
            with d.endpoint("cloud", {**current_package, "custody": True, "history": history}, servers, d.host.Deadline()) as peer:
                result = peer.ask({"op": "ack-restore", "id": stored["id"], "acknowledgementSha256": args.acknowledgement_sha256,
                    "anchors": doc, "scope": doc["scope"], "scopeSha256": doc["pins"]["scopeSha256"]})
            name = "registered-restore-" + os.urandom(16).hex() + ".json"
        else:
            with d.phase("historical-reader", "integrity"):
                old_servers_raw = d.read_private(args.historical_servers, args.historical_servers_sha256)
                old_servers = d.raw.parsed(old_servers_raw, args.historical_servers_sha256)
                history, node_sources = historical_package(d, args.repository, args.historical_tool_revision, old_servers)
                context = context_from_operation(d, args.capture_operation_dir,
                    {"reviewSha256": args.review_sha256, "captureSha256": args.capture_sha256, "cloudSha256": args.cloud_sha256,
                     "manualRestoreFile": args.manual_restore_file, "manualRestoreSha256": args.manual_restore_sha256}, history)
                context["historicalVersions"] = {role: {field: old_servers[role][field] for field in ("deploymentRevision", "engineRevision")} for role in ("hz", "hub")}
                d.require(context["review"]["serversSha256"] == args.historical_servers_sha256)
                scope = d.raw.scope_input(base64.b64decode(context["review"]["scope"], validate=True), context["review"]["pins"])
                d.validate_servers(old_servers, scope)
                d.validate_servers(servers, scope)
                for role in ("hz", "hub"):
                    d.require({key: value for key, value in old_servers[role].items() if key not in {"deploymentRevision", "engineRevision"}}
                        == {key: value for key, value in servers[role].items() if key not in {"deploymentRevision", "engineRevision"}})
            terminal = d.read_private(args.terminal_report, args.terminal_sha256, d.MAX_REPORT)
            d.require(re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", args.operation_id or ""))
            d.require(all(type(value) is str and 0 < len(value) <= 500 and value.strip()
                and all(32 <= ord(char) <= 126 for char in value) for value in (args.actor, args.reason)))
            reviewed = None
            if args.action == "acknowledge":
                reviewed = d.raw.parsed(d.read_private(directory / "ack-review.json", args.ack_review_sha256), args.ack_review_sha256)
                d.require(reviewed["acknowledgementSha256"] == args.acknowledgement_sha256)
            result = acknowledgement_flow(d, current_package, servers, history, node_sources, context, terminal,
                {"operationId": args.operation_id, "actor": args.actor, "reason": args.reason}, reviewed)
            name = "ack-review.json" if reviewed is None else "acknowledgement.json"
        body = d.raw.canonical(result)
        target = directory / name
        if target.exists():
            d.require(d.read_private(target, sha(body)) == body)
            pin = sha(body)
        else:
            pin = d.write_private(target, body)
    print(json.dumps({"receipt": name, "sha256": pin, "authorizesCleanup": False, "authorizesPublication": False, "authorizesReplay": False}, sort_keys=True))
    return 0
