"""Read-only native capture guard, loaded from the reviewed in-memory bundle.

No mkdir, write, create, unlink, cancel, stop or result mutation is permitted on
this side. The host adapter holds the existing shared deployment lock; this
guard holds only existing locks for the selected, already closed job.
"""
from contextlib import contextmanager, ExitStack
from datetime import datetime, timedelta, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat


STALL = "stalled in postprocessing — no progress for 20m"
PARTIAL = re.compile(r"\.engine_evidence\.tar\.zst\.[a-f0-9]{12}4[a-f0-9]{3}[89ab][a-f0-9]{15}\.tmp")


def watchdog_pin(raw, status, result):
    """Compare native lifecycle fields with the exact report both owners validated.

    The status API overlays solver budget telemetry from runtime.json. Only
    lifecycle/worker fields originate verbatim from the two frozen records.
    """
    if type(status) is not dict or status.get("message") != STALL or type(result) is not dict:
        return None
    fields = ("job_id", "state", "message", "engine")
    return raw.sha(raw.canonical({
        "status": {key: status.get(key) for key in fields + ("phase", "total_cases", "completed_cases",
            "active_pids", "started_at", "phase_started_at", "updated_at", "last_progress_at")},
        "result": {key: result.get(key) for key in fields + ("polars",)},
    }))


def watchdog_records(raw, scope, status, progress, result, stop, signed_pin):
    b = scope["binding"]
    raw.require(scope["selection"]["kind"] == "whole-unreported-job" and len(b["units"]) == 1
                and b["completedCases"] == 0 and stop["fence"] == "terminal_result"
                and type(stop.get("version")) is int and stop["version"] == 1
                and type(signed_pin) is str and signed_pin == watchdog_pin(raw, status, result)
                and status["state"] == status["phase"] == result["state"] == "failed"
                and status["message"] == result["message"] == STALL
                and type(status["total_cases"]) is int and status["total_cases"] == 1
                and type(status["completed_cases"]) is int and status["active_pids"] == []
                and type(status["engine"]) is dict and status["engine"] == result["engine"]
                and result["polars"] == [] and type(progress["process_count"]) is int
                and progress["processes"] == [], "watchdog terminal differs")

    def instant(value):
        raw.require(type(value) is str and re.fullmatch(
            r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:Z|\+00:00)", value), "invalid watchdog timestamp")
        return datetime.fromisoformat(value.replace("Z", "+00:00"))

    # The heartbeat writes runtime.json immediately before the stall check.
    # The phase transition to failed then updates last_progress_at and the
    # child exits via os._exit without a final failed heartbeat.
    started = instant(status["started_at"])
    phase = instant(status["phase_started_at"])
    last = instant(progress["last_progress_at"])
    beat = instant(progress["heartbeat_at"])
    failed = instant(status["updated_at"])
    stopped = instant(stop["observed_at"])
    raw.require(started <= phase <= last <= beat <= failed <= stopped <= datetime.now(timezone.utc)
                and instant(status["last_progress_at"]) == failed
                and failed - last >= timedelta(minutes=20)
                and failed - beat < timedelta(minutes=1), "watchdog chronology differs")
    pid = progress["worker_pid"]
    raw.require(type(pid) is int and pid > 1, "invalid watchdog producer")
    return pid


def interrupted_frame(raw, fd, row):
    """Prove premature EOF without extracting or interpreting a TAR member."""
    import zstandard
    with raw.opened(fd, row["path"]) as (blob, st), os.fdopen(os.dup(blob), "rb") as source:
        raw.require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_size == row["byteSize"],
                    "compressor output changed")
        header = source.read(18)
        raw.require(header.startswith(b"\x28\xb5\x2f\xfd")
                    and zstandard.get_frame_parameters(header).window_size <= 64 * 1024**2,
                    "invalid compressor header")
        source.seek(0)
        decoder = zstandard.ZstdDecompressor().decompressobj()
        digest, decoded = hashlib.sha256(), 0
        # Bound each decode even for a run of 128 KiB repeated-byte blocks.
        while block := source.read(512):
            digest.update(block)
            decoded += len(decoder.decompress(block))
            raw.require(decoded <= raw.MAX_STREAM and not decoder.eof and not decoder.unused_data,
                        "complete or oversized compressor output")
        raw.require(decoded > 0 and digest.hexdigest() == row["sha256"], "interrupted compressor bytes differ")


def watchdog_inventory(raw, fd, scope, request, status, rows):
    """Match the sidecar to the complete locked inventory, including frames.

    A partial compressor output is an opaque original. Never decode it as an
    archive, infer a missing member from it, or use it for publication.
    """
    b = scope["binding"]
    chord, speed = request["chord_lengths"][0], request["speeds"][0]
    alpha = b["units"][0]["alpha"]
    slug = f"c{chord:g}_u{speed:g}".replace("-", "m").replace(".", "p")
    case = "cases/" + slug
    prefix = case + "/a0/evidence/"
    path = "/data/airfoilfoam/jobs/" + b["engineJobId"] + "/" + case
    files, partials = {}, []
    for row in rows:
        name = row["path"]
        if name.startswith("cases/"):
            raw.require(name == case or name.startswith(case + "/"), "foreign watchdog case")
            child = name[len(case) + 1:].split("/", 1)[0]
            raw.require(not re.fullmatch(r"(?:transient_)?a\d+", child) or child in ("a0", "transient_a0"),
                        "foreign watchdog angle")
        leaf = name.rsplit("/", 1)[-1]
        raw.require(leaf not in ("engine_evidence.tar.zst", "engine_evidence.tar.gz", "openfoam_evidence.tar.gz")
                    and (leaf != "evidence_manifest.json" or name == prefix + leaf)
                    and (leaf != "evidence" or name + "/" == prefix), "unexpected watchdog evidence")
        if leaf.startswith(".engine_evidence."):
            raw.require(PARTIAL.fullmatch(leaf) and name == prefix + leaf and row["kind"] == "file"
                        and row["byteSize"] > 4, "foreign compressor output")
            partials.append(row)
        elif name.startswith(prefix) and row["kind"] != "directory":
            raw.require(row["kind"] == "file", "linked watchdog evidence")
            files[name[len(prefix):]] = row
    raw.require(len(partials) == 1 and "evidence_manifest.json" in files, "incomplete watchdog package")
    manifest = files.pop("evidence_manifest.json")
    with raw.opened(fd, manifest["path"]) as (source, st):
        raw.require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1
                    and 0 < st.st_size == manifest["byteSize"] <= raw.MAX_JSON, "invalid watchdog sidecar")
        with os.fdopen(os.dup(source), "rb") as stream:
            body = stream.read(st.st_size + 1)
        raw.require(len(body) == st.st_size and raw.sha(body) == manifest["sha256"], "watchdog sidecar changed")
    data = json.loads(body, object_pairs_hook=raw.base._unique_pairs)
    raw.require(type(data["schemaVersion"]) is int and data["schemaVersion"] == 2
                and data["casePath"] == path and data["postPath"] == path + "/transient_a0"
                and data["methodKey"] == "openfoam.urans" and data["unsteady"] is True
                and data["engine"] == status["engine"] and data["bundleExcludes"] == ["frames"]
                and request["aoa"]["angles"] == [alpha]
                and all(type(data[key]) in (int, float) and data[key] == expected
                        for key, expected in (("chordM", chord), ("speedMps", speed), ("aoaDeg", alpha)))
                and type(data["files"]) is list and len(data["files"]) == len(files)
                and all(any(name.startswith(root) and row["byteSize"] for name, row in files.items())
                        for root in ("openfoam/", "time_directories/")),
                "watchdog evidence identity differs")
    for member in data["files"]:
        raw.base._keys(member, "path role byteSize sha256")
        name = member["path"]
        raw.require(name in files and name.split("/", 1)[0] in ("openfoam", "time_directories", "VTK", "frames")
                    and type(member["byteSize"]) is int and member["byteSize"] == files[name]["byteSize"]
                    and member["sha256"] == files[name]["sha256"], "watchdog member differs")
        del files[name]
    raw.require(not files, "undeclared watchdog evidence")
    interrupted_frame(raw, fd, partials[0])


def native_runtime():
    from airfoilfoam.config import get_settings
    from airfoilfoam.storage import JobStore
    from airfoilfoam.models import PolarRequest
    from airfoilfoam.execution_stop import _namespace_identity
    settings = get_settings()
    return settings, JobStore(settings), PolarRequest, _namespace_identity


def mount_id(fd):
    rows = [line.split(":", 1)[1].strip() for line in Path(f"/proc/self/fdinfo/{fd}").read_text().splitlines()
            if line.startswith("mnt_id:")]
    if len(rows) != 1 or not rows[0].isdigit():
        raise ValueError("native mount identity unavailable")
    return rows[0]


def reject_mounts(data_root, job_root):
    # st_dev alone does not detect same-filesystem bind mounts.
    escapes = {"040": " ", "011": "\t", "012": "\n", "134": chr(92)}
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        left, separator, _ = line.partition(" - ")
        fields = left.split()
        if not separator or len(fields) < 6:
            raise ValueError("native mount inventory unavailable")
        path = Path(re.sub(r"\\(040|011|012|134)", lambda m: escapes[m[1]], fields[4]))
        if path.is_relative_to(job_root) or (path != data_root and path.is_relative_to(data_root) and job_root.is_relative_to(path)):
            raise ValueError("mounted native source")


def open_source_processes(root):
    """Also catch a producer which changed cwd but retained a source FD."""
    for process in Path("/proc").iterdir():
        if not process.name.isdigit() or int(process.name) == os.getpid():
            continue
        try:
            descriptors = list((process / "fd").iterdir())
        except (FileNotFoundError, ProcessLookupError):
            continue
        for descriptor in descriptors:
            try:
                target = Path(os.readlink(descriptor).removesuffix(" (deleted)"))
            except (FileNotFoundError, ProcessLookupError):
                continue
            if target.is_absolute() and target.is_relative_to(root):
                raise ValueError("native source has an open process descriptor")


@contextmanager
def source_guard(raw, scope_bytes, pins, engine_request, stop_proof, *, signed_pin=None, expected=None, runtime=None):
    """The runtime injection is in-process testing only; no wire override exists."""
    scope = raw.scope_input(scope_bytes, pins)
    b = scope["binding"]
    settings, store, request_model, current_namespace = (runtime or native_runtime)()
    data = Path(settings.data_dir)
    root = Path(settings.job_dir(b["engineJobId"]))
    raw.require(data.is_absolute() and root == data / "jobs" / b["engineJobId"], "foreign native job path")
    with ExitStack() as stack:
        data_fd = stack.enter_context(raw.directory(data))
        root_fd = stack.enter_context(raw.directory(root))
        device, volume_mount = os.fstat(data_fd).st_dev, mount_id(data_fd)
        raw.require(os.fstat(root_fd).st_dev == device and mount_id(root_fd) == volume_mount, "native volume differs")
        reject_mounts(data, root)
        identities = {}
        for label, fd in (("data", data_fd), ("job", root_fd)):
            st = os.fstat(fd)
            identities[label] = {"device": st.st_dev, "inode": st.st_ino, "mountId": mount_id(fd)}
        # Pin every job ancestor and its mount, including same-device binds.
        parent = stack.enter_context(raw.directory(data / "jobs"))
        raw.require(os.fstat(parent).st_dev == device and mount_id(parent) == volume_mount, "native jobs mount differs")
        identities["jobs"] = {"device": os.fstat(parent).st_dev, "inode": os.fstat(parent).st_ino, "mountId": mount_id(parent)}
        submission = data / "submissions" / b["engineJobId"]
        submissions_fd = stack.enter_context(raw.directory(submission.parent))
        submission_fd = stack.enter_context(raw.directory(submission))
        for label, fd in (("submissions", submissions_fd), ("submission", submission_fd)):
            st = os.fstat(fd)
            raw.require(st.st_dev == device and mount_id(fd) == volume_mount, "native submission mount differs")
            identities[label] = {"device": st.st_dev, "inode": st.st_ino, "mountId": mount_id(fd)}
        reject_mounts(data, submission)
        handles = []
        for parent_fd, name in ((submission_fd, ".submission.lock"), (root_fd, ".execute.lock"), (root_fd, ".publication.lock")):
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC, dir_fd=parent_fd)
            stack.callback(os.close, fd)
            st = os.fstat(fd)
            raw.require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_uid == os.geteuid()
                        and st.st_dev == device and mount_id(fd) == volume_mount, "native lock differs")
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            handles.append((parent_fd, name, fd, raw.base._identity(st)))
            identities[name] = {"device": st.st_dev, "inode": st.st_ino}

        record_stamps = {}
        def read(name, limit=2 * 1024**2, optional=False, parent_fd=root_fd):
            key = ("submission/" if parent_fd == submission_fd else "job/") + name
            try:
                fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)
            except FileNotFoundError:
                if optional:
                    raw.require(record_stamps.setdefault(key, None) is None, "native record vanished")
                    return None
                raise
            with os.fdopen(fd, "rb") as file:
                st = os.fstat(fd)
                raw.require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_uid == os.geteuid()
                            and 0 <= st.st_size <= limit and st.st_dev == device and mount_id(fd) == volume_mount,
                            "native record identity differs")
                body = file.read(st.st_size + 1)
                raw.require(len(body) == st.st_size and raw.base._identity(st) == raw.base._identity(os.fstat(fd))
                            == raw.base._identity(os.stat(name, dir_fd=parent_fd, follow_symlinks=False)), "native record changed")
                stamp = raw.base._identity(st)
                raw.require(record_stamps.setdefault(key, stamp) == stamp, "native record inode changed")
                return body

        frozen = {name: read(name, 512 * 1024**2 if name == "result.json" else 2 * 1024**2, optional=name in {"result.json", "cancelled"})
                  for name in (".execution-owner.json", "request.json", "status.json", "runtime.json", "result.json", "cancelled")}
        owner = json.loads(frozen[".execution-owner.json"], object_pairs_hook=raw.base._unique_pairs)
        raw.require(owner == current_namespace(), "native producer namespace differs")
        request = json.loads(frozen["request.json"], object_pairs_hook=raw.base._unique_pairs)
        raw.require(type(request) is dict and set(request) <= set(request_model.model_fields), "unknown native request fields")
        raw.require(request_model.model_validate(request).model_dump(mode="json")
                    == request_model.model_validate(engine_request).model_dump(mode="json"), "native signed request differs")
        receipts = {name: read(name, optional=name == ".submission-cancelled.json", parent_fd=submission_fd)
                    for name in (".submission-dispatching.json", ".submission-accepted.json", ".submission-cancelled.json")}
        for name, value in receipts.items():
            if value is None:
                continue
            receipt = json.loads(value, object_pairs_hook=raw.base._unique_pairs)
            raw.require(receipt.get("version") == 1 and receipt.get("job_id") == b["engineJobId"]
                        and receipt.get("state") == name.removeprefix(".submission-").removesuffix(".json")
                        and receipt.get("never_started") is not True, "native submission receipt differs")
            if name == ".submission-dispatching.json":
                raw.require(receipt.get("request_sha256") == hashlib.sha256(
                    request_model.model_validate(request).model_dump_json().encode()).hexdigest(), "native dispatch request differs")
            if name == ".submission-cancelled.json":
                raw.require(receipt.get("requested_engine") == request.get("expected_engine"), "native cancellation route differs")
        chord, speed = engine_request["chord_lengths"], engine_request["speeds"]
        raw.require(len(chord) == len(speed) == 1, "native physical scope differs")
        if scope["selection"]["kind"] == "next-unreported-angle":
            slug = f"c{chord[0]:g}_u{speed[0]:g}".replace("-", "m").replace(".", "p")
            raw.require(scope["selection"]["roots"][0] == f"cases/{slug}/transient_a{b['completedCases']}", "native case scope differs")
        status = json.loads(frozen["status.json"], object_pairs_hook=raw.base._unique_pairs)
        progress = json.loads(frozen["runtime.json"], object_pairs_hook=raw.base._unique_pairs)
        raw.require(status.get("job_id") == b["engineJobId"] and status.get("state") in {"cancelled", "failed", "completed"}
                    and status.get("completed_cases") == b["completedCases"] and status.get("active_pids", []) == [], "native job is not closed")
        raw.require(progress.get("job_id") == b["engineJobId"] and progress.get("process_count") == 0
                    and progress.get("processes", []) == [], "native producer is active")
        raw.require(stop_proof.get("job_id") == b["engineJobId"] and stop_proof.get("ownership_basis") == "recorded_execution_namespace"
                    and all(stop_proof.get(key) is True for key in ("execution_stopped", "producer_stopped", "namespace_verified"))
                    and stop_proof.get("remaining") == [] and stop_proof.get("error") is None,
                    "native terminal fence differs")
        result = json.loads(frozen["result.json"], object_pairs_hook=raw.base._unique_pairs) if frozen["result.json"] else None
        raw.require((stop_proof.get("fence") == "cancel_marker"
                     and (frozen["cancelled"] is not None or receipts[".submission-cancelled.json"] is not None))
                    or (stop_proof.get("fence") == "terminal_result" and type(result) is dict
                        and result.get("job_id") == b["engineJobId"] and result.get("state") in {"failed", "completed", "cancelled"}),
                    "native durable terminal fence is missing")
        worker_pid = None
        if progress.get("phase") == "postprocessing":
            worker_pid = watchdog_records(raw, scope, status, progress, result, stop_proof, signed_pin)
        else:
            raw.require(progress.get("phase") in {"cancelled", "failed", "completed", "done"}, "native producer is active")
        records_sha = raw.sha(raw.canonical({"digests": {key: raw.sha(value) if value is not None else None for key, value in (frozen | receipts).items()},
            "identities": {key: [str(part) for part in stamp] if stamp is not None else None for key, stamp in record_stamps.items()}}))
        identity = {"namespace": owner, "volume": identities, "recordsSha256": records_sha,
                    "scopeSha256": pins["scopeSha256"]}
        raw.require(expected is None or identity == expected, "reviewed native source identity differs")

        def recheck():
            raw.require(owner == current_namespace() and store.job_processes(b["engineJobId"], strict=True) == [], "native producer changed or is active")
            if worker_pid is not None:
                try:
                    os.stat(f"/proc/{worker_pid}")
                except FileNotFoundError:
                    pass
                else:
                    raise ValueError("watchdog producer PID is present")
            if runtime is None:
                open_source_processes(root)
            reject_mounts(data, root)
            reject_mounts(data, submission)
            for parent_fd, name, fd, stamp in handles:
                raw.require(raw.base._identity(os.fstat(fd)) == stamp
                            == raw.base._identity(os.stat(name, dir_fd=parent_fd, follow_symlinks=False)), "native lock identity changed")
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            for name, value in frozen.items():
                raw.require(read(name, 512 * 1024**2 if name == "result.json" else 2 * 1024**2,
                                 optional=name in {"result.json", "cancelled"}) == value, "native producer records changed")
            for name, value in receipts.items():
                raw.require(read(name, optional=name == ".submission-cancelled.json", parent_fd=submission_fd) == value,
                            "native submission changed")
            return True

        def inventory(authority):
            body = raw.inspect_source(root, scope_bytes, pins=pins, authority=authority)
            if worker_pid is not None:
                rows = raw.inventory_input(body, raw.sha(body), scope, pins["scopeSha256"])
                watchdog_inventory(raw, root_fd, scope, engine_request, status, rows)
                recheck()
            return body

        recheck()
        yield root, identity, recheck, inventory
        recheck()
