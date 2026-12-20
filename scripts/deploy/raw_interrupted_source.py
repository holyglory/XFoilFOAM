"""Read-only native capture guard, loaded from the reviewed in-memory bundle.

No mkdir, write, create, unlink, cancel, stop or result mutation is permitted on
this side. The host adapter holds the existing shared deployment lock; this
guard holds only existing locks for the selected, already closed job.
"""
from contextlib import contextmanager, ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat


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
def source_guard(raw, scope_bytes, pins, engine_request, stop_proof, *, expected=None, runtime=None):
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
        raw.require(progress.get("job_id") == b["engineJobId"] and progress.get("phase") in {"cancelled", "failed", "completed", "done"}
                    and progress.get("process_count") == 0 and progress.get("processes", []) == [], "native producer is active")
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
        records_sha = raw.sha(raw.canonical({"digests": {key: raw.sha(value) if value is not None else None for key, value in (frozen | receipts).items()},
            "identities": {key: [str(part) for part in stamp] if stamp is not None else None for key, stamp in record_stamps.items()}}))
        identity = {"namespace": owner, "volume": identities, "recordsSha256": records_sha,
                    "scopeSha256": pins["scopeSha256"]}
        raw.require(expected is None or identity == expected, "reviewed native source identity differs")

        def recheck():
            raw.require(owner == current_namespace() and store.job_processes(b["engineJobId"], strict=True) == [], "native producer changed or is active")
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
        recheck()
        yield root, identity, recheck
        recheck()
