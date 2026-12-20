"""Conservative metadata-only proof for started cancellation disposal.

Shared by the native retirement peer and the pinned batch operator. This proof
authorizes no scientific-file deletion: unknown content always retains the job.
Only the caller owns execution/publication locks and database authority.
"""
import json
import math
import os
from pathlib import Path
import stat


STATUS = set("""job_id state phase total_cases completed_cases solver_budget_progress
solver_budget_error message task_id queued_at started_at updated_at phase_started_at
last_progress_at active_solver active_case_slug active_aoa_deg active_pids cpu_tokens_waiting
cpu_tokens_held scheduling requested_engine requested_execution_pool engine execution_pool
mesh_recovery_version failure_disposition continuation_failure_kind""".split())
RESULT = set("""job_id state polars message scheduling requested_engine requested_execution_pool
engine execution_pool method_keys mesh_recovery_version failure_disposition continuation_failure_kind""".split())
RUNTIME = set("""job_id worker_pid process_count processes heartbeat_at phase active_solver
active_case_slug active_aoa_deg cpu_tokens_waiting cpu_tokens_held current_case
last_progress_at solver_budget_progress""".split())
ENGINE = set("""family distribution version numerics_revision adapter_contract_version build_id
source_revision image_digest application_source_sha256 package_sha256 binary_sha256 architecture""".split())
SCHEDULING = set("""requested_policy resolved_policy worker_cpu_budget resolved_cpu_budget
resolved_case_concurrency solver_processes mesh_build_count aoa_case_count mesh_reuse_mode queue_depth""".split())


def require(condition, message="cancelled workspace has scientific or unknown content"):
    if not condition:
        raise ValueError(message)


def scalar(value):
    return value is None or type(value) in (str, bool, int) or type(value) is float and math.isfinite(value)


def finite_number(value):
    try:
        return type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        return False


def metadata(value, kind, job):
    allowed = {"status": STATUS, "result": RESULT, "runtime": RUNTIME}[kind]
    require(type(value) is dict and value.get("job_id") == job and not (set(value) - allowed))
    if kind == "result":
        # Preserve the existing requirement: absent polars is NOT empty output.
        require(value.get("state") == "cancelled" and value.get("polars") == [])
    for key, item in value.items():
        if key in {"failure_disposition", "continuation_failure_kind", "solver_budget_error"}:
            require(item in (None, "", "none"))
        elif key in {"engine", "requested_engine", "scheduling"} and item is not None:
            keys = SCHEDULING if key == "scheduling" else ENGINE
            require(type(item) is dict and not (set(item) - keys) and all(scalar(v) for v in item.values()))
        elif key == "solver_budget_progress" and item is not None:
            require(type(item) is dict and set(item) == {"version", "job_id", "observed_at", "cases"}
                    and item["version"] == 1 and item["job_id"] == job and type(item["observed_at"]) is str
                    and type(item["cases"]) is list and len(item["cases"]) <= 512)
            for case in item["cases"]:
                require(type(case) is dict and set(case) == {"chord", "speed", "aoa_deg", "solver_active_seconds", "limit_seconds", "solver_running"}
                        and all(finite_number(case[k])
                                for k in ("chord", "speed", "aoa_deg", "solver_active_seconds", "limit_seconds"))
                        and case["chord"] > 0 and case["speed"] >= 0 and 0 < case["limit_seconds"] <= 43200
                        and case["solver_active_seconds"] == 0 and case["solver_running"] is False)
        elif key in {"polars", "method_keys", "active_pids", "processes"}:
            require(type(item) is list and not item)
        else:
            require(scalar(item))
    if kind == "runtime":
        require(value.get("process_count", 0) == 0 and not value.get("cpu_tokens_held"))


def read(path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as source:
        before = os.fstat(source.fileno())
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1 and path.resolve() == path
                and before.st_size <= 2 * 1024**2)
        raw = source.read(2 * 1024**2 + 1)
        after = os.fstat(source.fileno())
        require(os.path.samestat(before, after) and before.st_size == after.st_size
                and before.st_mtime_ns == after.st_mtime_ns and before.st_ctime_ns == after.st_ctime_ns
                and os.path.samestat(before, path.lstat())
                and len(raw) == before.st_size)
    def unique(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result)
            result[key] = value
        return result
    return json.loads(raw, object_pairs_hook=unique)


def workspace(root, job):
    root = Path(root)
    for name in (".execute.lock", ".publication.lock"):
        path = root / name
        if os.path.lexists(path):
            info = path.lstat()
            require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_size == 0)
    marker = root / "cancelled"
    if os.path.lexists(marker):
        info = marker.lstat()
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_size == 9)
        require(marker.read_bytes() == b"cancelled")
    for name in ("status", "result", "runtime"):
        path = root / (name + ".json")
        if os.path.lexists(path):
            metadata(read(path), name, job)
    for name, keys in (
        (".execution-owner.json", {"version", "boot_id", "pid_namespace", "uid"}),
        (".stripped.json", {"schemaVersion", "complete", "timestamp", "mode", "keep_case_state",
                            "bytes_freed", "files_removed", "dirs_removed"}),
    ):
        path = root / name
        if os.path.lexists(path):
            value = read(path)
            require(type(value) is dict and not (set(value) - keys) and all(scalar(v) for v in value.values()))
    # No mesh, dictionary, log, field, history, archive, link or unknown file
    # is disposable merely because the published result happens to be empty.
    device = root.lstat().st_dev
    for name in ("cases", "meshes"):
        start = root / name
        if not os.path.lexists(start):
            continue
        stack = [start]
        seen = 0
        while stack:
            path = stack.pop()
            info = path.lstat()
            seen += 1
            require(seen <= 1_000_000 and info.st_dev == device)
            if stat.S_ISDIR(info.st_mode):
                stack.extend(path.iterdir())
            else:
                require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1)
                if name == "cases" and path.name == "march_budget.json":
                    marker = read(path)
                    require(type(marker) is dict and set(marker) in (
                        {"end_t", "budget_s", "wall_start"},
                        {"end_t", "budget_s", "wall_start", "write_stop_signal"})
                        and all(type(marker[k]) in (int, float) and 0 <= marker[k] < float("inf")
                                for k in ("end_t", "budget_s", "wall_start"))
                        and ("write_stop_signal" not in marker or type(marker["write_stop_signal"]) is int))
                else:
                    require(path.name in {".execute.lock", ".publication.lock"} and info.st_size == 0)
