#!/usr/bin/env python3
"""One maintenance window for the HZ worker outbox. Default is a read-only plan."""

from contextlib import contextmanager
import argparse
import fcntl
import fnmatch
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shlex
import signal
import stat
import subprocess
import time
import uuid

HERE = Path(__file__).resolve().parent
HOST = "hz-solver2"
HUB = "airfoils.pro"
REMOTE = "/opt/airfoils-pro/state/worker-report-rewrite"
FILES = (
    "compact-progressive-remote-reports.sh",
    "hz-worker-report-rewrite-host.py",
    "worker-report-reclamation.py",
    "deployment-compose-profile.sh",
    "deployment-env-preflight.py",
)
PATTERNS = (
    "airfoils-hz-attempt-*",
    "airfoils-hz-point-history-*",
    "airfoils-hz-worker-report-*",
    "airfoils-hz-registered-report-custody.service",
    "airfoils-closed-worker-originals.service",
    "airfoils-hz-closed-job-*",
    "airfoils-historical-report-sharing-*",
    "airfoils-report-0209-*",
    "airfoils-report-migration-*",
    "hz-closed-progressive-maintenance*",
    "airfoils-closed-progressive-*",
)
GIB = 1024**3
CONTROL = Path.home() / ".local/state/airfoils-pro/report-rewrite"
READBACK_CHAIN = (
    "airfoils-hz-worker-report-space-review-20261122.timer",
    "airfoils-hz-worker-report-space-review-20261122.service",
    "airfoils-hz-worker-report-window-readback-20261123.service",
)
READBACK_PROPERTIES = (
    "Id,LoadState,ActiveState,SubState,FreezerState,MainPID,ControlGroup,"
    "FragmentPath,DropInPaths,UnitFileState,NeedDaemonReload,InvocationID,"
    "Result,ExecMainStatus,ExecMainStartTimestampMonotonic,"
    "ExecMainExitTimestampMonotonic,ActiveEnterTimestampMonotonic,"
    "InactiveEnterTimestampMonotonic,Triggers,TriggeredBy,OnSuccess,After"
)
HISTORY_PAIR = (
    "airfoils-hz-attempt-history-watch.service",
    "airfoils-hz-attempt-original-backup.service",
)
HISTORY_PROPERTIES = READBACK_PROPERTIES + (
    ",ControlPID,ExecMainCode,Restart,NRestarts,Requires,Wants,BindsTo,Upholds,"
    "Type,Slice,KillMode,Delegate,PartOf,OnFailure"
)
HISTORY_CONFIG = (
    "Id", "LoadState", "FragmentPath", "DropInPaths", "UnitFileState",
    "NeedDaemonReload", "FreezerState", "Restart", "Requires", "Wants",
    "BindsTo", "Upholds", "After", "Type", "Slice", "KillMode", "Delegate",
    "PartOf", "OnSuccess", "OnFailure", "Triggers", "TriggeredBy", "definitionSha256",
)
spec = importlib.util.spec_from_file_location("hz_rewrite_host", HERE / FILES[1])
host = importlib.util.module_from_spec(spec)
spec.loader.exec_module(host)
audit = host.load_audit()


def ssh(machine, args, text=None, seconds=30):
    if machine not in (HOST, HUB):
        raise ValueError("Unknown maintenance endpoint")
    return host.command(
        [
            "ssh",
            "-T",
            "-oBatchMode=yes",
            "-oStrictHostKeyChecking=yes",
            "-oUpdateHostKeys=no",
            "-oForwardAgent=no",
            "-oConnectTimeout=6",
            "-oServerAliveInterval=5",
            "-oServerAliveCountMax=3",
            machine,
            shlex.join(args),
        ],
        text=text,
        seconds=seconds,
    )


def ctl(*args):
    env = dict(os.environ)
    runtime = f"/run/user/{os.getuid()}"
    env.setdefault("XDG_RUNTIME_DIR", runtime)
    env.setdefault("DBUS_SESSION_BUS_ADDRESS", "unix:path=" + runtime + "/bus")
    p = subprocess.run(
        ["systemctl", "--user", *args],
        text=True,
        capture_output=True,
        timeout=90 if args[0] == "stop" else 20,
        env=env,
    )
    if p.returncode:
        raise RuntimeError(f"operator systemctl {args[0]} failed: {p.stderr[-250:]}")
    return p.stdout.strip()


def inventory(extra=()):
    units = set(extra)
    for line in ctl(
        "list-units",
        "--all",
        "--plain",
        "--no-legend",
        "--no-pager",
        "--type=service,timer",
    ).splitlines():
        name = line.split()[0]
        if any(fnmatch.fnmatchcase(name, p) for p in PATTERNS):
            units.add(name)
    return read_units(units)


def read_units(names):
    result = {}
    for name in sorted(names):
        if not re.fullmatch(r"[a-zA-Z0-9_.@:-]+\.(service|timer)", name):
            raise ValueError("Invalid report maintenance unit name")
        props = "LoadState,ActiveState,SubState,FreezerState,FragmentPath,UnitFileState,InvocationID,MainPID,ControlGroup"
        if name in READBACK_CHAIN:
            props = READBACK_PROPERTIES
        try:
            row = dict(
                x.split("=", 1)
                for x in ctl("show", name, "--property=" + props).splitlines()
            )
            if name in READBACK_CHAIN:
                row["definitionSha256"] = definition_digest(name)
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            result[name] = {
                "captureRefusal": f"Could not inspect operator unit {name}: {exc}"
            }
            continue
        if row.get("LoadState") != "loaded" or row.get("ActiveState") not in (
            "active",
            "inactive",
            "failed",
        ):
            row["captureRefusal"] = (
                f"Cannot pause operator unit {name} in "
                f"{row.get('LoadState', 'unknown')} {row.get('ActiveState', 'unknown')}/{row.get('SubState', 'unknown')}"
            )
        elif row["ActiveState"] == "active" and name.endswith(".service"):
            if (
                row.get("FreezerState") not in ("running", "frozen")
                or not row.get("ControlGroup")
                or not row.get("InvocationID")
            ):
                row["captureRefusal"] = f"Cannot reversibly freeze {name}"
        elif row["ActiveState"] == "active" and name.endswith(".timer"):
            if (
                not Path(row.get("FragmentPath", "")).is_file()
                or row.get("UnitFileState") == "transient"
            ):
                row["captureRefusal"] = (
                    f"Cannot restore the prior timer definition for {name}"
                )
        result[name] = row
    return result


def same_unit(prior, current, *, paused):
    if current is None or current.get("captureRefusal") or prior.get("captureRefusal"):
        return False
    if (
        prior["FragmentPath"] != current["FragmentPath"]
        or prior["UnitFileState"] != current["UnitFileState"]
    ):
        return False
    if prior["ActiveState"] != "active":
        return all(
            prior[k] == current[k] for k in ("ActiveState", "SubState", "FreezerState")
        )
    if prior["SubState"] == "waiting":  # timer
        return current["ActiveState"] == ("inactive" if paused else "active")
    return (
        prior["ActiveState"] == current["ActiveState"]
        and prior["SubState"] == current["SubState"]
        and prior["InvocationID"] == current["InvocationID"]
        and prior["MainPID"] == current["MainPID"]
        and current["FreezerState"] == ("frozen" if paused else prior["FreezerState"])
    )


# These standard archival controllers run remote commands under the shared
# deploy flock. Freezing their local SSH clients can strand that remote lock.
SHARED_LOCK_SERVICES = (
    "airfoils-historical-report-sharing-*.service",
    "airfoils-hz-attempt-history-watch.service",
    "airfoils-hz-attempt-original-backup.service",
    "airfoils-hz-point-history-watch.service",
    "airfoils-hz-registered-report-custody.service",
    "airfoils-closed-worker-originals.service",
    "hz-closed-progressive-maintenance.service",
    "airfoils-report-migration-*.service",
    "airfoils-report-0209-*.service",
)


def checkpoint_specs(path):
    if path is None:
        return {}
    values = json.loads(path.read_text())
    if not isinstance(values, dict):
        raise ValueError("Expected a JSON map of service names and checkpoint paths")
    result = {}
    for name, spec in values.items():
        if not re.fullmatch(r"[a-zA-Z0-9_.@:-]+\.service", name):
            raise ValueError("Invalid checkpoint service name")
        if isinstance(spec, str):
            spec = {"checkpoint": spec}
        if (
            not isinstance(spec, dict)
            or set(spec) - {"checkpoint", "extraCheckpoints", "receipt"}
            or "checkpoint" not in spec
        ):
            raise ValueError(f"Invalid checkpoint and receipt for {name}")
        extra = spec.get("extraCheckpoints", [])
        if not isinstance(extra, list):
            raise ValueError(f"Expected a list of additional checkpoints for {name}")
        paths = [spec["checkpoint"], spec.get("receipt", spec["checkpoint"]), *extra]
        if not all(isinstance(p, str) and Path(p).is_absolute() for p in paths):
            raise ValueError(
                f"Expected absolute checkpoint and receipt paths for {name}"
            )
        result[name] = {"checkpoint": paths[0], "receipt": paths[1]}
        if extra:
            journals = [Path(path) for path in [spec["checkpoint"], *extra]]
            if len(set(journals)) != len(journals):
                raise ValueError(f"Repeated checkpoint for {name}")
            result[name]["extraCheckpoints"] = extra
    return result


def file_witness(path):
    path = Path(path)
    for _ in range(2):
        with path.open("rb") as stream:
            before = os.fstat(stream.fileno())
            if not stat.S_ISREG(before.st_mode):
                raise ValueError(f"Checkpoint is not a regular file: {path}")
            sha = hashlib.sha256()
            while chunk := stream.read(1024 * 1024):
                sha.update(chunk)
        after = path.stat()
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) == (
            after.st_dev,
            after.st_ino,
            after.st_size,
            after.st_mtime_ns,
        ):
            return {
                "sha256": sha.hexdigest(),
                "size": after.st_size,
                "mtimeNs": after.st_mtime_ns,
                "device": after.st_dev,
                "inode": after.st_ino,
            }
    raise ValueError(f"Checkpoint changed during its read: {path}")


def journal_witness(path):
    path = Path(path)
    witness = {"main": file_witness(path)}
    # A clean stop may checkpoint a SQLite WAL into its main file. Capture
    # both surviving data files before resumption; the shm file is ephemeral.
    wal = Path(str(path) + "-wal")
    if wal.exists():
        witness["wal"] = file_witness(wal)
    return witness


def durable_checkpoint(owner):
    witness = journal_witness(owner["checkpoint"])
    if extra := owner.get("extraCheckpoints"):
        witness["extraCheckpoints"] = {path: journal_witness(path) for path in extra}
    return witness


def definition_digest(name):
    return hashlib.sha256(ctl("cat", name).encode()).hexdigest()


def plan_checkpoints(specs, units):
    owners, reasons = {}, []
    for name, row in units.items():
        if (
            row.get("ActiveState") != "active"
            or row.get("FreezerState") == "frozen"
            or row.get("captureRefusal")
        ):
            continue
        if name not in specs:
            if any(
                fnmatch.fnmatchcase(name, pattern) for pattern in SHARED_LOCK_SERVICES
            ):
                reasons.append(
                    f"Specify the restart checkpoint for active SSH archive service {name} in --checkpointed-units"
                )
            continue
        try:
            if (
                not Path(row["FragmentPath"]).is_file()
                or row["UnitFileState"] == "transient"
                or row["SubState"] != "running"
            ):
                raise ValueError("service has no restartable persistent definition")
            owner = dict(specs[name], definitionSha256=definition_digest(name))
            owner["initial"] = durable_checkpoint(owner)
            owner["initialReceipt"] = file_witness(owner["receipt"])
            owners[name] = owner
        except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
            reasons.append(f"Cannot capture checkpointed archive service {name}: {exc}")
    return owners, reasons


def checkpoint_unit_matches(prior, current, owner, paused):
    if not owner or not owner.get("stopIntent"):
        return same_unit(prior, current, paused=paused)
    if (
        not current
        or current.get("captureRefusal")
        or any(prior[k] != current.get(k) for k in ("FragmentPath", "UnitFileState"))
    ):
        return False
    if paused:
        group_events = (
            Path("/sys/fs/cgroup") / prior["ControlGroup"].lstrip("/") / "cgroup.events"
        )
        return (
            current["ActiveState"] == "inactive"
            and current["SubState"] == "dead"
            and current.get("MainPID", "0") == "0"
            and (
                not group_events.exists()
                or "populated 0" in group_events.read_text().splitlines()
            )
        )
    if same_unit(prior, current, paused=False):
        return True  # The attempted stop failed before changing anything.
    return bool(
        (owner.get("restartIntent") or owner.get("restoredViaDependency"))
        and current["ActiveState"] == "active"
        and current["SubState"] == prior["SubState"]
        and current.get("MainPID", "0") != "0"
        and current.get("InvocationID")
        and owner.get("restoredInvocation", current["InvocationID"])
        == current["InvocationID"]
        and current.get("FreezerState") == prior.get("FreezerState")
    )


def verify_restarted_checkpoints(state, save):
    pending = {
        n: o
        for n, o in state.get("checkpointedOwners", {}).items()
        if (o.get("restartIntent") or o.get("restoredViaDependency"))
        and not o.get("advancedReceipt")
    }
    deadline = time.monotonic() + state.get("restoreReserve", 300)
    while pending:
        for name, owner in list(pending.items()):
            path = Path(owner["receipt"])
            if (
                path.is_file()
                and path.stat().st_mtime_ns != owner["stoppedReceipt"]["mtimeNs"]
            ):
                current = file_witness(path)
                if current["sha256"] != owner["stoppedReceipt"]["sha256"]:
                    owner["advancedReceipt"] = current
                    save()
                    del pending[name]
        if pending:
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    "Services restored; awaiting fresh checkpoint receipts: "
                    + ", ".join(pending)
                )
            time.sleep(2)


def operator_cgroups():
    return [
        line.split(":", 2)[2]
        for line in Path("/proc/self/cgroup").read_text().splitlines()
    ]


def freeze_units(state, save, discover=inventory, control=ctl):
    prior = state["units"]
    original = discover(state["extraUnits"])
    if set(original) != set(prior) or not all(
        same_unit(row, original.get(name), paused=False) for name, row in prior.items()
    ):
        raise RuntimeError("An operator unit changed before the pause")
    own_groups = operator_cgroups()
    for name, row in prior.items():
        if not name.endswith(".service") or row["ActiveState"] != "active":
            continue
        parent = row["ControlGroup"]
        if parent and any(
            group == parent or group.startswith(parent.rstrip("/") + "/")
            for group in own_groups
        ):
            raise RuntimeError(
                f"Run the operator outside {name} so it can restore that service"
            )
    # Stop triggering timers first. Freeze services without unloading a transient
    # unit, losing its checkpoint, changing enablement or replacing its process.
    checkpointed = state.get("checkpointedOwners", {})
    for name in sorted(
        prior, key=lambda n: (not n.endswith(".timer"), n not in checkpointed)
    ):
        row = prior[name]
        if row["ActiveState"] != "active" or row["FreezerState"] == "frozen":
            continue
        owner = checkpointed.get(name)
        if owner:
            if definition_digest(name) != owner["definitionSha256"]:
                raise RuntimeError(
                    f"Checkpointed service definition changed before stop: {name}"
                )
            owner["beforeStop"] = durable_checkpoint(owner)
            owner["stopIntent"] = True
        state["touched"].append(name)
        save()
        control("stop" if owner or name.endswith(".timer") else "freeze", name)
        if owner:
            if not checkpoint_unit_matches(
                row, discover([name]).get(name), owner, True
            ):
                raise RuntimeError(f"Checkpointed service did not stop cleanly: {name}")
            owner["stopped"] = durable_checkpoint(owner)
            owner["stoppedReceipt"] = file_witness(owner["receipt"])
            save()
    check_units(state, True, discover)


def check_units(state, paused, discover=inventory):
    now = discover(state["extraUnits"])
    for row in now.values():
        if refusal := row.get("captureRefusal"):
            raise RuntimeError(refusal)
    for name, row in state["units"].items():
        if not checkpoint_unit_matches(
            row, now.get(name), state.get("checkpointedOwners", {}).get(name), paused
        ):
            raise RuntimeError("Unexpected operator unit state: " + name)
    if any(
        row["ActiveState"] == "active"
        for name, row in now.items()
        if name not in state["units"]
    ):
        raise RuntimeError("Another report maintenance unit became active")


def activation(unit):
    properties = "ActiveState,SubState,MainPID,ControlGroup,InvocationID,ExecMainStartTimestampMonotonic,Restart,NRestarts,Requires,Wants,BindsTo,Upholds,After"
    return dict(
        line.split("=", 1)
        for line in ctl("show", unit, "--property=" + properties).splitlines()
    )


def dependency_activation(state, name, owner, current):
    """Recognize a systemd job started by another exact captured service."""
    prior = state["units"][name]
    if (
        not owner.get("stopped")
        or owner.get("restartIntent")
        or not current
        or current.get("captureRefusal")
        or current.get("ActiveState") != "active"
        or current.get("SubState") != "running"
        or current.get("MainPID", "0") == "0"
        or not current.get("InvocationID")
        or current.get("InvocationID") == prior["InvocationID"]
        or current.get("ControlGroup") != prior["ControlGroup"]
        or any(
            prior[k] != current.get(k)
            for k in ("FragmentPath", "UnitFileState", "FreezerState")
        )
        or definition_digest(name) != owner["definitionSha256"]
    ):
        return None
    actual = activation(name)
    if (
        actual.get("InvocationID") != current["InvocationID"]
        or actual.get("MainPID") != current["MainPID"]
    ):
        return None
    child_start = int(actual.get("ExecMainStartTimestampMonotonic") or 0)
    if not child_start:
        return None
    for peer, saved in state["checkpointedOwners"].items():
        if (
            peer == name
            or not saved.get("restartIntent")
            or not saved.get("restoredInvocation")
        ):
            continue
        props = activation(peer)
        if (
            props.get("InvocationID") != saved["restoredInvocation"]
            or props.get("ActiveState") != "active"
            or definition_digest(peer) != saved["definitionSha256"]
        ):
            continue
        edges = [
            k
            for k in ("Wants", "Requires", "BindsTo", "Upholds")
            if name in props.get(k, "").split()
        ]
        if not edges:
            continue
        if "startRequestUs" in saved and "startConfirmedUs" in saved:
            if not saved["startRequestUs"] <= child_start <= saved["startConfirmedUs"]:
                continue
        else:
            # Old run receipts did not include a monotonic start bracket. Only
            # adopt an ordered strong dependency which has already made fresh
            # progress and started in the verified peer's start-command window.
            peer_start = int(props.get("ExecMainStartTimestampMonotonic") or 0)
            if not (
                "BindsTo" in edges
                and name in props.get("After", "").split()
                and 0 <= peer_start - child_start <= 20_000_000
            ):
                continue
            receipt = file_witness(owner["receipt"])
            if (
                receipt["sha256"] == owner["stoppedReceipt"]["sha256"]
                or receipt["mtimeNs"] <= owner["stoppedReceipt"]["mtimeNs"]
            ):
                continue
        return {
            "activatedBy": peer,
            "sourceInvocation": props["InvocationID"],
            "edges": edges,
            "invocation": actual["InvocationID"],
            "startMonotonicUs": child_start,
        }
    return None


def completed_timer_readback(state, current, recovered):
    """Prove only the known, untouched read-only OnSuccess completion."""
    timer, review, readback = READBACK_CHAIN
    prior = state["units"]
    if (
        not state.get("submissionIntent")
        or state["touched"]
        or not recovered
        or not recovered.get("snapshot")
        or not stopped(recovered)
        or not (
            recovery_ok(recovered.get("result"))
            or recovery_ok(recovered.get("recovered"))
        )
        or any(n not in prior or n not in current for n in READBACK_CHAIN)
        or any(n in state.get("checkpointedOwners", {}) for n in (review, readback))
    ):
        return None
    if (
        (prior[readback].get("ActiveState"), prior[readback].get("SubState"))
        != ("failed", "failed")
        or (prior[timer].get("ActiveState"), prior[timer].get("SubState"))
        != ("active", "waiting")
    ):
        return None

    def capture():
        rows = {}
        for name in READBACK_CHAIN:
            row = dict(
                line.split("=", 1)
                for line in ctl(
                    "show", name, "--property=" + READBACK_PROPERTIES
                ).splitlines()
            )
            row["definitionSha256"] = definition_digest(name)
            rows[name] = row
        return rows

    before = capture()
    after = capture()
    if before != after:
        return None
    for name, row in after.items():
        saved = prior[name]
        if (
            row.get("Id") != name
            or row.get("LoadState") != "loaded"
            or row.get("NeedDaemonReload") != "no"
            or not row.get("InvocationID")
            or not saved.get("InvocationID")
            or row["InvocationID"] == saved.get("InvocationID")
            or row.get("Result") != "success"
            or any(
                saved.get(k) != row.get(k)
                for k in ("FragmentPath", "UnitFileState", "FreezerState")
            )
            or not Path(row.get("FragmentPath", "")).is_absolute()
            or Path(row["FragmentPath"]).name != name
            or any(
                current[name].get(k) != row.get(k)
                for k in current[name] if k in row
            )
            or any(
                saved[k] != row.get(k)
                for k in ("DropInPaths", "definitionSha256") if k in saved
            )
        ):
            return None
        if name == timer:
            if (
                row.get("ActiveState"), row.get("SubState"), row.get("UnitFileState")
            ) != ("active", "waiting", "enabled"):
                return None
        elif (
            (saved.get("ActiveState"), saved.get("SubState"))
            not in (("inactive", "dead"), ("failed", "failed"))
            or (
                row.get("ActiveState"), row.get("SubState"), row.get("UnitFileState")
            ) != ("inactive", "dead", "static")
            or any(
                v.get("MainPID") != "0" or v.get("ControlGroup") != ""
                for v in (saved, row)
            )
            or row.get("ExecMainStatus") != "0"
        ):
            return None
    t, r, c = (after[n] for n in READBACK_CHAIN)
    if (
        t.get("Triggers", "").split() != [review]
        or t.get("OnSuccess") != ""
        or t.get("TriggeredBy") != ""
        or r.get("TriggeredBy", "").split() != [timer]
        or r.get("OnSuccess", "").split() != [readback]
        or timer not in r.get("After", "").split()
        or review not in c.get("After", "").split()
        or any(row.get("Triggers") != "" for row in (r, c))
        or any(c.get(k) != "" for k in ("TriggeredBy", "OnSuccess"))
    ):
        return None
    try:
        times = [int(t["ActiveEnterTimestampMonotonic"])]
        for row in (r, c):
            times.extend(
                int(row[k]) for k in (
                    "ExecMainStartTimestampMonotonic",
                    "ExecMainExitTimestampMonotonic",
                    "InactiveEnterTimestampMonotonic",
                )
            )
    except (KeyError, ValueError, TypeError):
        return None
    if not (
        0 < times[0] < times[1] < times[2] <= times[3]
        < times[4] < times[5] <= times[6] <= time.monotonic_ns() // 1000
    ):
        return None
    # Submission is recorded only after the active timer was stopped. Both
    # execution cleanup and --recover confirm HZ recovery before restoring it;
    # timers are restored last. Its new activation therefore bounds this
    # completed chain after server recovery, including old operator journals
    # which did not yet capture the systemd timing properties.
    return {
        "unit": readback,
        "prior": {n: dict(prior[n]) for n in READBACK_CHAIN},
        "before": before,
        "after": after,
        "serverRecovery": recovered,
        "checkedAt": time.time(),
    }


def verify_restored_units(state, save, discover, recovered=None):
    deadline = time.monotonic() + state.get("restoreReserve", 300)
    while True:
        current = discover(state["extraUnits"])
        waiting = []
        review = READBACK_CHAIN[1]
        if (current.get(review, {}).get("ActiveState"), current.get(review, {}).get("SubState")) == ("activating", "start"):
            waiting.append(review)
        for name, owner in state.get("checkpointedOwners", {}).items():
            if not owner.get("restoredInvocation"):
                continue
            actual = current.get(name)
            if checkpoint_unit_matches(state["units"][name], actual, owner, False):
                continue
            props = activation(name)
            if (
                not actual
                or definition_digest(name) != owner["definitionSha256"]
                or props.get("Restart") in (None, "", "no")
                or int(props.get("NRestarts") or 0) < 1
            ):
                raise RuntimeError("Unexpected restored invocation: " + name)
            if (
                props.get("ActiveState") == "activating"
                and props.get("SubState") == "auto-restart"
            ):
                waiting.append(name)
                continue
            # A documented automatic retry must retain its definition, cgroup
            # and configuration and produce a new durable receipt. A user start
            # or an unrelated replacement cannot establish this transition.
            same_shape = checkpoint_unit_matches(
                state["units"][name],
                actual,
                dict(owner, restoredInvocation=actual.get("InvocationID")),
                False,
            )
            if (
                not same_shape
                or props.get("InvocationID") != actual.get("InvocationID")
                or actual.get("ControlGroup")
                != state["units"][name].get("ControlGroup")
            ):
                raise RuntimeError("Unexpected restarted service state: " + name)
            progress = file_witness(owner["receipt"])
            if (
                progress["sha256"] == owner["stoppedReceipt"]["sha256"]
                or progress["mtimeNs"] <= owner["stoppedReceipt"]["mtimeNs"]
            ):
                waiting.append(name)
                continue
            owner.setdefault("automaticRestarts", []).append(
                {
                    "from": owner["restoredInvocation"],
                    "to": actual["InvocationID"],
                    "systemdCount": int(props["NRestarts"]),
                    "receipt": progress,
                }
            )
            owner["restoredInvocation"] = actual["InvocationID"]
            save()
        if not waiting:
            proof = None
            readback = READBACK_CHAIN[-1]
            if readback in state["units"] and not same_unit(
                state["units"][readback], current.get(readback), paused=False
            ):
                proof = completed_timer_readback(state, current, recovered)
            checked = state
            if proof:
                # Keep the captured failure immutable; the general guard still
                # checks every unit against an explicit expected snapshot.
                checked = dict(state, units=dict(state["units"]))
                checked["units"][readback] = current[readback]
            check_units(checked, False, lambda _: current)
            if proof:
                state.setdefault("completedTimerReadbacks", []).append(proof)
                save()
            return
        if time.monotonic() >= deadline:
            raise RuntimeError(
                "Restored systemd services have not settled with fresh receipts: "
                + ", ".join(waiting)
            )
        time.sleep(2)


def restore_units(state, save, discover=None, control=ctl, *, recovered=None):
    # Release each captured process independently even when a different writer
    # is restarting or systemd cannot enumerate the full inventory.
    lookup = read_units if discover is None else discover
    failures = []
    for name in reversed(state["touched"][:]):
        prior = state["units"][name]
        owner = state.get("checkpointedOwners", {}).get(name)
        try:
            now = lookup([name]).get(name)
            if owner and not checkpoint_unit_matches(prior, now, owner, False):
                activation_proof = dependency_activation(state, name, owner, now)
                if activation_proof:
                    owner["restoredViaDependency"] = activation_proof
                    owner["restoredInvocation"] = activation_proof["invocation"]
                    save()
            if not checkpoint_unit_matches(prior, now, owner, False):
                if not checkpoint_unit_matches(prior, now, owner, True):
                    raise RuntimeError("Unit identity or state changed")
                if owner:
                    if definition_digest(name) != owner["definitionSha256"]:
                        raise RuntimeError("Checkpointed service definition changed")
                    current = durable_checkpoint(owner)
                    if "stopped" in owner and owner["stopped"] != current:
                        raise RuntimeError("Stopped checkpoint changed before restart")
                    # A stop can succeed before its command reply is lost.
                    owner["stopped"] = current
                    owner.setdefault("stoppedReceipt", file_witness(owner["receipt"]))
                    owner["restartIntent"] = True
                    owner["startRequestUs"] = time.monotonic_ns() // 1000
                    save()
                control("start" if owner or name.endswith(".timer") else "thaw", name)
                if owner:
                    owner["startConfirmedUs"] = time.monotonic_ns() // 1000
                if not checkpoint_unit_matches(
                    prior, lookup([name]).get(name), owner, False
                ):
                    raise RuntimeError("Prior state was not restored")
            if owner and owner.get("restartIntent"):
                if definition_digest(name) != owner["definitionSha256"]:
                    raise RuntimeError(
                        "Restored checkpointed service definition changed"
                    )
                owner["restoredInvocation"] = lookup([name])[name]["InvocationID"]
            state["touched"].remove(name)
            save()
        except Exception as exc:
            failures.append(f"{name}: {exc}")
    if failures:
        raise RuntimeError("Operator recovery incomplete: " + "; ".join(failures))
    verify_restored_units(state, save, discover or inventory, recovered)


def fresh_history_receipt(receipt, previous):
    return bool(
        isinstance(receipt, dict) and isinstance(previous, dict)
        and all(
            re.fullmatch(r"[a-f0-9]{64}", row.get("sha256", ""))
            and type(row.get("mtimeNs")) is int and row["mtimeNs"] > 0
            and type(row.get("size")) is int and row["size"] >= 0
            for row in (receipt, previous)
        )
        and receipt["sha256"] != previous["sha256"]
        and receipt["mtimeNs"] > previous["mtimeNs"]
    )


def retained_history_receipt(receipt, previous):
    return receipt == previous or fresh_history_receipt(receipt, previous)


def history_pair_snapshot(state, discover):
    current = discover(state["extraUnits"])
    rows, checkpoints, receipts = {}, {}, {}
    for name in HISTORY_PAIR:
        row = dict(
            line.split("=", 1)
            for line in ctl("show", name, "--property=" + HISTORY_PROPERTIES).splitlines()
        )
        row["definitionSha256"] = definition_digest(name)
        if name not in current or any(
            current[name][k] != row.get(k)
            for k in current[name] if k != "captureRefusal"
        ) or current[name].get("captureRefusal"):
            raise RuntimeError("History pair changed during capture: " + name)
        owner = state["checkpointedOwners"][name]
        rows[name] = row
        checkpoints[name] = durable_checkpoint(owner)
        receipts[name] = file_witness(owner["receipt"])
    return current, rows, checkpoints, receipts


def delayed_history_receipts(state, rows, receipts):
    """Prove a restore interrupted before the first receipt was recorded.

    The inventory check precedes verify_restarted_checkpoints. A timer race
    there can leave every original invocation recorded but no receipt sampled.
    Never replace partial, stale or subsequently lost recorded evidence.
    """
    owners = state["checkpointedOwners"]
    if state.get("failedHistoryPairRecoveries") or any("advancedReceipt" in o for o in owners.values()):
        return {}
    found = {}
    for name, owner in owners.items():
        row = rows[name] if name in rows else activation(name)
        stamp = receipts[name] if name in receipts else file_witness(owner["receipt"])
        # Bound wall-clock file times by systemd's monotonic invocation times.
        # Sample on both sides so a witness straddling a boundary is refused.
        before = time.monotonic_ns()
        wall = time.time_ns()
        after = time.monotonic_ns()
        start = int(row.get("ExecMainStartTimestampMonotonic") or 0) * 1000
        end = int(row.get("ExecMainExitTimestampMonotonic") or 0) * 1000 if name in rows else before
        if (
            row.get("InvocationID") != owner.get("restoredInvocation")
            or not fresh_history_receipt(stamp, owner.get("stoppedReceipt"))
            or not 0 < start < end <= after
            or not start < stamp["mtimeNs"] - wall + before
            or not stamp["mtimeNs"] - wall + after < end
        ):
            raise RuntimeError("Unproven delayed checkpoint receipt: " + name)
        found[name] = dict(receipt=stamp, invocation=row["InvocationID"], startNs=start,
                           endBoundNs=end, wallNs=wall, beforeNs=before, afterNs=after)
    return found


def check_history_context(state, current, recovered):
    """Apply the ordinary guard to every other unit; grant no stored exception."""
    if set(current) != set(state["units"]):
        raise RuntimeError("History recovery inventory changed")
    review = current.get(READBACK_CHAIN[1], {})
    if review.get("ActiveState") == "failed" or review.get("Result") not in (None, "success"):
        raise RuntimeError("Read-only space review is still failed")
    checked = dict(
        state,
        units=dict(state["units"], **{n: current[n] for n in HISTORY_PAIR}),
        checkpointedOwners={n: o for n, o in state["checkpointedOwners"].items() if n not in HISTORY_PAIR},
    )
    readback = READBACK_CHAIN[-1]
    proof = None
    if readback in checked["units"] and not same_unit(
        checked["units"][readback], current[readback], paused=False
    ):
        proof = completed_timer_readback(state, current, recovered)
        if proof:
            checked["units"][readback] = current[readback]
    check_units(checked, False, lambda _: current)
    for name, owner in state["checkpointedOwners"].items():
        if (
            not owner.get("stopIntent") or not owner.get("stopped")
            or not owner.get("restoredInvocation")
            or owner["restoredInvocation"] == state["units"][name].get("InvocationID")
            or not (owner.get("restartIntent") or owner.get("restoredViaDependency"))
            or not fresh_history_receipt(owner.get("advancedReceipt"), owner.get("stoppedReceipt"))
            or definition_digest(name) != owner.get("definitionSha256")
        ):
            raise RuntimeError("Missing prior successful owner recovery proof: " + name)
        if name not in HISTORY_PAIR and (
            current[name].get("InvocationID") != owner["restoredInvocation"]
            or current[name].get("ControlGroup") != state["units"][name].get("ControlGroup")
        ):
            raise RuntimeError("Another restored owner changed: " + name)
    return proof


def recover_failed_history_pair(state, save, recovered, discover=None, control=None):
    """One explicit, journaled restart of the already-restored terminal pair."""
    discover, control = discover or inventory, control or ctl
    watcher, backup = HISTORY_PAIR
    refusal = "Delayed history-pair recovery refused: "
    if (
        not state.get("submissionIntent") or state.get("touched") != []
        or state.get("budget", {}).get("mode") != "toast"
        or not recovered or not recovered.get("snapshot") or not stopped(recovered)
        or recovered.get("committed") is not True
        or not recovery_ok(recovered.get("result"))
        or any(recovered["result"].get(k) != "0" for k in ("operation_exit", "exit"))
        or (recovered.get("recovered") and not recovery_ok(recovered["recovered"]))
        or any(n not in state.get("checkpointedOwners", {}) or n not in state["units"] for n in HISTORY_PAIR)
    ):
        raise RuntimeError(refusal + "requires an untouched, successfully restored TOAST run")
    deadline = time.monotonic() + min(state.get("restoreReserve", 300), 300)

    def capture():
        while True:
            current = discover(state["extraUnits"])
            review = current.get(READBACK_CHAIN[1], {})
            if (review.get("ActiveState"), review.get("SubState")) != ("activating", "start"):
                break
            if time.monotonic() >= deadline:
                raise RuntimeError(refusal + "read-only review did not settle")
            time.sleep(2)
        first = history_pair_snapshot(state, discover)
        second = history_pair_snapshot(state, discover)
        if first != second:
            raise RuntimeError(refusal + "pair or checkpoints changed during capture")
        late = delayed_history_receipts(state, second[1], second[3])
        if late:
            owners = {name: dict(owner, advancedReceipt=late[name]["receipt"])
                      for name, owner in state["checkpointedOwners"].items()}
            proof = check_history_context(dict(state, checkpointedOwners=owners), second[0], recovered)
            # Nothing is persisted until the terminal and dependency proofs
            # below also pass, before the one allowed start.
            state["delayedHistoryReceipts"] = late
            state["checkpointedOwners"] = owners
        else:
            proof = check_history_context(state, second[0], recovered)
        return (*second, proof)

    history = state.get("failedHistoryPairRecoveries", [])
    attempt = history[-1] if history else None
    if attempt and attempt.get("prior") != {n: state["units"][n] for n in HISTORY_PAIR}:
        raise RuntimeError(refusal + "captured original pair changed")
    if attempt and attempt.get("completedAt"):
        # A saved success is never permission to restart another failed run.
        _, rows, _, receipts, _ = capture()
        if any(rows[n].get("InvocationID") != attempt["after"][n]["InvocationID"] for n in HISTORY_PAIR):
            raise RuntimeError(refusal + "completed recovery invocation changed")
        validate_history_pair_running(rows, attempt)
        if any(
            not retained_history_receipt(receipts[n], attempt["advancedReceipts"][n])
            for n in HISTORY_PAIR
        ):
            raise RuntimeError(refusal + "completed recovery receipt regressed")
        return

    current, rows, checkpoints, receipts, _ = capture()
    if attempt and attempt.get("priorOwners") != state["checkpointedOwners"]:
        raise RuntimeError(refusal + "pending recovery's original proofs changed")
    if attempt is None:
        for name in HISTORY_PAIR:
            prior, row, owner = state["units"][name], rows[name], state["checkpointedOwners"][name]
            expected = ("failed", "failed", "exit-code", "1") if name == watcher else ("inactive", "dead", "success", "0")
            if (
                (prior.get("ActiveState"), prior.get("SubState"), prior.get("FreezerState")) != ("active", "running", "running")
                or not prior.get("InvocationID") or not prior.get("ControlGroup")
                or prior.get("MainPID", "0") == "0"
                or row.get("InvocationID") != owner["restoredInvocation"]
                or row["InvocationID"] == prior["InvocationID"]
                or tuple(row.get(k) for k in ("ActiveState", "SubState", "Result", "ExecMainStatus")) != expected
                or row.get("ExecMainCode") != "1" or row.get("NRestarts") != "0"
                or row.get("MainPID") != "0" or row.get("ControlPID") != "0"
                or row.get("ControlGroup") not in ("", prior["ControlGroup"])
                or row.get("Id") != name or row.get("LoadState") != "loaded"
                or row.get("NeedDaemonReload") != "no" or row.get("FreezerState") != "running"
                or row.get("UnitFileState") == "transient"
                or not Path(row.get("FragmentPath", "")).is_absolute()
                or Path(row["FragmentPath"]).name != name
                or any(prior[k] != row.get(k) for k in HISTORY_CONFIG if k in prior)
                or row["definitionSha256"] != owner["definitionSha256"]
                or not fresh_history_receipt(receipts[name], owner["stoppedReceipt"])
                or not retained_history_receipt(receipts[name], owner["advancedReceipt"])
                or not fresh_history_receipt(checkpoints[name]["main"], owner["stopped"]["main"])
                or owner.get("automaticRestarts")
            ):
                raise RuntimeError(refusal + "unproven terminal invocation or progress: " + name)
            group = Path("/sys/fs/cgroup") / prior["ControlGroup"].lstrip("/") / "cgroup.events"
            if group.exists() and "populated 0" not in group.read_text().splitlines():
                raise RuntimeError(refusal + "terminal owner still has cgroup children: " + name)
        dependency = state["checkpointedOwners"][watcher].get("restoredViaDependency", {})
        if (
            dependency.get("activatedBy") != backup
            or dependency.get("sourceInvocation") != rows[backup]["InvocationID"]
            or dependency.get("invocation") != rows[watcher]["InvocationID"]
            or "BindsTo" not in dependency.get("edges", [])
            or rows[backup].get("BindsTo", "").split() != [watcher]
            or watcher not in rows[backup].get("After", "").split()
            or not state["checkpointedOwners"][backup].get("restartIntent")
        ):
            raise RuntimeError(refusal + "missing exact parent dependency proof")
        for name in HISTORY_PAIR:
            service_edges = [
                (key, target)
                for key in ("Requires", "Wants", "BindsTo", "Upholds")
                for target in rows[name].get(key, "").split()
                if target.endswith(".service")
            ]
            if name == watcher:
                # The dependency proof above establishes backup -> watcher.
                # A current systemd watcher may also expose the exact
                # reciprocal Wants edge; older captures may have omitted it.
                if service_edges not in ([], [("Wants", backup)]):
                    raise RuntimeError(refusal + "start would activate another service")
                continue
            if {target for _key, target in service_edges} - {watcher}:
                raise RuntimeError(refusal + "start would activate another service")
        try:
            times = {}
            for name in HISTORY_PAIR:
                times[name] = [int(rows[name][k]) for k in (
                    "ExecMainStartTimestampMonotonic", "ActiveEnterTimestampMonotonic",
                    "ExecMainExitTimestampMonotonic", "InactiveEnterTimestampMonotonic",
                )]
                if not 0 < times[name][0] <= times[name][1] < times[name][2] <= times[name][3] <= time.monotonic_ns() // 1000:
                    raise ValueError("unordered terminal times")
                owner = state["checkpointedOwners"][name]
                if "startRequestUs" in owner and not (
                    owner["startRequestUs"] <= times[name][0] <= owner["startConfirmedUs"]
                ):
                    raise ValueError("terminal invocation is outside its original start request")
            if (
                times[watcher][0] != dependency.get("startMonotonicUs")
                or not 0 <= times[backup][0] - times[watcher][0] <= 20_000_000
                or not times[watcher][2] <= times[backup][2] <= times[watcher][2] + 90_000_000
            ):
                raise ValueError("unrelated dependency lifetime")
        except (KeyError, TypeError, ValueError) as exc:
            raise RuntimeError(refusal + "unproven terminal times") from exc
        attempt = json.loads(json.dumps({
            "prior": {n: state["units"][n] for n in HISTORY_PAIR},
            "priorOwners": state["checkpointedOwners"], "before": rows,
            "inventoryBefore": current,
            "checkpoints": checkpoints, "receipts": receipts,
            "serverRecovery": recovered, "capturedAt": time.time(), "starts": [],
        }))
        state.setdefault("failedHistoryPairRecoveries", []).append(attempt)
        save()  # Preserve the failure and original proofs before any systemctl start.

    if rows == attempt["before"]:
        _, rows, checkpoints, receipts, _ = capture()
        if rows != attempt["before"]:
            raise RuntimeError(refusal + "terminal invocation changed before start")
        if checkpoints != attempt["checkpoints"] or receipts != attempt["receipts"]:
            raise RuntimeError(refusal + "stopped pair changed before the exact start")
        request = {"requestedUs": time.monotonic_ns() // 1000, "requestedAt": time.time()}
        attempt["starts"].append(request)
        save()
        try:
            control("start", backup)  # Its verified BindsTo/After starts the captured watcher.
        except Exception as exc:
            request.update(error=str(exc), failedAt=time.time())
            save()
            raise
        request["returnedUs"] = time.monotonic_ns() // 1000
        save()

    while True:
        current, rows, checkpoints, receipts, proof = capture()
        validate_history_pair_running(rows, attempt)
        if all(fresh_history_receipt(receipts[n], attempt["receipts"][n]) for n in HISTORY_PAIR):
            attempt.update(after=rows, inventoryAfter=current, resumedCheckpoints=checkpoints, advancedReceipts=receipts, completedAt=time.time())
            for name in HISTORY_PAIR:
                owner = state["checkpointedOwners"][name]
                owner["restoredInvocation"] = rows[name]["InvocationID"]
                owner["advancedReceipt"] = receipts[name]
            if proof:
                state.setdefault("completedTimerReadbacks", []).append(proof)
            save()
            return
        if time.monotonic() >= deadline:
            raise RuntimeError(refusal + "new pair lacks fresh durable receipts")
        time.sleep(2)


def validate_history_pair_running(rows, attempt):
    if not attempt.get("starts"):
        raise RuntimeError("History pair has no recorded start intent")
    request = attempt["starts"][-1]
    upper = min(
        request.get("returnedUs", time.monotonic_ns() // 1000),
        request["requestedUs"] + 20_000_000,
    )
    starts = []
    for name in HISTORY_PAIR:
        row = rows[name]
        try:
            start = int(row["ExecMainStartTimestampMonotonic"])
            entered = int(row["ActiveEnterTimestampMonotonic"])
        except (KeyError, TypeError, ValueError) as exc:
            raise RuntimeError("History pair lacks new activation times: " + name) from exc
        if (
            tuple(row.get(k) for k in ("ActiveState", "SubState", "Result", "ExecMainStatus")) != ("active", "running", "success", "0")
            or not re.fullmatch(r"[1-9][0-9]*", row.get("MainPID", ""))
            or row.get("ControlPID") != "0"
            or row.get("InvocationID") in (None, "", attempt["before"][name]["InvocationID"], attempt["prior"][name]["InvocationID"])
            or row.get("ControlGroup") != attempt["prior"][name]["ControlGroup"]
            or row.get("NRestarts") != "0"
            or any(row.get(k) != attempt["before"][name].get(k) for k in HISTORY_CONFIG)
            or not request["requestedUs"] <= start <= entered <= upper
            or row.get("ExecMainExitTimestampMonotonic") != "0"
        ):
            raise RuntimeError("Unexpected newly started history pair: " + name)
        if attempt.get("after") and any(row.get(k) != attempt["after"][name].get(k) for k in ("InvocationID", "MainPID", "ExecMainStartTimestampMonotonic")):
            raise RuntimeError("Completed history pair was replaced: " + name)
        starts.append(start)
    if not 0 <= starts[1] - starts[0] <= 20_000_000:
        raise RuntimeError("New history pair did not start as the ordered dependency")
    if rows[HISTORY_PAIR[0]]["InvocationID"] == rows[HISTORY_PAIR[1]]["InvocationID"]:
        raise RuntimeError("New history pair shares an unrelated invocation identity")


PROBE = """
import json,sys,types
package=json.load(sys.stdin)
a=types.ModuleType("worker_report_audit");a.__file__="<worker-report-reclamation>"
exec(compile(package["audit"],a.__file__,"exec"),a.__dict__)
h=types.ModuleType("hz_rewrite_probe");h.__file__="<hz-worker-report-rewrite>"
exec(compile(package["host"],h.__file__,"exec"),h.__dict__)
h.load_audit=lambda:a
print(json.dumps(h.measured(h.PG,census=package["census"],sample=package["sample"],toast=package["toast"])))
"""


def worker(census=False, sample=False, toast=False):
    package = {
        "audit": (HERE / FILES[2]).read_text(),
        "host": (HERE / FILES[1]).read_text(),
        "census": census,
        "toast": toast,
        "sample": sample,
    }
    return json.loads(
        ssh(
            HOST,
            ["python3", "-B", "-c", PROBE],
            json.dumps(package),
            120 if census else 45,
        )
    )


def authoritative(facts):
    reg = str(uuid.UUID(facts["database"]["registration"]))
    instance = str(uuid.UUID(facts["database"]["instance"]))
    q = f"""SELECT jsonb_build_object('at',clock_timestamp(),'registration',s.id,'instance',s.instance_id,
     'active',count(p.id),'remainingSeconds',min(extract(epoch FROM (p."expiresAt"-clock_timestamp()))),
     'soonest',min(p."expiresAt")) FROM registered_remote_solvers s
     LEFT JOIN sync_sweep_promises p ON (p.registered_solver_id=s.id OR (p.registered_solver_id IS NULL AND p.request_payload->>'solverId'=s.id::text)) AND p.status='active' AND p."expiresAt">clock_timestamp()
     WHERE s.id='{reg}'::uuid AND s.instance_id='{instance}' AND s.revoked_at IS NULL GROUP BY s.id,s.instance_id"""
    result = audit.query("hub", q + ";")
    if len(result) != 1:
        raise RuntimeError("Missing exact upstream HZ registration")
    return result[0]


def make_plan(args):
    measured_at = time.time()
    f = worker(
        args.replacement_bytes is not None, args.sample_identity, args.toast_only
    )
    hub = authoritative(f)
    cfg = dict(
        mode="toast" if args.toast_only else "whole",
        replacement=args.replacement_bytes,
        wal=args.wal_bytes,
        growth=args.growth_bytes or 0,
        floor=args.stop_free_bytes,
    )
    space = host.budget(f, cfg)
    reasons = space["refusals"][:]
    specs = checkpoint_specs(args.checkpointed_units)
    extra_units = list(dict.fromkeys([*args.unit, *specs]))
    try:
        units = inventory(extra_units)
    except (RuntimeError, subprocess.TimeoutExpired) as exc:
        units = {}
        reasons.append(f"Operator unit inventory unavailable: {exc}")
    reasons.extend(
        row["captureRefusal"] for row in units.values() if "captureRefusal" in row
    )
    checkpointed, problems = plan_checkpoints(specs, units)
    reasons.extend(problems)
    if args.growth_bytes is None:
        reasons.append("Specify the reviewed external growth allowance for this pause")
    # Retain time for client shutdown, readiness, a normal heartbeat and the
    # interrupted local units. No promise or job is renewed by this command.
    reserve = 300 + max(30, int(f["database"]["heartbeatSeconds"] or 30))
    maintenance = args.rewrite_seconds + 2 * args.identity_seconds + 300
    ttl = [
        float(x["remainingSeconds"])
        for x in (hub, f["database"]["leases"])
        if x["remainingSeconds"] is not None
    ]
    plan = {
        "target": host.TABLE,
        "role": "remote-solver",
        "identity": host.identity(f),
        "worker": f,
        "authority": hub,
        "units": units,
        "extraUnits": extra_units,
        "checkpointedOwners": checkpointed,
        "touched": [],
        "budget": cfg,
        "workspace": space,
        "sqlSeconds": args.rewrite_seconds,
        "identitySeconds": args.identity_seconds,
        "allReportBytes": args.all_report_bytes,
        "maintenanceSeconds": maintenance,
        "restoreReserve": reserve,
        "remainingWorkSeconds": maintenance + reserve,
        "verificationMode": "every report byte"
        if args.all_report_bytes
        else (
            "all external TOAST bytes, inline candidates, pinned parent tuples and full scientific records"
            if args.toast_only
            else "all signed report identities and full scientific records"
        ),
        "availableForReplacementBytes": space["maximumAffordableReplacementBytes"],
        "leaseDeadline": measured_at + min(ttl) if ttl else None,
    }
    if ttl and min(ttl) - (time.time() - measured_at) <= plan["remainingWorkSeconds"]:
        reasons.append(
            "Earliest live local/upstream HZ promise cannot cover both identity scans, rewrite and restoration"
        )
    plan["refusals"] = reasons
    return plan


STAGE = """
import hashlib,json,os,pathlib,sys
os.umask(0o077)
p=pathlib.Path(sys.argv[1]);v=json.load(sys.stdin)
p.parent.mkdir(mode=0o700,exist_ok=True);p.mkdir(mode=0o700)
for name,data in v["files"].items():
 if name not in v["plan"]["fileHashes"] or "/" in name or hashlib.sha256(data.encode()).hexdigest()!=v["plan"]["fileHashes"][name]:raise ValueError("package digest mismatch")
 with (p/name).open("x") as f:f.write(data)
with (p/"plan.json").open("x") as f:json.dump(v["plan"],f)
"""

STATUS = """
import json,pathlib,subprocess,sys
p=pathlib.Path(sys.argv[1]);u=sys.argv[2]
r=subprocess.run(["systemctl","show",u,"--property=ActiveState,LoadState,SubState","--no-pager"],text=True,capture_output=True,timeout=5)
if r.returncode and "not-found" not in r.stdout:raise ValueError("Unknown server unit state")
o=dict(x.split("=",1) for x in r.stdout.splitlines() if "=" in x)
o["snapshot"]=(p/"prior-state.tsv").is_file()
log=p/"progress.jsonl";o["lastProgress"]=None
if log.is_file():
 with log.open("rb") as fp:
  fp.seek(max(0,log.stat().st_size-8192))
  for l in reversed(fp.read().splitlines()):
   try:o["lastProgress"]=json.loads(l);break
   except (ValueError,UnicodeDecodeError):pass
o["result"]=dict(x.split("=",1) for x in (p/"result").read_text().splitlines()) if (p/"result").exists() else None
o["recovered"]=dict(x.split("=",1) for x in (p/"recovery-result").read_text().splitlines()) if (p/"recovery-result").is_file() else None
o["committed"]=True if (p/"rewrite-commit.json").is_file() else None
if o["committed"] is None and (p/"resumed.json").is_file() and (p/"quiesced.json").is_file():
 keys=("serverStartedAt","oid","relfilenode","toastOid","toastFilenode","indexFiles","parentIndexFiles","toastIndexFiles")
 o["physical"]=[{k:s[k] for k in keys if k in s} for s in (json.loads((p/n).read_text()) for n in ("quiesced.json","resumed.json"))]
print(json.dumps(o))
"""


def location(state):
    run = state["run"]
    if not re.fullmatch("[a-f0-9]{32}", run):
        raise ValueError("Invalid run key")
    return REMOTE + "/" + run, "airfoils-hz-report-rewrite-" + run + ".service"


def read_host(args):
    for attempt in range(3):
        try:
            return ssh(HOST, args, seconds=12)
        except (RuntimeError, subprocess.TimeoutExpired):
            if attempt == 2:
                raise
            time.sleep(1 << attempt)


def status(state):
    directory, unit = location(state)
    observation = json.loads(
        read_host(["python3", "-B", "-c", STATUS, directory, unit])
    )
    physical = observation.pop("physical", None)
    if physical is not None:
        observation["committed"] = audit.rewrite_outcome(
            *physical, state.get("budget", {}).get("mode", "whole")
        )
    return observation


def launch(state, restore=False):
    directory, unit = location(state)
    return ssh(
        HOST,
        [
            "env",
            "APP_DIR=/opt/airfoils-pro/app",
            "AIRFOILS_PRO_STATE_DIR=/opt/airfoils-pro/state",
            "MAINTENANCE_TIMEOUT_SECONDS=" + str(state["maintenanceSeconds"]),
            "COMPACTION_TIMEOUT_SECONDS=" + str(state["sqlSeconds"]),
            "RESTORE_TIMEOUT_SECONDS=300",
            "bash",
            directory + "/" + FILES[0],
            "--execute",
            "--hz-worker-session",
            *(["--restore-worker-state"] if restore else []),
            "--server-run",
        ],
    )


def stopped(s):
    return s["ActiveState"] in ("inactive", "failed") and s["SubState"] in (
        "dead",
        "failed",
    )


def cancel(state):
    directory, unit = location(state)
    # A persistent request is also seen by the HZ monitor. systemd delivers
    # TERM to the shell, whose existing trap cancels only this run's SQL tag.
    ssh(HOST, ["touch", directory + "/cancel"])
    if not stopped(status(state)):
        ssh(HOST, ["systemctl", "--no-block", "stop", unit])


def await_host(state, seconds, guard=False):
    deadline = time.monotonic() + seconds
    next_lease = 0
    while time.monotonic() < deadline:
        s = status(state)
        if stopped(s):
            return s
        if guard:
            check_units(state, True)
            if time.monotonic() >= next_lease:
                h = authoritative(state["worker"])
                ttl = h["remainingSeconds"]
                if ttl is not None and float(ttl) <= state["restoreReserve"]:
                    raise RuntimeError(
                        "Authoritative lease has reached its restoration margin"
                    )
                next_lease = time.monotonic() + 20
        time.sleep(2)
    raise TimeoutError("Server maintenance exceeded its bounded window")


def collect(state, directory):
    remote, _ = location(state)
    # Small, explicit allowlist. Keep the longer progress journal on HZ.
    names = (
        "prior-state.tsv",
        "result",
        "recovery-result",
        "readiness.tsv",
        "quiesced.json",
        "identity-before.json",
        "identity-after.json",
        "rewrite-commit.json",
        "after.json",
        "resumed.json",
        "space-result.json",
    )
    script = """import json,pathlib,sys
p=pathlib.Path(sys.argv[1]); receipts={}
for name in sys.argv[2:]:
 f=p/name
 if f.exists():
  if f.stat().st_size>2097152: raise ValueError('Unexpected receipt size')
  receipts[name]=f.read_text()
print(json.dumps(receipts))"""
    bundle = json.loads(read_host(["python3", "-B", "-c", script, remote, *names]))
    for name in names:
        if name in bundle:
            (directory / name).write_text(bundle[name])


def recovery_ok(receipt):
    return bool(
        receipt
        and receipt.get("recovery_failed") == "false"
        and receipt.get("readiness_failed") == "false"
    )


def recover_host(state):
    s = status(state)
    if not s["result"] or not stopped(s):
        cancel(state)
        s = await_host(state, 330)
    if s["snapshot"] and not (recovery_ok(s["result"]) or recovery_ok(s["recovered"])):
        launch(state, restore=True)
        s = await_host(state, 330)
    if s["snapshot"] and not (recovery_ok(s["result"]) or recovery_ok(s["recovered"])):
        raise RuntimeError(
            "HZ control-plane recovery is incomplete; inspect the original receipt"
        )
    return s


@contextmanager
def cleanup_signals():
    signals = (signal.SIGTERM, signal.SIGHUP, signal.SIGINT)
    previous = {sig: signal.signal(sig, signal.SIG_IGN) for sig in signals}
    try:
        yield
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def verify_collection(state, directory):
    resumed = directory / "resumed.json"
    if not resumed.is_file():
        return
    f = json.loads(resumed.read_text())
    target = state["worker"]["database"]
    quiesced = directory / "quiesced.json"
    initial = (
        json.loads(quiesced.read_text())["collection"]
        if quiesced.exists()
        else state["worker"]["collection"]
    )
    # Only actual outbox sequences establish resumed collection. A quiet engine
    # or an intentionally stopped sweeper is recorded with its observed state.
    if (
        not any(
            row["state"] == "running" for row in state["worker"]["services"]["sweeper"]
        )
        or not target["remoteEnabled"]
    ):
        dump = {"state": "previously-inactive"}
    elif not initial["samples"]:
        dump = {"state": "no-active-sampled-execution", "observed": f["collection"]}
    else:
        samples = {
            entry["id"]: int(entry["sequence"] or 0) for entry in initial["samples"]
        }
        ids = ",".join("'%s'::uuid" % uuid.UUID(k) for k in samples)
        until = time.monotonic() + 90
        while True:
            q = f"""SELECT jsonb_build_object('at',clock_timestamp(),'samples',jsonb_agg(to_jsonb(x))) FROM
                (SELECT j.id,j.status,(SELECT max(sequence) FROM progressive_worker_reports r WHERE r.sim_job_id=j.id) AS sequence
                FROM sim_jobs j WHERE j.id IN ({ids}))x"""
            obs = audit.query("worker", q + ";")[0]
            advanced = [
                x["id"]
                for x in obs["samples"] or []
                if int(x["sequence"] or 0) > samples[x["id"]]
            ]
            if advanced or time.monotonic() >= until:
                break
            time.sleep(3)
        dump = {
            "state": "observed-new-report"
            if advanced
            else "services-restored-no-new-sampled-report",
            "advanced": advanced,
            "observed": obs,
        }
    host.dump(directory / "collection.json", dump)
    hub = authoritative(f)
    host.dump(directory / "authority-after.json", hub)


def transaction(state, directory, *, recovery=False, restart_failed_history_pair=False):
    if restart_failed_history_pair and not recovery:
        raise ValueError("History-pair restart requires recovery of an existing run")
    save = lambda: host.dump(directory / "operator.json", state)
    CONTROL.mkdir(parents=True, mode=0o700, exist_ok=True)
    marker = CONTROL / "active-rewrite.json"
    with (CONTROL / ".operator.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if (
            marker.exists()
            and json.loads(marker.read_text()).get("run") != state["run"]
        ):
            raise RuntimeError(
                "Recover the previous operator run before starting another: "
                + str(marker)
            )
        if recovery:
            if not restart_failed_history_pair and any(
                not attempt.get("completedAt")
                for attempt in state.get("failedHistoryPairRecoveries", [])
            ):
                raise RuntimeError("Interrupted history-pair recovery requires --restart-failed-history-pair")
            recovered = None
            if restart_failed_history_pair:
                recovered = status(state)  # This opt-in never cancels or launches a server rewrite.

                def save_recovery():
                    save()
                    if not marker.exists():
                        host.dump(marker, {"run": state["run"], "directory": str(directory)})

                recover_failed_history_pair(state, save_recovery, recovered)
            elif state.get("submissionIntent"):
                recovered = recover_host(state)
            restore_units(state, save, recovered=recovered)
            verify_restarted_checkpoints(state, save)
            marker.unlink(missing_ok=True)
            if state.get("submissionIntent"):
                collect(state, directory)
            verify_collection(state, directory)
            return
        save()
        files = {n: (HERE / n).read_text() for n in FILES}
        state["fileHashes"] = {
            k: hashlib.sha256(v.encode()).hexdigest() for k, v in files.items()
        }
        remote, _ = location(state)
        ssh(
            HOST,
            ["python3", "-B", "-c", STAGE, remote],
            json.dumps({"plan": state, "files": files}),
        )
        save()
        host.dump(marker, {"run": state["run"], "directory": str(directory)})
        try:
            if (directory / "operator-cancel.json").exists():
                raise InterruptedError("Cancelled before pause")
            freeze_units(state, save)
            if (directory / "operator-cancel.json").exists():
                raise InterruptedError("Cancelled before submission")
            state["submissionIntent"] = True
            save()
            launch(state)
            s = await_host(state, state["maintenanceSeconds"] + 330, guard=True)
            if not s["result"] or s["result"].get("exit") != "0":
                raise RuntimeError("The server rewrite did not finish successfully")
        finally:
            with cleanup_signals():
                # If SSH is unavailable the remote unit retains its independent
                # deadline. Its original container restoration must be confirmed
                # before releasing external writers. The marker names recovery.
                if state.get("submissionIntent"):
                    recover_host(state)
                try:
                    restore_units(state, save)
                    verify_restarted_checkpoints(state, save)
                    marker.unlink(missing_ok=True)
                finally:
                    if state.get("submissionIntent"):
                        collect(state, directory)
                        if not state["touched"]:
                            verify_collection(state, directory)
        if not (directory / "space-result.json").exists():
            raise RuntimeError("Missing verified post-rewrite physical result")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--execute", action="store_true")
    mode.add_argument("--recover", type=Path, metavar="RUN_DIR")
    mode.add_argument("--cancel", type=Path, metavar="RUN_DIR")
    mode.add_argument("--status", type=Path, metavar="RUN_DIR")
    parser.add_argument(
        "--restart-failed-history-pair", action="store_true",
        help="with --recover only: restart the proven delayed failed attempt-history watcher and its exact stopped backup dependency",
    )
    parser.add_argument(
        "--run-dir", type=Path, help="new private directory for an authorized execution"
    )
    parser.add_argument(
        "--output", type=Path, help="local JSON for read-only feasibility"
    )
    parser.add_argument(
        "--checkpointed-units",
        type=Path,
        metavar="FILE",
        help="operator JSON mapping persistent SSH archive services to their checkpoint and optional progress receipt paths",
    )
    parser.add_argument(
        "--unit",
        action="append",
        default=[],
        help="additional operator user service/timer which writes to HZ",
    )
    parser.add_argument(
        "--all-report-bytes",
        action="store_true",
        help="also rehash every complete inline report body during both proofs; budget these additional reads",
    )
    parser.add_argument(
        "--sample-identity",
        action="store_true",
        help="time exact row hashing on a bounded worker heap sample",
    )
    parser.add_argument(
        "--replacement-bytes",
        type=int,
        help="reviewed packed replacement bound including indexes; also measures live report sizes",
    )
    parser.add_argument(
        "--wal-bytes",
        type=int,
        help="additional retained WAL budget on the same volume",
    )
    parser.add_argument(
        "--growth-bytes",
        type=int,
        help="reviewed other filesystem consumption during this pause",
    )
    parser.add_argument(
        "--stop-free-bytes",
        type=int,
        default=8 * GIB,
        help="minimum operating/cancellation reserve",
    )
    parser.add_argument("--rewrite-seconds", type=int, default=5400)
    parser.add_argument(
        "--toast-only",
        action="store_true",
        help="rewrite only the report table's TOAST heap and chunk index through its fixed parent name",
    )
    parser.add_argument(
        "--identity-seconds",
        type=int,
        default=1800,
        help="deadline for each full scientific fingerprint",
    )
    args = parser.parse_args()
    if args.restart_failed_history_pair and not args.recover:
        parser.error("--restart-failed-history-pair requires --recover RUN_DIR")
    os.umask(0o077)
    if args.cancel or args.recover or args.status:
        path = (args.cancel or args.recover or args.status).resolve()
        state = json.loads((path / "operator.json").read_text())
        if args.status:
            print(
                json.dumps(
                    {
                        "server": status(state),
                        "operatorPaused": state["touched"],
                        "run": state["run"],
                    }
                )
            )
        elif args.cancel:
            host.dump(path / "operator-cancel.json", {"requestedAt": time.time()})
            if state.get("submissionIntent"):
                cancel(state)
        else:
            transaction(state, path, recovery=True, restart_failed_history_pair=args.restart_failed_history_pair)
        return
    if not (
        1 <= args.rewrite_seconds <= 86400
        and 1 <= args.identity_seconds <= 86400
        and args.stop_free_bytes > 0
        and (args.growth_bytes is None or args.growth_bytes >= 0)
        and all(x is None or x > 0 for x in (args.replacement_bytes, args.wal_bytes))
    ):
        parser.error("Invalid rewrite, space or time bounds")
    if args.execute != bool(args.run_dir) or (args.execute and args.output):
        parser.error("--execute requires a new --run-dir; --output is for dry runs")
    state = make_plan(args)
    if args.output:
        with args.output.open("x") as f:
            json.dump(state, f, indent=2)
            f.write("\n")
    print(
        json.dumps(
            {
                "mode": "execute" if args.execute else "read-only",
                "table": host.TABLE,
                "workspace": state["workspace"],
                "authority": state["authority"],
                "localLeases": state["worker"]["database"]["leases"],
                "pauseSeconds": state["remainingWorkSeconds"],
                "identitySample": state["worker"].get("identitySample"),
                "toastProofSample": state["worker"].get("toastProofSample"),
                "solverProcesses": state["worker"]["solverProcesses"],
                "ingress": state["worker"]["ingress"],
                "operatorUnits": len(state["units"]),
                "refusals": state["refusals"],
            }
        ),
        flush=True,
    )
    if not args.execute:
        return
    if state["refusals"]:
        raise SystemExit("Preflight refused before the pause")
    directory = args.run_dir.resolve()
    directory.mkdir(mode=0o700)
    state["run"] = uuid.uuid4().hex
    transaction(state, directory)


if __name__ == "__main__":

    def interrupted(*_):
        raise KeyboardInterrupt("Operator interrupted")

    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGHUP, interrupted)
    main()
