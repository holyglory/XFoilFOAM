"""Run one native archive-reclaim case in the Coordinator scratch wrapper."""
from __future__ import annotations

import os
from pathlib import Path
import shutil
import sys

import pytest


STORE = "tests/test_evidence_store.py"
BROKERED = "tests/test_brokered_reclaim_running_job.py"
APT = "tests/test_ubuntu_apt_https.py"
DEPLOY = "tests/test_remote_solver_2606_deploy.py"


def evidence_case(item):
    # Keep both slow pairs of registered, generation-pinned restores separate.
    # Classify the collected parameters, independent of order and display IDs.
    name = getattr(item, "originalname", None) or item.name
    if name.startswith("test_raw_ack_legacy_capture_"):
        return "watchdog" if item.callspec.params["watchdog"] else "ack"
    # Keep the installation and empty-scratch import controls with the store
    # checks so they can be verified without another full raw capture.
    if "bootstrap" in name or name.startswith("test_raw_node_preload_"):
        return "store"
    return "raw" if name.startswith("test_raw_") else "store"


class EvidenceSelection:
    def __init__(self, case):
        self.case = case

    @pytest.hookimpl(trylast=True)
    def pytest_collection_modifyitems(self, config, items):
        keep, other = [], []
        for item in items:
            if item.path.name != Path(STORE).name or evidence_case(item) == self.case:
                keep.append(item)
            else:
                other.append(item)
        if not any(item.path.name == Path(STORE).name for item in keep):
            raise pytest.UsageError(f"No evidence-store tests for {self.case}")
        config.hook.pytest_deselected(items=other)
        items[:] = keep


def main(args):
    if not os.environ.get("DEVCOORDINATOR_RUN_ID") or not os.environ.get("DATABASE_URL"):
        raise SystemExit("Native reclaim requires Coordinator PostgreSQL")
    if not shutil.which("node"):
        raise SystemExit("Native reclaim requires the Node interoperability checks")
    diagnostics = Path(os.environ["DEVCOORDINATOR_DIAGNOSTICS_DIR"])
    scratch = Path(os.environ["TMPDIR"])
    plugins = []
    if args == ["brokered"]:
        # Always collect this entire file, including the manual release journey.
        files = [BROKERED]
    elif args in (["store"], ["store", "deploy"], ["raw"], ["ack"], ["watchdog"]):
        files = [STORE]
        if args[0] == "store":
            files.append(APT)
            if args == ["store", "deploy"]:
                files.append(DEPLOY)
        plugins.append(EvidenceSelection(args[0]))
    else:
        raise SystemExit("Unknown native reclaim case")

    print(f"Native reclaim {args[0]} local_tmpfs={scratch.parent == Path('/tmp')} "
          f"files={','.join(files)}", flush=True)
    # Verbose progress identifies a failing or stalled node before the final
    # report. Keep stdout/stderr capture and a distinct cache for each case.
    return pytest.main([
        "-v", "--durations=10", "-o", f"cache_dir={scratch / 'pytest-cache'}",
        f"--junitxml={diagnostics / 'report.xml'}", *files,
    ], plugins=plugins)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
