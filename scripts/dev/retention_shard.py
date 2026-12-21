"""Partition native retention cases while Coordinator owns admission and limits."""
from __future__ import annotations

import hashlib

import pytest


SHARDS = 3

# Group by the module-scoped fixture parameter, never by the fault or
# compacted/inline variant. In t20261220T223109Z-d28274 the first heartbeat
# cases on native-0/2 took 160-172s each, then 3-4s for the next checks.
# Hashing every node built those two catalogs five times across the shards.
# The six smaller parameters cost 22-32s each on first use on both shards.
# Their remaining JUnit totals (excluding all eight groups) were 833s and
# 1001s. Give 0 the larger share and leave 1, already the slowest shard in
# t20261220T050238Z-4cb0f6 before the heartbeat cases, its other work.
_FIXTURE_SHARDS = (
    ("cancelled_heartbeat_catalog_contract", 329, 0),
    ("cancelled_heartbeat_catalog_contract", 330, 2),
    ("cancelled_replay_contract", (3, 1), 0),
    ("cancelled_replay_contract", (1, 2), 2),
    ("cancelled_multiple_catalog_contract", 2, 0),
    ("cancelled_multiple_catalog_contract", 3, 0),
    ("cancelled_released_cell_contract", False, 0),
    ("cancelled_released_cell_contract", True, 0),
)


def _bucket(item: pytest.Item) -> int:
    if item.nodeid.startswith("tests/test_retention.py::"):
        params = getattr(getattr(item, "callspec", None), "params", {})
        for fixture, expected, shard in _FIXTURE_SHARDS:
            actual = params.get(fixture)
            if type(actual) is type(expected) and actual == expected:
                return shard
    return int.from_bytes(hashlib.sha256(item.nodeid.encode()).digest()[:8], "big") % SHARDS


def pytest_addoption(parser):
    parser.getgroup("closed-retention").addoption(
        "--closed-retention-shard", type=int, choices=range(SHARDS), default=None,
    )


@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(config, items):
    shard = config.getoption("--closed-retention-shard")
    if shard is None or shard not in range(SHARDS):
        raise pytest.UsageError("A declared closed-retention shard is required")
    selected, deselected = [], []
    for item in items:
        (selected if _bucket(item) == shard else deselected).append(item)
    if not selected:
        raise pytest.UsageError("The declared closed-retention shard has no cases")
    config.hook.pytest_deselected(items=deselected)
    items[:] = selected
