"""Partition native retention cases while Coordinator owns admission and limits."""
from __future__ import annotations

import hashlib

import pytest


SHARDS = 3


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
        bucket = int.from_bytes(hashlib.sha256(item.nodeid.encode()).digest()[:8], "big") % SHARDS
        (selected if bucket == shard else deselected).append(item)
    if not selected:
        raise pytest.UsageError("The declared closed-retention shard has no cases")
    config.hook.pytest_deselected(items=deselected)
    items[:] = selected
