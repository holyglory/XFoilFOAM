"""JUnit-format fixtures for the coverage gate; no application or database work."""
from __future__ import annotations

from copy import deepcopy
import os
from pathlib import Path
import subprocess
import sys
import xml.etree.ElementTree as ET

import pytest


CHECKER = Path(__file__).with_name("verify-stalled-campaign-coverage.py")
DRIVER = Path(__file__).with_name("check-stalled-campaign-recovery.sh")
ROOT = Path(__file__).resolve().parents[2]


def diagnostic_report() -> ET.Element:
    suite = ET.Element("testsuite", name="isolated Vitest-format fixture")
    names = [
        "keeps exact original UTF-8 bytes distinct from literal escape sequences",
        "refuses producer-key collisions and lossy string conversions",
        "MUST-CATCH: more than eight poison failures cannot consume every running-partial slot",
        *(f"closes only cutoff-matched, stopped, delivery-settled local ownership ({i})" for i in range(3)),
    ]
    for name in names:
        ET.SubElement(suite, "testcase", classname="test/format-fixture.test.ts", name=name)
    return suite


def verify(tmp_path: Path, suite: ET.Element, profile="diagnostics"):
    report = tmp_path / "report.xml"
    ET.ElementTree(suite).write(report, encoding="utf-8")
    result = subprocess.run([sys.executable, str(CHECKER), profile, str(report)],
                            capture_output=True, text=True, timeout=15)
    return result, ET.parse(tmp_path / "coverage.xml").getroot()


def test_realistic_vitest_names_satisfy_required_coverage(tmp_path):
    result, coverage = verify(tmp_path, diagnostic_report())
    assert result.returncode == 0, result.stderr
    assert coverage.get("failures") == "0"


@pytest.mark.parametrize("missing_kind", ["absent", "skipped", "failure", "error"])
def test_unexecuted_or_failed_required_cases_never_count_as_passes(tmp_path, missing_kind):
    suite = diagnostic_report()
    case = suite[0]
    if missing_kind == "absent":
        suite.remove(case)
    else:
        ET.SubElement(case, missing_kind)
    result, coverage = verify(tmp_path, suite)
    assert result.returncode == 1
    failed = [case.get("name") for case in coverage if case.find("failure") is not None]
    assert "native-codec" in failed


def test_duplicate_report_entries_cannot_replace_distinct_required_cases(tmp_path):
    suite = diagnostic_report()
    suite.remove(suite[-1])
    suite.remove(suite[-1])
    suite.extend([deepcopy(suite[-1]), deepcopy(suite[-1])])
    result, coverage = verify(tmp_path, suite)
    assert result.returncode == 1
    assert coverage.find("testcase[@name='terminal-mirror-signatures']/failure") is not None


def test_intentionally_unselected_unrelated_tests_may_be_skipped(tmp_path):
    suite = diagnostic_report()
    unrelated = ET.SubElement(suite, "testcase", name="unrelated selected-file fixture")
    ET.SubElement(unrelated, "skipped")
    result, _ = verify(tmp_path, suite)
    assert result.returncode == 0


def test_pytest_module_classnames_supply_file_identity(tmp_path):
    suite = ET.Element("testsuite", name="pytest-format fixture")
    ET.SubElement(suite, "testcase", classname="tests.test_retention", name="test_retained_originals")
    ET.SubElement(suite, "testcase", classname="tests.test_evidence_archive_verify_api", name="test_authenticated_bytes")
    result, _ = verify(tmp_path, suite, "engine-evidence")
    assert result.returncode == 0


@pytest.mark.parametrize("contents", [None, "not valid XML"])
def test_unreadable_junit_produces_a_failed_coverage_receipt(tmp_path, contents):
    report = tmp_path / "report.xml"
    if contents is not None:
        report.write_text(contents)
    result = subprocess.run([sys.executable, str(CHECKER), "diagnostics", str(report)],
                            capture_output=True, text=True, timeout=15)
    assert result.returncode == 1
    assert int(ET.parse(tmp_path / "coverage.xml").getroot().get("failures")) > 0


@pytest.mark.parametrize("captured_source", [False, True])
def test_driver_source_resolution_does_not_depend_on_snapshot_git_metadata(tmp_path, captured_source):
    if captured_source:
        package = tmp_path / "src" / "airfoilfoam"
        package.mkdir(parents=True)
        (package / "__init__.py").write_text("# Isolated import-location fixture.\n")
    environment = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    result = subprocess.run(["/bin/bash", str(DRIVER), "not-a-profile"], cwd=tmp_path,
                            env=environment, capture_output=True, text=True, timeout=15)
    assert result.returncode != 0
    if captured_source:
        assert "Unknown recovery check profile" in result.stderr
    else:
        assert "imports must resolve from the captured checkout" in result.stderr
