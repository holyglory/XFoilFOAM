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


def completion_campaign_report() -> ET.Element:
    suite = ET.Element("testsuite", name="Vitest campaign completion fixture")
    # Independent journey names: deleting a requirement from the verifier must
    # fail its must-catch test, rather than silently deleting the test's input.
    names = [
        "completion-aware precise closes the exact two-angle grid",
        "completion-aware precise refuses incomplete, incompatible and guarded remainders",
        "completion-aware precise bounds indexed discovery",
        "completion-aware precise registered dispatch preserves budgets",
        "alternates measured operator-requeued steady repairs",
        "gives required low initial FAST retries",
        "keeps a reserved low initial FAST retry batch",
        "prioritizes untouched initial fast anchors",
        "inherits priority on new-profile enrollment",
        "claims multiple precise units in order (ordinary)",
        "claims multiple precise units in order (retry)",
        "preserves candidate-prefix eligibility",
        "ingests native NUL failure diagnostics (stage 2)",
        "ingests native NUL failure diagnostics (stage 3)",
        "polls long-unpolled and incremental jobs",
        "keeps exact checkpoint ownership remote source=false",
        "keeps exact checkpoint ownership remote source=true",
        "uses the effective stage for remote low precise",
        "uses the effective stage for remote existing high",
        "admits one exact saved-case FAST continuation",
        "continues one bounded precise full-URANS case",
        "reconciles budget stops without releasing work",
        "reopens only settled FAST budget gaps",
        "refuses FAST budget extension with three ordinary attempts",
        "progressive remote dispatch composes only after authenticated capabilities",
        "prefers one complete registered short-work group",
        "keeps campaign coverage tied to stored predictions and each current target scope",
        "opens the precise grid only after bounded fast work closes",
        "waits for a refreshed fit without starving a different ready campaign",
        "closes settled fast anchors without a NeuralFoil prior (local)",
        "closes settled fast anchors without a NeuralFoil prior (remote)",
        "progressive remote dispatch pins one exact request",
    ]
    for name in names:
        ET.SubElement(suite, "testcase", classname="test/campaign-profile-enrollment.test.ts", name=name)
    return suite


def test_campaign_gate_requires_executed_completion_and_existing_priority_journeys(tmp_path):
    result, coverage = verify(tmp_path, completion_campaign_report(), "campaign")
    assert result.returncode == 0, result.stderr
    assert coverage.get("failures") == "0"


@pytest.mark.parametrize("missing_kind", ["absent", "skipped", "failure", "error"])
@pytest.mark.parametrize("index", range(12))
def test_campaign_gate_refuses_missing_completion_or_policy_evidence(tmp_path, missing_kind, index):
    suite = completion_campaign_report()
    case = suite[index]
    if missing_kind == "absent":
        suite.remove(case)
    else:
        ET.SubElement(case, missing_kind)
    result, coverage = verify(tmp_path, suite, "campaign")
    assert result.returncode == 1
    assert int(coverage.get("failures")) > 0


def steady_media_report() -> ET.Element:
    suite = ET.Element("testsuite", name="Vitest steady recovery fixture")
    names = ["recovers unclassified ingested precise steady evidence through first archive media repair and regular stable-ID public reads",
             "retries precise steady publication after real review-lock contention without rerendering or changing solver allowances"]
    names += [f"requires authenticated archived signed steady sources prepared before publication ({scenario})"
              for scenario in ("prepared", "missing-reader", "corrupt-bytes")]
    names += [f"keeps unproved steady precise evidence distinct and grants no URANS allowance ({scenario})"
              for scenario in ("missing", "malformed", "coefficient-mismatch", "legacy-absent")]
    names += [f"bounds ingested steady classification to current unowned scope ({scenario})"
              for scenario in ("old-plan", "old-epoch", "new-owner", "newer-attempt")]
    names += [f"refuses exact steady recovery after guarded proof changes and retains evidence ({scenario})"
              for scenario in ("missing-media", "wrong-media", "exclude", "defer", "old-plan", "old-epoch", "newer-raw", "newer-attempt",
                               "new-owner", "competing-promise", "live-ingestion", "wrong-condition", "wrong-target", "wrong-recipe", "changed-signed-request",
                               "revoked-sender", "unsigned-source", "wrong-receipt", "missing-stop", "changed-stop", "wrong-archive-generation",
                               "missing-archive-member", "changed-hold", "stale-classification", "public-disqualification")]
    for name in names:
        ET.SubElement(suite, "testcase", classname="test/media-repair.test.ts", name=name)
    ET.SubElement(suite, "testcase", classname="test/media-repair-worker-policy.test.ts", name="worker policy")
    return suite


def test_media_gate_requires_the_complete_steady_public_and_negative_journeys(tmp_path):
    result, coverage = verify(tmp_path, steady_media_report(), "media")
    assert result.returncode == 0, result.stderr
    assert coverage.get("failures") == "0"


@pytest.mark.parametrize("missing_kind", ["absent", "skipped", "failure", "error"])
@pytest.mark.parametrize("index", [0, 1, 2, 3, 5, 9, -2])
def test_media_gate_refuses_missing_steady_positive_proof_scope_or_public_downgrade(tmp_path, missing_kind, index):
    suite = steady_media_report()
    case = suite[index]
    if missing_kind == "absent":
        suite.remove(case)
    else:
        ET.SubElement(case, missing_kind)
    result, coverage = verify(tmp_path, suite, "media")
    assert result.returncode == 1
    assert int(coverage.get("failures")) > 0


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
