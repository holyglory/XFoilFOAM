"""Require executed JUnit coverage, including cases hidden behind test filters."""
from __future__ import annotations

import json
from pathlib import Path
import re
import sys
import xml.etree.ElementTree as ET


REQUIRED = {
    "campaign": [
        ("nul-rans", r"ingests native NUL failure diagnostics.*\(stage 2\)", 1),
        ("nul-urans", r"ingests native NUL failure diagnostics.*\(stage 3\)", 1),
        ("aged-polls", r"polls long-unpolled and incremental jobs", 1),
        ("checkpoint-local", r"keeps exact checkpoint ownership.*remote source=false", 1),
        ("checkpoint-remote", r"keeps exact checkpoint ownership.*remote source=true", 1),
        ("effective-stage-lifecycle", r"uses the effective stage for remote", 2),
        ("fast-saved-continuation", r"admits one exact saved-case FAST continuation", 1),
        ("precise-saved-continuation", r"continues one bounded precise full-URANS case", 1),
        ("physical-stop-budget", r"reconciles budget stops without releasing work", 1),
        ("fast-budget-eligibility", r"reopens only settled FAST budget gaps", 1),
        ("ordinary-attempt-ceiling", r"refuses FAST budget extension with three ordinary attempts", 1),
        ("registered-capabilities", r"progressive remote dispatch composes only after authenticated capabilities", 1),
        ("registered-short-work", r"prefers one complete registered short-work group", 1),
        ("durable-stage-coverage", r"keeps campaign coverage tied to stored predictions and each current target scope", 1),
        ("durable-precise-stage", r"opens the precise grid only after bounded fast work closes", 1),
        ("durable-fit-barrier", r"waits for a refreshed fit without starving a different ready campaign", 1),
        ("fast-close-without-prior", r"closes settled fast anchors without a NeuralFoil prior", 2),
        ("exact-remote-dispatch", r"progressive remote dispatch pins one exact request", 1),
    ],
    "stage-selection": [
        ("catalog-independent-selection", r"keeps campaign preselection independent of a large evidence catalog while preserving linked-fit priority", 1),
        ("physically-stopped-gap", r"settles physically stopped benchmark gaps with exhausted measured angles beside 8,208 open precise units", 1),
        ("immutable-stage-closure", r"appends immutable stage-[23] closure history after the same units are reopened", 2),
    ],
    "unused-checkpoint": [
        ("original-allocation", r"previews read-only, then reuses exactly the original allocation and preserves all evidence and billing", 1),
        ("concurrent-exact-replay", r"serializes concurrent explicit uses into one rearm and one exact replay", 1),
        ("normal-stage-three-claim", r"uses the normal stage-three claim on the original host with a fresh token and the same remaining allowance", 1),
        ("original-source-host", r"derives remote source authority from the original verified source rather than the failed child's host", 1),
        ("local-usability-required", r"requires a separately retained local usability check and refuses an archive-only assertion", 1),
        ("signed-accounting-refusal", r"refuses a correctly signed earlier work report even when the last report and persisted accounting say zero", 1),
    ],
    "diagnostics": [
        ("native-codec", r"keeps exact original UTF-8 bytes distinct", 1),
        ("codec-refusal", r"refuses producer-key collisions", 1),
        ("bounded-reconcile", r"more than eight poison failures cannot consume every running-partial slot", 1),
        ("terminal-mirror-signatures", r"closes only cutoff-matched, stopped, delivery-settled local ownership", 3),
    ],
    "authority": [
        ("local-job-filter", r"progressive-cfd-jobs", 1),
        ("remote-admission", r"progressive-remote-admission", 1),
        ("admission-transitions", r"admission-predicate-transitions", 1),
        ("retention-filter", r"closed-progressive-retention", 1),
    ],
    "registered-retention": [
        ("registered-volume-readers", r"retires an unstaged native report through its independent hub generation and both registered volume readers", 2),
        ("registered-shared-objects", r"restores both shared hub objects on HZ and keeps only referenced SQL payloads", 2),
    ],
    "restart-retention": [
        ("exact-worker-custody", r"authenticates exact worker ownership and requests only checkpoint stripping", 1),
        ("complete-receipts", r"requires the complete validated set even when only one receipt is reported unknown", 1),
        ("registered-owner-wire", r"registered-retention-owner", 1),
    ],
    "media": [
        ("persistent-media-repair", r"media-repair\.test", 1),
        ("media-worker-policy", r"media-repair-worker-policy", 1),
    ],
    "engine": [
        ("compressible-live-archives", r"test_compressible_continuation_preserves_original_restart_inputs", 18),
        ("missing-original-inputs", r"test_compressible_continuation_rejects_missing_original_restart_inputs", 34),
        ("incomplete-fields", r"test_compressible_continuation_rejects_incomplete_checkpoint_fields", 6),
        ("wrong-case-solver", r"test_compressible_continuation_rejects_wrong_case_solver", 12),
        ("missing-solver-intent", r"test_continuation_never_infers_solver_intent_from_case_properties", 6),
        ("unchanged-physical-stage", r"test_compressible_continuation_rejects_changed_stage_or_energy_recipe", 8),
        ("actual-resume-and-history", r"test_resume_restarts_from_latest_time_and_merges_both_segments", 4),
        ("shared-case-budget", r"test_initialization_retries_and_transient_share_one_budget", 1),
        ("compressible-dictionaries", r"test_compressible_case", 1),
        ("compressible-execution", r"test_compressible_execution", 1),
        ("march-stop", r"test_march_guard", 1),
        ("steady-hold-resume", r"test_rans_hold_continuation", 1),
    ],
    "engine-evidence": [
        ("retained-originals", r"test_retention", 1),
        ("authenticated-archive-api", r"test_evidence_archive_verify_api", 1),
    ],
}


def main() -> int:
    profile, report_name = sys.argv[1:]
    required = REQUIRED[profile]
    report = Path(report_name)
    passed = set()
    parse_error = None
    try:
        if report.stat().st_size > 16 * 1024 * 1024:
            raise ValueError("JUnit report exceeds coverage-reader bound")
        root = ET.parse(report).getroot()
        for case in root.iter("testcase"):
            if not any(case.find(tag) is not None for tag in ("skipped", "failure", "error")):
                passed.add(" ".join((case.get("classname", ""), case.get("name", ""))))
    except (OSError, ValueError, ET.ParseError) as error:
        parse_error = str(error)
    rows = [(name, minimum, sorted(case for case in passed if re.search(pattern, case)))
            for name, pattern, minimum in required]
    missing = [name for name, minimum, matches in rows if len(matches) < minimum]
    suite = ET.Element("testsuite", name=f"required recovery coverage: {profile}",
                       tests=str(len(rows)), failures=str(len(missing)))
    for name, minimum, matches in rows:
        case = ET.SubElement(suite, "testcase", classname="required-recovery-coverage", name=name)
        if len(matches) < minimum:
            failure = ET.SubElement(case, "failure", message=f"Required {minimum} executed passes; found {len(matches)}")
            failure.text = parse_error or "Required regression was absent, skipped, or failed. Inspect report.xml."
        ET.SubElement(case, "system-out").text = json.dumps({"matched_passes": len(matches), "examples": matches[:4]})
    ET.ElementTree(suite).write(report.with_name("coverage.xml"), encoding="utf-8", xml_declaration=True)
    print(json.dumps({"profile": profile, "required_coverage_passed": not missing,
                      "missing": missing, "observed_passed_tests": len(passed)}))
    return 1 if missing else 0


if __name__ == "__main__":
    raise SystemExit(main())
