"""Coverage and test-driver fixtures; no application or database work."""
from __future__ import annotations

from copy import deepcopy
from functools import lru_cache
import importlib.util
import json
import os
from pathlib import Path
import re
import shlex
import signal
import stat
import subprocess
import sys
import tomllib
from types import SimpleNamespace
import xml.etree.ElementTree as ET

import pytest


CHECKER = Path(__file__).with_name("verify-stalled-campaign-coverage.py")
DRIVER = Path(__file__).with_name("check-stalled-campaign-recovery.sh")
ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def scratch_wrapper():
    spec = importlib.util.spec_from_file_location("test_scratch_wrapper", DRIVER.with_name("run-test-scratch.py"))
    wrapper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(wrapper)
    return wrapper


@pytest.fixture
def scratch_environment(tmp_path, monkeypatch):
    configured, fallback, diagnostics, evidence = [tmp_path / name for name in (
        "configured scratch", "local tmpfs fixture", "diagnostics", "evidence")]
    for path in (configured, fallback, diagnostics, evidence):
        path.mkdir()
        (path / "existing").write_text("keep these existing bytes")
    for key, value in {
        "TMPDIR": configured,
        "DEVCOORDINATOR_RUN_ID": "test-driver-fixture",
        "DEVCOORDINATOR_DIAGNOSTICS_DIR": diagnostics,
        "DEVCOORDINATOR_EVIDENCE_DIR": evidence,
    }.items():
        monkeypatch.setenv(key, str(value))
    return configured, fallback, diagnostics, evidence


@pytest.mark.parametrize("total,reserve", [(100, 10), (10, 4)])
@pytest.mark.parametrize("delta", [-1, 0, 1])
def test_scratch_requires_real_free_bytes_above_archive_reserve(scratch_wrapper, monkeypatch, tmp_path, total, reserve, delta):
    gib = 1024**3
    monkeypatch.setattr(scratch_wrapper.shutil, "disk_usage", lambda path: SimpleNamespace(
        total=total * gib, free=(reserve + 1) * gib + delta))
    assert scratch_wrapper.has_archive_reserve(tmp_path) is (delta >= 0)


@pytest.mark.parametrize("configured_defect", [None, "reserve", "default-acl"])
@pytest.mark.parametrize("exit_status", [0, 19, -signal.SIGTERM])
def test_scratch_scopes_children_keeps_diagnostics_and_cleans_only_owned_fixtures(
    scratch_wrapper, scratch_environment, monkeypatch, capfd, configured_defect, exit_status,
):
    configured, fallback, diagnostics, evidence = scratch_environment
    gib = 1024**3
    def usage(path):
        low = configured_defect == "reserve" and Path(path).is_relative_to(configured)
        return SimpleNamespace(total=100 * gib, free=(9 if low else 40) * gib)
    monkeypatch.setattr(scratch_wrapper.shutil, "disk_usage", usage)
    def attributes(path):
        if Path(path) == configured:
            return (["system.posix_acl_default"] if configured_defect == "default-acl"
                    else ["system.posix_acl_access", "user.fixture-parent"])
        return []
    monkeypatch.setattr(scratch_wrapper.os, "listxattr", attributes)
    def local_tmpfs():
        assert configured_defect, "healthy configured scratch must stay preferred"
        return fallback
    monkeypatch.setattr(scratch_wrapper, "local_tmpfs", local_tmpfs)
    parent_environment = {key: os.environ.get(key) for key in ("TMPDIR", "PYTEST_DEBUG_TEMPROOT")}
    probe = '''
import json, os, stat, subprocess, sys, tempfile
from pathlib import Path
scratch = Path(tempfile.gettempdir())
(scratch / "short-lived input").write_bytes(b"fixture bytes")
child = subprocess.check_output([sys.executable, "-c",
    "import json,os,tempfile; print(json.dumps([tempfile.gettempdir(),os.environ['PYTEST_DEBUG_TEMPROOT']]))"], text=True)
diagnostics = Path(os.environ["DEVCOORDINATOR_DIAGNOSTICS_DIR"])
(diagnostics / "report.xml").write_text("unchanged diagnostic bytes")
(diagnostics / "scratch.json").write_text(json.dumps({
    "scratch": str(scratch), "child": json.loads(child), "argument": sys.argv[2],
    "mode": stat.S_IMODE(scratch.stat().st_mode), "owner": scratch.stat().st_uid,
    "evidence": os.environ["DEVCOORDINATOR_EVIDENCE_DIR"], "cwd": str(Path.cwd()),
}))
print("test stdout", flush=True)
print("test stderr", file=sys.stderr, flush=True)
if int(sys.argv[1]) < 0:
    os.kill(os.getpid(), -int(sys.argv[1]))
sys.exit(int(sys.argv[1]))
'''
    seen = []
    for _ in range(2):
        assert scratch_wrapper.run([sys.executable, "-c", probe, str(exit_status), "argument with spaces"],
                                   tmpfs_fallback=True) == exit_status
        captured = capfd.readouterr()
        assert (captured.out, captured.err) == ("test stdout\n", "test stderr\n")
        observed = json.loads((diagnostics / "scratch.json").read_text())
        scratch = Path(observed["scratch"])
        assert scratch.parent == (fallback if configured_defect else configured)
        assert scratch.name.startswith(f"xfoilfoam-test-{os.getpid()}-")
        assert observed["child"] == [str(scratch), str(scratch)]
        assert observed["argument"] == "argument with spaces"
        assert observed["mode"] == 0o700 and observed["owner"] == os.geteuid()
        assert observed["evidence"] == str(evidence) and observed["cwd"] == str(Path.cwd())
        assert not scratch.exists()
        assert (diagnostics / "report.xml").read_text() == "unchanged diagnostic bytes"
        assert {key: os.environ.get(key) for key in parent_environment} == parent_environment
        seen.append(scratch)
    assert seen[0] != seen[1]
    for path in scratch_environment:
        assert (path / "existing").read_text() == "keep these existing bytes"
    assert sorted(path.name for path in configured.iterdir()) == ["existing"]
    assert sorted(path.name for path in fallback.iterdir()) == ["existing"]


@pytest.mark.parametrize("failure", ["not-authorized", "fallback-acl", "lost-acl",
                                     "configured-probe-denied", "fallback-probe-denied", "scratch-probe-denied"])
def test_scratch_refuses_inherited_acl_and_inspection_failures_before_launch(
    scratch_wrapper, scratch_environment, monkeypatch, failure,
):
    configured, fallback, *_ = scratch_environment
    monkeypatch.setattr(scratch_wrapper.shutil, "disk_usage", lambda path: SimpleNamespace(
        total=100 * 1024**3, free=40 * 1024**3))
    def attributes(path):
        path = Path(path)
        if path == configured:
            if failure == "configured-probe-denied":
                raise PermissionError("ACL probe refused")
            return ["system.posix_acl_default"]
        if path == fallback:
            if failure == "fallback-probe-denied":
                raise PermissionError("ACL probe refused")
            return ["system.posix_acl_default"] if failure == "fallback-acl" else []
        assert path.parent == fallback
        if failure == "scratch-probe-denied":
            raise PermissionError("ACL probe refused")
        return ["system.posix_acl_default"]  # ACL inherited during the creation race.
    monkeypatch.setattr(scratch_wrapper.os, "listxattr", attributes)
    def local_tmpfs():
        assert failure not in {"not-authorized", "configured-probe-denied"}, "must not escape the configured parent"
        return fallback
    monkeypatch.setattr(scratch_wrapper, "local_tmpfs", local_tmpfs)
    monkeypatch.setattr(scratch_wrapper.subprocess, "Popen", lambda *args, **kwargs: pytest.fail("must refuse before launch"))
    match = "ACL probe refused" if failure.endswith("probe-denied") else "default ACL"
    with pytest.raises((OSError, RuntimeError), match=match):
        scratch_wrapper.run(["must-not-launch"], tmpfs_fallback=failure != "not-authorized")
    for path in scratch_environment:
        assert sorted(child.name for child in path.iterdir()) == ["existing"]
        assert (path / "existing").read_text() == "keep these existing bytes"


@pytest.mark.parametrize("configured", [None, "relative", "missing", "file", "denied"])
def test_scratch_never_escapes_missing_or_forbidden_configured_tmpdir(
    scratch_wrapper, scratch_environment, monkeypatch, configured,
):
    parent, *_ = scratch_environment
    value = {"relative": "relative", "missing": str(parent / "missing"),
             "file": str(parent / "existing"), "denied": str(parent)}.get(configured)
    if value is None:
        monkeypatch.delenv("TMPDIR", raising=False)
    else:
        monkeypatch.setenv("TMPDIR", value)
    if configured == "denied":
        monkeypatch.setattr(scratch_wrapper.os, "access", lambda *args: False)
    monkeypatch.setattr(scratch_wrapper, "local_tmpfs", lambda: pytest.fail("must not escape configured scratch"))
    monkeypatch.setattr(scratch_wrapper.tempfile, "gettempdir", lambda: pytest.fail("no implicit tempfile fallback"))
    with pytest.raises((OSError, RuntimeError)):
        scratch_wrapper.run(["must-not-launch"], tmpfs_fallback=True)


@pytest.mark.parametrize("failure", ["not-authorized", "low-fallback", "unavailable", "lost-reserve", "launch"])
def test_scratch_refuses_unsafe_fallback_and_cleans_after_launch_errors(
    scratch_wrapper, scratch_environment, monkeypatch, failure,
):
    configured, fallback, *_ = scratch_environment
    gib = 1024**3
    def usage(path):
        enough = Path(path) == fallback or (failure != "lost-reserve" and Path(path).is_relative_to(fallback))
        return SimpleNamespace(total=100 * gib, free=(40 if enough and failure != "low-fallback" else 9) * gib)
    monkeypatch.setattr(scratch_wrapper.shutil, "disk_usage", usage)
    monkeypatch.setattr(scratch_wrapper.os, "listxattr", lambda path: [])
    monkeypatch.setattr(scratch_wrapper, "local_tmpfs", lambda: fallback)
    if failure == "not-authorized":
        monkeypatch.setattr(scratch_wrapper, "local_tmpfs", lambda: pytest.fail("fallback needs explicit authorization"))
    if failure == "unavailable":
        def denied(**kwargs):
            raise PermissionError("host forbids tmpfs scratch")
        monkeypatch.setattr(scratch_wrapper.tempfile, "mkdtemp", denied)
    def launch(*args, **kwargs):
        assert failure == "launch", "preflight must refuse before launching any tests"
        raise FileNotFoundError("test executable unavailable")
    monkeypatch.setattr(scratch_wrapper.subprocess, "Popen", launch)
    with pytest.raises((OSError, RuntimeError)):
        scratch_wrapper.run(["must-not-launch"], tmpfs_fallback=failure != "not-authorized")
    assert sorted(path.name for path in configured.iterdir()) == ["existing"]
    assert sorted(path.name for path in fallback.iterdir()) == ["existing"]


@pytest.mark.parametrize("kind", ["tmpfs", "ext4", "nfs", None])
def test_scratch_fallback_requires_real_local_tmpfs(scratch_wrapper, scratch_environment, monkeypatch, kind):
    _, fallback, *_ = scratch_environment
    root = fallback.with_name("tmpfs")
    root.mkdir()
    monkeypatch.setattr(scratch_wrapper, "TMPFS_ROOT", root)
    original = Path.read_text
    def mountinfo(path, *args, **kwargs):
        if path == Path("/proc/self/mountinfo"):
            return "" if kind is None else f"31 20 0:34 / {root} rw - {kind} tmpfs rw\n"
        return original(path, *args, **kwargs)
    monkeypatch.setattr(Path, "read_text", mountinfo)
    if kind == "tmpfs":
        assert scratch_wrapper.local_tmpfs() == root
    else:
        with pytest.raises(RuntimeError, match="mounted as local tmpfs"):
            scratch_wrapper.local_tmpfs()


@pytest.mark.parametrize("child_status,expected", [(0, 2), (19, 19)])
def test_scratch_cleanup_failure_fails_success_without_masking_child_failure(
    scratch_wrapper, scratch_environment, monkeypatch, capfd, child_status, expected,
):
    configured, *_ = scratch_environment
    monkeypatch.setattr(scratch_wrapper.shutil, "disk_usage", lambda path: SimpleNamespace(
        total=100 * 1024**3, free=40 * 1024**3))
    monkeypatch.setattr(scratch_wrapper.os, "listxattr", lambda path: [])
    def denied(path):
        assert Path(path).parent == configured and Path(path).name.startswith("xfoilfoam-test-")
        raise PermissionError("owned scratch cleanup refused")
    monkeypatch.setattr(scratch_wrapper.shutil, "rmtree", denied)
    assert scratch_wrapper.run([sys.executable, "-c", f"raise SystemExit({child_status})"]) == expected
    assert "Test scratch cleanup failed: owned scratch cleanup refused" in capfd.readouterr().err
    assert (configured / "existing").read_text() == "keep these existing bytes"


def test_scratch_cli_keeps_pytest_arguments_and_failure_status(scratch_wrapper, monkeypatch):
    command = [sys.executable, "-m", "pytest", "-q", "tests/test_retention.py", "--junitxml=/coordinator/report.xml"]
    monkeypatch.setattr(sys, "argv", ["run-test-scratch.py", "--tmpfs-fallback", "--", *command])
    def run(received, *, tmpfs_fallback):
        assert received == command and tmpfs_fallback
        return 19
    monkeypatch.setattr(scratch_wrapper, "run", run)
    assert scratch_wrapper.main() == 19


# Independent expected JUnit identities; do not derive these from REQUIRED.
R14_CASES = [
    *[("engine", f"r14-marched-initializer-{variant}", "tests.test_ladder_gate_regression",
       f"test_marched_initializer_caps_cold_and_warm_without_changing_transient[{variant}]")
      for variant in ("True-3000-None-600-600", "True-3000-1200-600-1200", "True-3000-1200-None-1200",
                      "True-400-None-600-400", "True-3000-None-None-3000", "False-3000-1200-600-3000",
                      "precalc-explicit-init-worker-cap", "precalc-explicit-init-no-worker-cap", "precalc-short-profile",
                      "precalc-primary-rans-uncapped", "precalc-single-angle", "precalc-repeated-angle",
                      "precalc-default-skips-duplicate-initializer")],
    *[("engine", f"r14-{guard}-{prefix}{variant}", "tests.test_ladder_gate_regression", f"{name}[{prefix}{variant}]")
      for guard, name, variants in (
          ("precalc-transients", "test_default_precalc_march_launches_real_per_angle_transients_and_archives",
           ("successful-initializers", "watchdog-fallback", "sigfpe-fallback", "native-rank-sigfpe-fallback")),
          ("precalc-prior-generations", "test_default_precalc_march_refuses_prior_generations_without_mutation",
           ("root-time", "rank-time", "collated-rank-time", "root-force-history", "transient-time", "angle-evidence")),
          ("precalc-next-angle-contamination", "test_default_precalc_march_refuses_contamination_before_next_angle",
           ("root-force-history", "next-transient-time", "next-angle-evidence", "rank-time")),
          ("precalc-failed-evidence", "test_default_precalc_march_keeps_failed_evidence_ineligible",
           ("mpi136", "isolation-collision", "sparse-frames")),
      ) for prefix in (("",) if guard == "precalc-next-angle-contamination" else ("precalc-", "full-"))
      for variant in variants],
    *[("engine", f"r14-{guard}-{filename}", module, f"{name}[{filename}]")
      for module, guard, name in (
          ("tests.test_divergence_watchdog", "watchdog-marker", "test_check_and_condemn_kills_case_and_writes_truthful_marker"),
          ("tests.test_divergence_watchdog", "watchdog-stale", "test_stale_coefficient_segments_are_ignored"),
          ("tests.test_media_grind_guardrails", "progress-mtime", "test_newest_progress_file_mtime_tracks_coeffs_frames_and_vtus"),
          ("tests.test_media_grind_guardrails", "progress-case", "test_active_case_progress_mtime_is_targeted_and_never_invented"),
          ("tests.test_march_guard", "march-marker", "test_heartbeat_stops_hopeless_case_and_spares_healthy_and_unarmed"),
      ) for filename in ("coefficient.dat", "coefficient_0.dat", "forceCoeffs.dat", "forceCoeffs_0.dat")],
    *[("engine", f"r14-{guard}-{stem}", module, f"{name}[{stem}]")
      for module, guard, name in (
          ("tests.test_divergence_watchdog", "watchdog-restart", "test_watchdog_restart_generation_resets_verdict_and_never_borrows_old"),
          ("tests.test_media_grind_guardrails", "progress-restart", "test_runtime_progress_follows_numbered_restart_without_borrowing_old"),
          ("tests.test_media_grind_guardrails", "progress-names", "test_progress_ignores_noncanonical_numbered_names_and_unrelated_paths"),
          ("tests.test_march_guard", "march-restart", "test_heartbeat_march_restart_generation_resets_sampling"),
      ) for stem in ("coefficient", "forceCoeffs")],
    *[("engine", f"r14-progress-links-{escape}-{stem}", "tests.test_media_grind_guardrails",
       f"test_progress_readers_never_follow_symlink_escapes[{escape}-{stem}]")
      for escape in ("file", "segment", "ancestor", "case") for stem in ("coefficient", "forceCoeffs")],
    *[("engine", f"r14-cold-retry-{variant}", "tests.test_compressible_execution",
       f"test_failed_steady_cold_retry_preserves_bytes_before_starting_clean[{variant}]")
      for variant in [f"{marched}-{failure}" for marched in (False, True) for failure in (
          "nonzero", "timeout", "seal", "verify", "layout-links", "already-upwind", "outer-seal", "outer-verify",
          "cleanup-interrupt", "loose-extra", "inner-corrupt", "remote-failure")] + ["False-material"]],
    *[("engine", f"r14-{guard}", "tests.test_rans_hold_continuation", name) for guard, name in (
        ("hold-generations", "test_force_files_choose_one_numeric_generation_and_keep_continuations"),
        ("hold-ambiguous", "test_force_files_fail_closed_on_invalid_or_ambiguous_newest"),
        ("hold-overlap", "test_force_files_skip_nonfinite_and_overlapping_segment_starts"),
    )],
    *[("engine", f"r14-{guard}", "tests.test_archive_reduction", name) for guard, name in (
        ("archive-generations", "test_archive_coefficient_members_select_only_the_current_generation"),
        ("archive-ambiguous", "test_archive_coefficient_members_refuse_ambiguous_numeric_generations"),
        ("archive-no-fallback", "test_archive_reduction_does_not_fall_back_to_an_older_generation"),
    )],
    *[("engine-evidence", f"r14-{guard}", "tests.test_retention", name) for guard, name in (
        ("retained-generation", "test_preserved_solver_samples_current_force_coefficient_generation"),
        ("retained-originals", "test_closed_historical_raw_reclaims_only_after_whole_job_proof_and_restores_original_urls"),
    )],
    ("engine-evidence", "r14-retained-measurement", "tests.test_retained_polar_measurement",
     "test_replays_canonical_over_budget_steady_suffix_and_rejects_tampering"),
    *[("force-core", f"r14-{guard}", "test/rans-hold-certificate-contract.test.ts", name) for guard, name in (
        ("core-dialects", "detects newest classic-plus-numbered force files per nested case and dialect"),
        ("core-metadata", "fails closed on duplicate numeric generations while ignoring malformed paths and metadata"),
        ("core-classification", "makes the path bit reject steady RANS without changing URANS"),
    )],
    ("force-cache", "r14-atomic-refresh", "test/polar-cache-atomicity.test.ts", "rejects ambiguous raw RANS force generations in both attempt and result refreshes"),
    ("force-fit", "r14-archived-fit", "test/progressive-fit-archived-evidence.test.ts", "rebuilds and historically replays a receipt-bearing fitted history across shorten and restore"),
    ("force-fit", "r14-over-budget-fit", "test/progressive-fit-archived-evidence.test.ts",
     "derives and replays a complete over-budget steady history joint fit"),
    *[("force-precalc", f"r14-precalc-numbered-{filename}", "test/precalc-continuation-progress.test.ts",
       f"accepts the exact numbered retained coefficient dialect {filename}")
      for filename in ("coefficient_0.dat", "forceCoeffs_0.dat")],
    *[("force-precalc", f"r14-precalc-malformed-{filename}", "test/precalc-continuation-progress.test.ts",
       f"does not restart from malformed coefficient member {filename}")
      for filename in ("coefficient_0.dat.bak", "forceCoeffs_1.0.dat")],
    *[("campaign", f"r14-fit-settlement-{variant}", "test/campaign-profile-enrollment.test.ts",
       f"excludes ambiguous RANS forces from fits and settlement before reclassification ({variant})")
      for variant in ("2/false/accepted", "2/true/needs_urans", "3/false/accepted")],
    *[("campaign", f"r14-withdrawal-{state}", "test/campaign-profile-enrollment.test.ts",
       f"withdraws ambiguous RANS force generations from exact classifications and live fits ({state})")
      for state in ("accepted", "needs_urans", "rejected", "unclassified", "superseded_by_urans")],
    ("campaign", "r14-withdrawal-archive", "test/campaign-profile-enrollment.test.ts",
     "withdraws ambiguous RANS force generations after history shortening while preserving the original archive and proof"),
    ("campaign", "r14-withdrawal-plan", "test/campaign-profile-enrollment.test.ts",
     "withdraws ambiguous RANS force generations only from an unchanged reviewed plan and refuses live, modified or resolved sources"),
    *[("campaign", f"r14-withdrawal-mirror-{selected}", "test/campaign-profile-enrollment.test.ts",
       f"withdraws ambiguous RANS force generations on a standalone unqualified HZ mirror with exact CAS (selected={selected})")
      for selected in ("true", "false")],
    *[("campaign", f"r14-retired-scale-callback-{input_version}", "test/campaign-profile-enrollment.test.ts",
       f"settles a rejected retired-scale callback before a fresh V2 withdrawal and ordinary RANS retry ({input_version} inputs)")
      for input_version in ("current", "pre-5b0fb88d")],
    *[("authority", f"r14-interpretation-{variant}", "test/result-interpretations-rans-hold.test.ts",
       f"rejects conflicting final RANS force generations with a {variant} hold certificate")
      for variant in ("present", "missing", "omitted")],
    ("authority", "r14-interpretation-continuation", "test/result-interpretations-rans-hold.test.ts", "keeps a legitimate RANS continuation with conflicts only in an earlier directory eligible"),
    *[("authority", f"r14-retained-solver-{linked}", "test/closed-progressive-retention.test.ts",
       f"keeps an unreported solver readable and records only its signed siblings as released (linked continuation {linked})")
      for linked in ("false", "true")],
]


def add_r14_cases(suite, profile):
    for selected, _, module, name in R14_CASES:
        if selected == profile:
            ET.SubElement(suite, "testcase", classname=module, name=name)
    return suite


# Independent names: deleting a verifier requirement must not delete its fixture.
TERMINAL_MIRROR_BASE_CASES = [
    ("terminal-mirror-signatures", "closes only cutoff-matched, stopped, delivery-settled local ownership (normalized true, diagnostic true)"),
    ("terminal-mirror-signatures", "closes only cutoff-matched, stopped, delivery-settled local ownership (normalized false, diagnostic false)"),
    ("terminal-mirror-signatures", "closes only cutoff-matched, stopped, delivery-settled local ownership (normalized false, diagnostic true)"),
]
TERMINAL_MIRROR_SPLIT_CASES = [
    ("terminal-mirror-short-eight-point-heartbeat", "settles independent short diagnostic repeats (eight-point heartbeat)"),
    ("terminal-mirror-short-five-step-gap", "settles independent short diagnostic repeats (five-step gap)"),
    ("terminal-mirror-short-heartbeat-join", "settles independent short diagnostic repeats (heartbeat join)"),
    ("terminal-mirror-short-eight-step-boundary", "settles independent short diagnostic repeats (eight-step boundary)"),
    ("terminal-mirror-short-nine-step-delivery-refusal", "settles independent short diagnostic repeats (nine-step delivery refusal)"),
    ("terminal-mirror-short-nine-step-tail-refusal", "settles independent short diagnostic repeats (nine-step tail refusal)"),
    ("terminal-mirror-maintenance-eight-points-ten-step-gap", "settles independent maintenance diagnostic repeats (eight points, ten-step gap)"),
    ("terminal-mirror-maintenance-three-points-thirteen-step-gap", "settles independent maintenance diagnostic repeats (three points, thirteen-step gap)"),
    ("terminal-mirror-maintenance-three-points-sixteen-step-boundary", "settles independent maintenance diagnostic repeats (three points, sixteen-step boundary)"),
    ("terminal-mirror-maintenance-one-point-seventeen-step-refusal", "settles independent maintenance diagnostic repeats (one point, seventeen-step refusal)"),
    ("terminal-mirror-maintenance-seventeen-step-delivery-refusal", "settles independent maintenance diagnostic repeats (seventeen-step delivery refusal)"),
    ("terminal-mirror-completed-results-2", "settles independent completed-result snapshots and staging (results 2)"),
    ("terminal-mirror-completed-results-3", "settles independent completed-result snapshots and staging (results 3)"),
]


def diagnostic_report() -> ET.Element:
    suite = ET.Element("testsuite", name="isolated Vitest-format fixture")
    names = [
        "keeps exact original UTF-8 bytes distinct from literal escape sequences",
        "refuses producer-key collisions and lossy string conversions",
        "MUST-CATCH: more than eight poison failures cannot consume every running-partial slot",
    ]
    for name in names:
        ET.SubElement(suite, "testcase", classname="test/format-fixture.test.ts", name=name)
    for _, name in [*TERMINAL_MIRROR_BASE_CASES, *TERMINAL_MIRROR_SPLIT_CASES]:
        ET.SubElement(suite, "testcase", classname="test/progressive-terminal-mirror.test.ts", name=name)
    return suite


@lru_cache(maxsize=1)
def coverage_checker():
    # The high-cardinality matrix below exercises the checker with a fresh
    # report root per case. Import its implementation once, while the smoke
    # tests below continue to exercise the real CLI subprocess.
    spec = importlib.util.spec_from_file_location("stalled_campaign_coverage_checker", CHECKER)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load {CHECKER}")
    checker = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(checker)
    return checker


def verify(tmp_path: Path, suite: ET.Element, profile="diagnostics", *, evidence_dir=None):
    checker = coverage_checker()
    coverage, summary, status = checker.evaluate_coverage(
        profile, suite, evidence_supplied=evidence_dir is not None)
    result = subprocess.CompletedProcess(
        [sys.executable, str(CHECKER), profile, "<in-process-report>"],
        status, stdout=json.dumps(summary), stderr="")
    return result, coverage


def verify_cli(tmp_path: Path, suite: ET.Element, profile="diagnostics", *, evidence_dir=None):
    report = tmp_path / "report.xml"
    ET.ElementTree(suite).write(report, encoding="utf-8")
    environment = dict(os.environ)
    environment.pop("XFOILFOAM_URANS_OBSERVATION_EVIDENCE_DIR", None)
    if evidence_dir is not None:
        environment["XFOILFOAM_URANS_OBSERVATION_EVIDENCE_DIR"] = str(evidence_dir)
    result = subprocess.run([sys.executable, str(CHECKER), profile, str(report)],
                            env=environment, capture_output=True, text=True, timeout=15)
    return result, ET.parse(tmp_path / "coverage.xml").getroot()


def test_realistic_vitest_names_satisfy_required_coverage(tmp_path):
    result, coverage = verify_cli(tmp_path, diagnostic_report())
    assert result.returncode == 0, result.stderr
    assert coverage.get("failures") == "0"


def test_terminal_mirror_suite_qualified_names_satisfy_required_coverage(tmp_path):
    suite = diagnostic_report()
    for case in suite:
        if case.get("classname") == "test/progressive-terminal-mirror.test.ts":
            case.set("name", "registered terminal progressive mirror reconciliation > " + case.get("name"))
    result, coverage = verify(tmp_path, suite)
    assert result.returncode == 0, result.stdout
    assert coverage.get("failures") == "0"


@pytest.mark.parametrize("guard,name", [*TERMINAL_MIRROR_BASE_CASES, *TERMINAL_MIRROR_SPLIT_CASES])
@pytest.mark.parametrize("change", ["absent", "skipped", "failure", "error", "wrong-module", "name-prefix", "name-suffix", "duplicate"])
def test_terminal_mirror_requires_each_exact_executed_pass(tmp_path, guard, name, change):
    suite = diagnostic_report()
    case = next(case for case in suite if case.get("name") == name)
    sibling = next(other for other in suite if other is not case and
                   other.get("name") in {name for _, name in TERMINAL_MIRROR_SPLIT_CASES})
    if change == "wrong-module":
        case.set("classname", "test/unrelated.test.ts")
    elif change in ("name-prefix", "name-suffix"):
        case.set("name", "unrelated " + name if change == "name-prefix" else name + " unrelated")
    elif change == "duplicate":
        suite.remove(case)
        suite.extend([deepcopy(sibling), deepcopy(sibling)])
    else:
        unexecute(suite, name, change)
    result, coverage = verify(tmp_path, suite)
    assert result.returncode == 1, result.stdout
    assert coverage.find(f"testcase[@name='{guard}']/failure") is not None
    assert int(coverage.get("failures")) == 1


@pytest.mark.parametrize("omitted", [None, "fresh", "missing-generation-stats"])
def test_stage_selection_requires_both_statistics_states(tmp_path, omitted):
    suite = ET.Element("testsuite", name="Vitest stage selection")
    for variant in ("fresh", "missing-generation-stats"):
        if variant != omitted:
            ET.SubElement(suite, "testcase", name=(
                "keeps campaign preselection independent of a large evidence catalog "
                f"while preserving linked-fit priority ({variant})"))
    ET.SubElement(suite, "testcase", name=(
        "settles physically stopped benchmark gaps with exhausted measured angles beside 8,208 open precise units"))
    for stage in (2, 3):
        ET.SubElement(suite, "testcase", name=(
            f"appends immutable stage-{stage} closure history after the same units are reopened"))
    result, coverage = verify(tmp_path, suite, "stage-selection")
    assert result.returncode == int(omitted is not None), result.stderr
    assert int(coverage.get("failures")) == int(omitted is not None)


CHECKPOINT_CASES = [
    ("checkpoint-caller-limits", "test/progressive-unused-checkpoint-rearm.test.ts",
     "explicit unused cross-host checkpoint recovery > keeps stricter caller limits during recovery and restores settings after preview, refusal, apply and replay"),
    *[(f"legacy-wrong-archive-{owner}", "test/progressive-unused-checkpoint-rearm.test.ts",
       f"authenticated legacy destination recovery: wrong-archive-{owner}")
      for owner in ("attempt", "result", "artifact")],
]
ARCHIVE_SELECTION_CASES = [
    ("archive-retry-precedence", "test/progressive-delivery-selection.test.ts",
     "resumes due archive retries and expired claims before untouched work while preserving ownership and deadlines"),
    ("archive-manifest-prefilter-hz", "test/progressive-delivery-selection.test.ts",
     "prefilters archived and manifest-free attempts before archive receipt bodies and classifications at HZ scale"),
]


def checkpoint_selection_report(profile) -> ET.Element:
    # Independent names preserve the existing requirements while testing each
    # newly mandatory journey, even if its verifier requirement is removed.
    suite = ET.Element("testsuite", name=f"Vitest {profile} fixture")
    if profile == "unused-checkpoint":
        module = "test/progressive-unused-checkpoint-rearm.test.ts"
        names = [
            "previews read-only, then reuses exactly the original allocation and preserves all evidence and billing",
            "serializes concurrent explicit uses into one rearm and one exact replay",
            "uses the normal stage-three claim on the original host with a fresh token and the same remaining allowance",
            "derives remote source authority from the original verified source rather than the failed child's host",
            "requires a separately retained local usability check and refuses an archive-only assertion",
            "refuses a correctly signed earlier work report even when the last report and persisted accounting say zero",
        ]
        names = [f"explicit unused cross-host checkpoint recovery > {name}" for name in names]
        names += [f"authenticated legacy destination recovery: {scenario}" for scenario in (
            "positive", "rollback", "replayed-live-proof", "changed-deployment", "missing-live-proof",
            "corrupt-member", "replayed-archive-aad", "changed-generation", "source-owner-changed",
            "accepted-history", "newer-claim", "diagnostic-has-work", "different-destination",
            "extra-diagnostic", "archive-row-only", "lost-live-lease",
        )]
        cases = CHECKPOINT_CASES
    else:
        module = "test/progressive-delivery-selection.test.ts"
        names = [
            "selects closed terminal jobs with retained evidence for classification settlement",
            "settles fulfilled and active jobs fairly while expired work keeps arriving",
            "preserves exact eligible deliveries, active priority, fallback and cumulative-report ordering",
            "installs the full ordered journal and the real pending-delivery projection on the fresh database",
            "claims disjoint signed points and reopens every racing late alias across worker connections",
            *[f"reserves a bounded terminal lane with {active} active jobs and {reports} reports each"
              for active in (12, 80) for reports in (1, 120)],
        ]
        cases = ARCHIVE_SELECTION_CASES
    for name in names:
        ET.SubElement(suite, "testcase", classname=module, name=name)
    for _, module, name in cases:
        ET.SubElement(suite, "testcase", classname=module, name=name)
    return suite


@pytest.mark.parametrize("profile", ["unused-checkpoint", "settlement"])
def test_checkpoint_and_archive_selection_reports_satisfy_all_requirements(tmp_path, profile):
    result, coverage = verify(tmp_path, checkpoint_selection_report(profile), profile)
    assert result.returncode == 0, result.stderr
    assert coverage.get("failures") == "0"


@pytest.mark.parametrize("change", ["absent", "skipped", "failure", "error", "wrong-module", "name-prefix"])
@pytest.mark.parametrize("profile,guard,module,name", [
    *[("unused-checkpoint", *case) for case in CHECKPOINT_CASES],
    *[("settlement", *case) for case in ARCHIVE_SELECTION_CASES],
])
def test_checkpoint_and_archive_selection_require_each_exact_pass(tmp_path, profile, guard, module, name, change):
    suite = checkpoint_selection_report(profile)
    case = next(case for case in suite if case.get("classname") == module and case.get("name") == name)
    sibling = next(other for other in suite if other is not case)
    if change == "wrong-module":
        case.set("classname", "test/unrelated.test.ts")
    elif change == "name-prefix":
        case.set("name", name + " unrelated")
    else:
        unexecute(suite, name, change)
    suite.append(deepcopy(sibling))
    result, coverage = verify(tmp_path, suite, profile)
    assert result.returncode == 1
    assert coverage.find(f"testcase[@name='{guard}']/failure") is not None
    # Settlement's existing no-skips guard remains independently mandatory.
    assert int(coverage.get("failures")) == 1 + int(profile == "settlement" and change == "skipped")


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
    mirrors = [case for case in suite if case.get("name").startswith("closes only cutoff-matched")]
    for case in mirrors[1:]:
        suite.remove(case)
    suite.extend([deepcopy(mirrors[0]), deepcopy(mirrors[0])])
    result, coverage = verify(tmp_path, suite)
    assert result.returncode == 1
    assert coverage.find("testcase[@name='terminal-mirror-signatures']/failure") is not None


def test_intentionally_unselected_unrelated_tests_may_be_skipped(tmp_path):
    suite = diagnostic_report()
    unrelated = ET.SubElement(suite, "testcase", name="unrelated selected-file fixture")
    ET.SubElement(unrelated, "skipped")
    result, _ = verify(tmp_path, suite)
    assert result.returncode == 0


# Independent exact Vitest names; never derive these from REQUIRED or the
# TypeScript scenario list, or removing a case could silently remove its proof.
REGISTERED_TARGETED_SHORT_WORK_CASES = (
    "registered targeted short-work-only: signed policy and transitions",
    "registered targeted short-work-only: complete groups and limits",
    "registered targeted short-work-only: claim and dispatch rechecks",
    "registered targeted short-work-only: claim and dispatch rechecks (rho only)",
    "registered targeted short-work-only: activation races",
)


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
        "progressive remote dispatch pins one exact request and holds CPU through promise expiry until physical stop",
        "composes a sequential stage-2 marched multi-AoA remote execution",
        "retains transient cases without spending attempts until the exact engine contract is available",
        *REGISTERED_TARGETED_SHORT_WORK_CASES,
    ]
    for name in names:
        ET.SubElement(suite, "testcase", classname="test/campaign-profile-enrollment.test.ts", name=name)
    return add_r14_cases(suite, "campaign")


def test_campaign_gate_requires_executed_completion_and_existing_priority_journeys(tmp_path):
    result, coverage = verify(tmp_path, completion_campaign_report(), "campaign")
    assert result.returncode == 0, result.stderr
    assert coverage.get("failures") == "0"


@pytest.mark.parametrize("missing_kind", ["absent", "skipped", "failure", "error"])
@pytest.mark.parametrize("index", [*range(12), 31, 32, 33])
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


@pytest.mark.parametrize("qualified", [False, True])
def test_campaign_gate_accepts_exact_registered_targeted_short_work_names(tmp_path, qualified):
    suite = completion_campaign_report()
    for case in suite:
        if qualified and case.get("name") in REGISTERED_TARGETED_SHORT_WORK_CASES:
            case.set("name", "progressive CPU admission > " + case.get("name"))
    result, coverage = verify(tmp_path, suite, "campaign")
    assert result.returncode == 0, result.stdout
    assert coverage.get("failures") == "0"


@pytest.mark.parametrize("name", REGISTERED_TARGETED_SHORT_WORK_CASES)
@pytest.mark.parametrize("change", ["absent", "skipped", "failure", "error", "wrong-module",
                                    "name-prefix", "name-suffix", "duplicate-other-scenario"])
def test_campaign_gate_requires_each_exact_registered_targeted_short_work_pass(tmp_path, name, change):
    suite = completion_campaign_report()
    case = next(case for case in suite if case.get("name") == name)
    if change == "absent":
        suite.remove(case)
    elif change == "wrong-module":
        case.set("classname", "test/unrelated.test.ts")
    elif change == "name-prefix":
        case.set("name", "unrelated " + name)
    elif change == "name-suffix":
        case.set("name", name + " unrelated")
    elif change == "duplicate-other-scenario":
        case.set("name", next(other for other in REGISTERED_TARGETED_SHORT_WORK_CASES if other != name))
    else:
        ET.SubElement(case, change)
    result, coverage = verify(tmp_path, suite, "campaign")
    assert result.returncode == 1, result.stdout
    assert coverage.get("failures") == "1"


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
    names += [f"publishes only the exact repaired original-sweep FULL, with independently accepted PRECALC (remote PRECALC={origin})"
              for origin in ("false", "true")]
    names += [f"refuses original-sweep FULL publication after exact {group} proof changes"
              for group in ("lineage", "evidence", "ownership")]
    for name in names:
        ET.SubElement(suite, "testcase", classname="test/media-repair.test.ts", name=name)
    ET.SubElement(suite, "testcase", classname="test/media-repair-worker-policy.test.ts", name="worker policy")
    return suite


def test_media_gate_requires_the_complete_steady_public_and_negative_journeys(tmp_path):
    result, coverage = verify(tmp_path, steady_media_report(), "media")
    assert result.returncode == 0, result.stderr
    assert coverage.get("failures") == "0"


@pytest.mark.parametrize("missing_kind", ["absent", "skipped", "failure", "error"])
@pytest.mark.parametrize("index", [0, 1, 2, 3, 5, 9, -7, -6, -5, -4, -3, -2])
def test_media_gate_refuses_missing_steady_or_full_proof_or_public_downgrade(tmp_path, missing_kind, index):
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
    add_r14_cases(suite, "engine-evidence")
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


# These names/counts are independent of REQUIRED so removing a verifier guard
# cannot silently remove its must-catch input as well.
OBSERVATION_CASES = [
    ("test_full_resume_first_call_uses_saved_clock_and_real_grade", 6, "resume-origin-first-step"),
    ("test_full_resume_refuses_unjustified_first_observation", 11, "resume-first-step-refusals"),
    ("test_full_resume_streams_solver_log_with_independent_bounds", 5, "resume-clock-streaming"),
    ("test_full_resume_partial_observation_keeps_marker_and_failed_grade", 1, "resume-used-marker"),
    ("test_full_resume_without_clock_preserves_only_existing_small_acquisition", 2, "resume-clock-required"),
    ("test_full_tentative_period_observes_steady_horizon_with_measured_cost", 12, "full-observation-measured-cost"),
    ("test_full_observation_requires_useful_affordable_progress", 11, "full-observation-affordability"),
    ("test_full_observation_preserves_terminal_and_periodic_guards", 22, "full-observation-terminal-guards"),
    ("test_full_observation_partial_chunk_is_not_retried", 5, "full-observation-single-chunk"),
]
CONTINUATION_CASES = [
    ("test_archived_continuation_restores_recovery_provenance_and_exact_solver_clock", 1, "resume-archive-clock"),
    ("test_archived_continuation_clock_cannot_escape_selected_trajectory", 3, "resume-clock-path"),
    ("test_staged_numerical_recovery_keeps_recorded_active_rung", 2, "resume-fidelity-rung"),
    ("test_full_resume_cannot_reset_cumulative_clean_cycle_limit", 1, "resume-cumulative-limit"),
    ("test_full_resume_corrective_tail_only_uses_remaining_measured_period", 1, "resume-tail-limit"),
    ("test_execute_job_selected_trajectory_reaches_solver_grade_and_publication", 6, "resume-selected-trajectory"),
    ("test_stage_continuation_copies_state_and_locates_restart", 1, "live-observation-state"),
    ("test_archived_continuation_preserves_exact_transient_start_marker", 1, "archived-observation-state"),
    ("test_precise_mpi_publication_scales_only_with_complete_common_output", 5, "precise-mpi-output-size"),
    ("test_precise_mpi_publication_counts_only_distinct_evolved_complete_common_times", 5, "precise-mpi-output-proof"),
    ("test_precise_mpi_publication_proof_consumes_allowance_and_obeys_deadlines", 3, "precise-mpi-proof-deadline"),
]
PRIVATE_REPLAY = "test_full_observation_retained_real_prefix"
S3025_REPLAY = "test_full_observation_retained_s3025_archives"
STEADY_REPLAY_CASES = [
    ("test_archive_real_producer_shape_requires_explicit_full_revalidation", 2, "steady-replay-opt-in"),
    ("test_archive_coefficient_sources_keep_bytes_and_release_leases", 6, "steady-replay-member-locks"),
    ("test_archive_true_urans_marker_preserves_the_independent_path", 2, "steady-replay-existing-urans"),
    ("test_archive_steady_equivalent_refuses_incompatible_declarations", 55, "steady-replay-declaration"),
    ("test_archive_steady_equivalent_requires_the_exact_owner_context", 6, "steady-replay-ownership"),
    ("test_archive_steady_equivalent_does_not_expand_to_other_tiers", 2, "steady-replay-tier"),
    ("test_archive_steady_equivalent_requires_raw_same_case_proof", 28, "steady-replay-raw-proof"),
    ("test_archive_steady_equivalent_metadata_never_replaces_raw_science", 11, "steady-replay-science"),
    ("test_archive_steady_equivalent_never_bypasses_official_authentication", 6, "steady-replay-authentication"),
    ("test_archive_explicit_rans_method_cannot_claim_unsteady_urans", 1, "steady-replay-method"),
]
SIDECAR_CASES = [
    ("test_ordinary_restore_rechecks_late_owner_and_never_overwrites_a_competing_source", 6, "ordinary-late-owner"),
    ("test_ordinary_restore_rejects_malformed_sidecars", 66, "ordinary-malformed-sidecars"),
    ("test_ordinary_restore_rejects_malformed_sidecar_fields", 170, "ordinary-malformed-sidecar-fields"),
]
PARALLEL_ADMISSION_CASES = [
    "starts independent authorization requests without waiting for the first slow response",
    "honors the existing configured single-request concurrency",
    "retains full-capacity and safety holds before issuing any request",
    "does not exceed remote capacity while filling assignment batches",
    "shapes parallel one-slot and four-slot starts to exact headroom at the 96-slot cap",
    "passes unaffordable assignment prefixes without authorizing or resizing them",
    "withholds authorization for invalid slot weights while affordable siblings progress",
    "shares overlapping intake passes while their exact weighted starts await authorization",
    "queues rejected starts without waiting for a blocked stop endpoint or claiming stop proof",
    "continues past stale assignment cleanup to reach later fresh assignments",
    "applies the default per-tick admission bound across assignment batches",
    "respects a smaller per-tick budget before issuing any start requests",
]


def pytest_report(groups) -> ET.Element:
    suite = ET.Element("testsuite", name="pytest-format recovery fixture")
    # These use actual pytest IDs so a repeated case or an unrelated member
    # count cannot stand in for an untested archive layout or failure path.
    archive_variants = {
        "test_archive_real_producer_shape_requires_explicit_full_revalidation": ["False", "True"],
        "test_archive_coefficient_sources_keep_bytes_and_release_leases": [
            f"{fails}-{size}" for fails in (False, True) for size in (1, 2, 12)
        ],
    }
    for module, name, count in groups:
        for index in range(count):
            suffix = f"[case-{index}]" if count > 1 else ""
            if name in archive_variants:
                suffix = f"[{archive_variants[name][index]}]"
            ET.SubElement(suite, "testcase", classname=f"tests.{module}", name=name + suffix)
    return suite


def engine_report() -> ET.Element:
    continuation = [
        ("test_compressible_continuation_preserves_original_restart_inputs", 18),
        ("test_compressible_continuation_rejects_missing_original_restart_inputs", 34),
        ("test_compressible_continuation_rejects_incomplete_checkpoint_fields", 6),
        ("test_compressible_continuation_rejects_wrong_case_solver", 12),
        ("test_continuation_never_infers_solver_intent_from_case_properties", 6),
        ("test_compressible_continuation_rejects_changed_stage_or_energy_recipe", 8),
        ("test_resume_restarts_from_latest_time_and_merges_both_segments", 4),
        ("test_precise_mpi_spent_solver_deadline_publishes_restart_without_more_solver_time", 8),
        ("test_precise_mpi_publication_requires_complete_matching_rank_and_root_fields", 20),
        ("test_precise_mpi_independent_publication_failure_never_claims_continuation", 4),
        ("test_precise_mpi_publication_never_extends_explicit_infrastructure_deadline", 4),
        ("test_precise_mpi_publication_preserves_cancellation", 7),
        ("test_healthy_precise_mpi_keeps_its_existing_shared_timing", 2),
        ("test_fast_and_unbudgeted_mpi_keep_the_original_shared_deadline", 4),
        ("test_precise_serial_does_not_acquire_an_mpi_publication_stage", 1),
        ("test_precise_mpi_march_stop_keeps_signal_policy_and_requires_saved_rank_fields", 1),
        ("test_precise_mpi_streams_every_selected_restart_field_without_rereading_116_older_times", 2),
        *[(name, count) for name, count, _ in CONTINUATION_CASES],
    ]
    suite = pytest_report([
        *[("test_continuation", name, count) for name, count in continuation],
        ("test_solver_budget", "test_initialization_retries_and_transient_share_one_budget", 1),
        ("test_compressible_case", "test_dictionaries", 1),
        ("test_compressible_execution", "test_execution", 1),
        ("test_march_guard", "test_guard", 1),
        ("test_rans_hold_continuation", "test_saved_hold", 1),
        ("test_march_guard", "test_pipeline_march_marker_uses_remaining_physical_case_budget", 6),
        ("test_march_guard", "test_short_mpi_march_stop_before_first_scheduled_write_requires_real_checkpoint", 16),
        *[("test_no_shedding_urans", name, count) for name, count, _ in OBSERVATION_CASES],
        *[("test_archive_reduction", name, count) for name, count, _ in STEADY_REPLAY_CASES],
    ])
    for angle in (-2, -1, 0, 1):
        ET.SubElement(suite, "testcase", classname="tests.test_archive_reduction",
                      name=f"{S3025_REPLAY}[{angle}]")
    for timeout in (7200, 21600):
        ET.SubElement(suite, "testcase", classname="tests.test_frame_track",
                      name=f"test_continuation_budget_stop_grades_retained_periods_honestly[{timeout}]")
    ET.SubElement(suite, "testcase", classname="tests.test_no_shedding_urans", name=PRIVATE_REPLAY)
    return add_r14_cases(suite, "engine")


def recovery_operations_report() -> ET.Element:
    ordinary = [
        ("test_ordinary_restore_authenticates_all_members_and_real_restart_reader_without_changing_originals", 1),
        ("test_ordinary_restore_replay_retains_exact_existing_archive_and_never_fetches_again", 1),
        ("test_ordinary_restore_rejects_corrupted_or_incomplete_archive_without_publication", 3),
        ("test_local_proof_refuses_missing_archive_without_implicit_download", 1),
        ("test_nonce_bound_local_proof_holds_native_owner_until_explicit_release", 4),
        ("test_proof_wire_preserves_coalesced_frames", 1),
        ("test_proof_wire_refuses_eof_or_timeout_before_release", 2),
        *[(name, count) for name, count, _ in SIDECAR_CASES],
    ]
    return pytest_report([
        *[("test_ordinary_original_recovery", name, count) for name, count in ordinary],
        ("test_historical_original_recovery", "test_atomic_registered_original_recovery_preserves_completed_reclaim_and_foreground", 1),
        ("test_deployment_storage_prune", "test_cleanup_and_core_guard_refuse_missing_or_symlinked_deploy_lock", 2),
        ("test_deployment_storage_prune", "test_core_guard_shares_the_exact_deploy_inode_and_excludes_deployment", 1),
        ("test_deployment_storage_prune", "test_real_top_level_installer_installs_and_validates_the_solver_core_dropin", 2),
        ("test_deployment_storage_prune", "test_solver_core_soft_limit_is_inherited_and_reversible_for_the_exact_tree", 1),
        ("test_deployment_storage_prune", "test_cleanup_bounds_releases_and_staging_without_touching_live_or_fresh_sources", 1),
    ])


def authority_report() -> ET.Element:
    suite = ET.Element("testsuite", name="Vitest worker admission fixture")
    for module in ("progressive-cfd-jobs", "progressive-remote-admission", "admission-predicate-transitions", "closed-progressive-retention"):
        ET.SubElement(suite, "testcase", classname=f"test/{module}.test.ts", name="existing authority guard")
    for name in PARALLEL_ADMISSION_CASES:
        ET.SubElement(suite, "testcase", classname="test/progressive-parallel-admission.test.ts", name=name)
    return add_r14_cases(suite, "authority")


TRANSFER_CASES = [
    ("transfer-original-identity", "test/remote-evidence-upload.test.ts", "uploads exact tar.zst bytes through an opaque capability without credentials"),
    ("transfer-resume-range", "test/remote-evidence-upload.test.ts", "resumes at the exact committed byte and rejects local size drift"),
    ("transfer-redirect-refusal", "test/remote-evidence-upload.test.ts", "rejects redirects and never follows the capability to another host"),
    ("transfer-early-http-completed", "test/remote-evidence-upload.test.ts", "closes a live file before querying upload status after an early HTTP response (completed)"),
    ("transfer-early-http-resume", "test/remote-evidence-upload.test.ts", "closes a live file before querying upload status after an early HTTP response (resume)"),
    ("transfer-early-completed-false", "test/remote-evidence-upload.test.ts", "closes an early completed request before returning (partial=false)"),
    ("transfer-early-completed-true", "test/remote-evidence-upload.test.ts", "closes an early completed request before returning (partial=true)"),
    ("transfer-range-boundary", "test/remote-evidence-upload.test.ts", "closes every early 308 range before opening the next exact range"),
    ("transfer-failed-range-early-503", "test/remote-evidence-upload.test.ts", "closes the failed range before a status query can certify completion: early-503"),
    ("transfer-failed-range-throw-before-open", "test/remote-evidence-upload.test.ts", "closes the failed range before a status query can certify completion: throw-before-open"),
    ("transfer-terminal-redirect", "test/remote-evidence-upload.test.ts", "closes an unconsumed terminal request without relaxing authority: redirect"),
    ("transfer-terminal-lease-abort", "test/remote-evidence-upload.test.ts", "closes an unconsumed terminal request without relaxing authority: lease-abort"),
    ("transfer-pending-open", "test/owned-readable.test.ts", "joins a pending open and makes cleanup idempotent"),
    ("transfer-read-error", "test/owned-readable.test.ts", "keeps a source read error observable while cleanup closes the descriptor"),
    ("transfer-multipart-false", "test/owned-readable.test.ts", "closes the inner file before its multipart wrapper completes (failure=false)"),
    ("transfer-multipart-true", "test/owned-readable.test.ts", "closes the inner file before its multipart wrapper completes (failure=true)"),
    ("transfer-pinned-200-false", "test/report-archive-broker-client.test.ts", "closes its pinned FileHandle when the hub answers before consuming the page (200, partial=false)"),
    ("transfer-pinned-503-false", "test/report-archive-broker-client.test.ts", "closes its pinned FileHandle when the hub answers before consuming the page (503, partial=false)"),
    ("transfer-pinned-200-true", "test/report-archive-broker-client.test.ts", "closes its pinned FileHandle when the hub answers before consuming the page (200, partial=true)"),
    ("transfer-pinned-503-true", "test/report-archive-broker-client.test.ts", "closes its pinned FileHandle when the hub answers before consuming the page (503, partial=true)"),
    ("transfer-pinned-error-transport", "test/report-archive-broker-client.test.ts", "closes its pinned FileHandle and preserves a transport error without an unhandled stream error"),
    ("transfer-pinned-error-abort", "test/report-archive-broker-client.test.ts", "closes its pinned FileHandle and preserves a abort error without an unhandled stream error"),
    ("transfer-pinned-error-source", "test/report-archive-broker-client.test.ts", "closes its pinned FileHandle and preserves a source error without an unhandled stream error"),
    ("transfer-pinned-error-pending-source", "test/report-archive-broker-client.test.ts", "closes its pinned FileHandle and preserves a pending-source error without an unhandled stream error"),
    ("transfer-pinned-error-receipt", "test/report-archive-broker-client.test.ts", "closes its pinned FileHandle and preserves a receipt error without an unhandled stream error"),
    ("transfer-multipart-retry", "test/remote-solver-validation.test.ts", "remote solver push validation regressions > persists a failed point delivery and retries only undelivered results"),
]


def transfer_report() -> ET.Element:
    suite = ET.Element("testsuite", name="Vitest transfer lifecycle fixture")
    for _, module, name in TRANSFER_CASES:
        ET.SubElement(suite, "testcase", classname=module, name=name)
    return suite


@pytest.mark.parametrize("missing_kind", ["absent", "skipped", "failure", "error", "wrong-module", "name-prefix"])
@pytest.mark.parametrize("guard,module,name", TRANSFER_CASES)
def test_transfer_gate_refuses_an_unexecuted_or_substituted_variant(tmp_path, guard, module, name, missing_kind):
    suite = transfer_report()
    case = next(case for case in suite if case.get("classname") == module and case.get("name") == name)
    sibling = next(other for other in suite if other is not case)
    if missing_kind == "wrong-module":
        case.set("classname", "test/unrelated.test.ts")
    elif missing_kind == "name-prefix":
        case.set("name", name + " unrelated")
    else:
        unexecute(suite, name, missing_kind)
    suite.append(deepcopy(sibling))
    result, coverage = verify(tmp_path, suite, "transfer-close")
    assert result.returncode == 1
    assert coverage.find(f"testcase[@name='{guard}']/failure") is not None
    assert int(coverage.get("failures")) == 1


MEDIA_UPLOAD_CASES = [
    ("upload-discovery-eligibility", "test/retention.test.ts", "media upload discovery > matches legacy eligibility for mixed identities and preserves every existing storage row"),
    ("upload-discovery-ordering", "test/retention.test.ts", "media upload discovery > keeps stable oldest-first limits, duplicate-content identities and late old arrivals without skips"),
    ("upload-discovery-conflict", "test/retention.test.ts", "media upload discovery > ignores an insert conflict without resetting the competing upload or skipping the next candidate"),
    ("media-storage-generation", "test/media-object-store.test.ts", "result media object storage > uses create-only upload and verifies the pinned generation to EOF on retries"),
    ("media-storage-corruption", "test/media-object-store.test.ts", "result media object storage > rejects a pre-existing object whose bytes do not match its content address"),
    ("media-storage-path", "test/media-object-store.test.ts", "result media object storage > never resolves a local reclaim key outside managed media roots"),
]


def media_upload_report() -> ET.Element:
    suite = ET.Element("testsuite", name="Vitest media upload discovery fixture")
    for _, module, name in MEDIA_UPLOAD_CASES:
        ET.SubElement(suite, "testcase", classname=module, name=name)
    return suite


def unexecute(suite, name, missing_kind):
    case = next(case for case in suite if case.get("name").split("[", 1)[0] == name)
    if missing_kind == "absent":
        suite.remove(case)
    else:
        ET.SubElement(case, missing_kind)


@pytest.mark.parametrize("profile,report", [("engine", engine_report), ("recovery-operations", recovery_operations_report), ("authority", authority_report), ("transfer-close", transfer_report), ("media-uploads", media_upload_report)])
def test_r5_reports_include_all_existing_and_new_required_passes(tmp_path, profile, report):
    result, coverage = verify(tmp_path, report(), profile)
    assert result.returncode == 0, result.stderr
    assert coverage.get("failures") == "0"


@pytest.mark.parametrize("missing_kind", ["absent", "skipped", "failure", "error"])
@pytest.mark.parametrize("name,count,guard", OBSERVATION_CASES + CONTINUATION_CASES + SIDECAR_CASES)
def test_r5_gate_requires_every_portable_case_without_private_evidence(tmp_path, missing_kind, name, count, guard):
    profile, suite = ("recovery-operations", recovery_operations_report()) if (name, count, guard) in SIDECAR_CASES else ("engine", engine_report())
    unexecute(suite, name, missing_kind)
    result, coverage = verify(tmp_path, suite, profile)
    assert result.returncode == 1
    assert coverage.find(f"testcase[@name='{guard}']/failure") is not None


@pytest.mark.parametrize("missing_kind", ["absent", "skipped", "failure", "error"])
@pytest.mark.parametrize("name", PARALLEL_ADMISSION_CASES)
def test_r5_gate_requires_each_worker_admission_guard(tmp_path, missing_kind, name):
    suite = authority_report()
    unexecute(suite, name, missing_kind)
    result, coverage = verify(tmp_path, suite, "authority")
    assert result.returncode == 1
    assert int(coverage.get("failures")) == 1


@pytest.mark.parametrize("missing_kind", ["absent", "skipped", "failure", "error", "wrong-file", "name-prefix", "name-suffix", "duplicate"])
@pytest.mark.parametrize("guard,module,name", MEDIA_UPLOAD_CASES)
def test_media_upload_gate_requires_each_exact_executed_pass(tmp_path, missing_kind, guard, module, name):
    suite = media_upload_report()
    case = next(case for case in suite if case.get("name") == name)
    if missing_kind == "wrong-file":
        case.set("classname", "test/unrelated.test.ts")
    elif missing_kind in ("name-prefix", "name-suffix"):
        case.set("name", "unrelated " + name if missing_kind == "name-prefix" else name + " unrelated")
    elif missing_kind == "duplicate":
        suite.remove(case)
        suite.append(deepcopy(suite[0]))
    else:
        unexecute(suite, name, missing_kind)
    result, coverage = verify(tmp_path, suite, "media-uploads")
    assert result.returncode == 1
    assert coverage.find(f"testcase[@name='{guard}']/failure") is not None
    assert int(coverage.get("failures")) == 1


def test_private_replay_may_skip_only_without_supplied_evidence(tmp_path):
    suite = engine_report()
    unexecute(suite, PRIVATE_REPLAY, "skipped")
    result, coverage = verify(tmp_path, suite, "engine")
    assert result.returncode == 0, result.stderr
    assert coverage.find("testcase[@name='full-observation-private-replay']") is None
    result, coverage = verify(tmp_path, suite, "engine", evidence_dir=tmp_path / "private evidence")
    assert result.returncode == 1
    assert coverage.find("testcase[@name='full-observation-private-replay']/failure") is not None


@pytest.mark.parametrize("angle", [-2, -1, 0, 1])
@pytest.mark.parametrize("change", ["absent", "skipped", "failure", "error", "other-angle", "other-module"])
def test_private_archive_gate_requires_each_exact_angle(tmp_path, angle, change):
    suite = engine_report()
    case = next(row for row in suite if row.get("name") == f"{S3025_REPLAY}[{angle}]")
    if change == "absent":
        suite.remove(case)
    elif change == "other-angle":
        case.set("name", f"{S3025_REPLAY}[{angle + 4}]")
    elif change == "other-module":
        case.set("classname", "tests.test_other")
    else:
        ET.SubElement(case, change)
    result, coverage = verify(tmp_path, suite, "engine", evidence_dir=tmp_path)
    assert result.returncode == 1
    assert coverage.find(f"testcase[@name='steady-replay-private-{angle}']/failure") is not None


@pytest.mark.parametrize("name,count,guard", STEADY_REPLAY_CASES)
def test_archive_gate_requires_all_portable_checks(tmp_path, name, count, guard):
    suite = engine_report()
    unexecute(suite, name, "skipped")
    result, coverage = verify(tmp_path, suite, "engine")
    assert result.returncode == 1
    assert coverage.find(f"testcase[@name='{guard}']/failure") is not None


def test_supplied_evidence_requires_a_pass_from_the_actual_private_replay(tmp_path):
    result, coverage = verify_cli(tmp_path, engine_report(), "engine", evidence_dir=tmp_path / "private evidence")
    assert result.returncode == 0, result.stderr
    assert coverage.find("testcase[@name='full-observation-private-replay']/failure") is None
    assert coverage.find("testcase[@name='full-observation-private-replay']") is not None
    for angle in (-2, -1, 0, 1):
        assert coverage.find(f"testcase[@name='steady-replay-private-{angle}']") is not None


@pytest.mark.parametrize("missing_kind", ["absent", "skipped", "failure", "error"])
def test_private_replay_cannot_be_missing_or_unexecuted_when_supplied(tmp_path, missing_kind):
    suite = engine_report()
    unexecute(suite, PRIVATE_REPLAY, missing_kind)
    result, coverage = verify(tmp_path, suite, "engine", evidence_dir=tmp_path / "not present")
    assert result.returncode == 1
    assert coverage.find("testcase[@name='full-observation-private-replay']/failure") is not None


@pytest.mark.parametrize("replacement", ["wrong-module", "name-prefix"])
def test_private_replay_requires_its_exact_module_and_test_name(tmp_path, replacement):
    suite = engine_report()
    case = next(case for case in suite if case.get("name") == PRIVATE_REPLAY)
    case.set("classname" if replacement == "wrong-module" else "name",
             "tests.test_other" if replacement == "wrong-module" else PRIVATE_REPLAY + "_unrelated")
    result, coverage = verify_cli(tmp_path, suite, "engine", evidence_dir=tmp_path)
    assert result.returncode == 1
    assert coverage.find("testcase[@name='full-observation-private-replay']/failure") is not None


def profile_setup(tmp_path, profile, environment):
    # Evaluate only profile selection, without invoking Python, Vitest or DB work.
    body = DRIVER.read_text().split(f"  {profile})\n", 1)[1].split("    ;;", 1)[0]
    # Read the exported value in a child, as pytest and the coverage reader do.
    probe = '\nprintenv XFOILFOAM_URANS_OBSERVATION_EVIDENCE_DIR || printf "\\n"\nprintf "%s\\n" "$@"'
    result = subprocess.run(["/bin/bash", "-euc", body + probe],
                            cwd=tmp_path, env=environment, capture_output=True, text=True, timeout=15)
    assert result.returncode == 0, result.stderr
    return result.stdout.splitlines()


@pytest.mark.parametrize("supply", ["absent", "default", "explicit", "explicit-missing"])
def test_engine_profile_discovers_private_evidence_without_losing_portable_tests(tmp_path, supply):
    home = tmp_path / "home"
    default = home / ".local/state/airfoils-pro/urans-observation-validation"
    explicit = tmp_path / "explicit evidence"
    if supply != "absent":
        default.mkdir(parents=True)
    if supply == "explicit":
        explicit.mkdir()
    environment = {**os.environ, "HOME": str(home)}
    environment.pop("XFOILFOAM_URANS_OBSERVATION_EVIDENCE_DIR", None)
    if supply.startswith("explicit"):
        environment["XFOILFOAM_URANS_OBSERVATION_EVIDENCE_DIR"] = str(explicit)
    selected, *tests = profile_setup(tmp_path, "engine", environment)
    expected = "" if supply == "absent" else str(explicit if supply.startswith("explicit") else default)
    assert selected == expected
    assert tests == ["tests/test_continuation.py", "tests/test_compressible_case.py", "tests/test_compressible_execution.py",
                     "tests/test_march_guard.py", "tests/test_solver_budget.py", "tests/test_rans_hold_continuation.py", "tests/test_no_shedding_urans.py",
                     "tests/test_archive_reduction.py", "tests/test_frame_track.py::test_continuation_budget_stop_grades_retained_periods_honestly",
                     "tests/test_divergence_watchdog.py", "tests/test_media_grind_guardrails.py", "tests/test_ladder_gate_regression.py"]


def test_profiles_select_full_registered_parent_tests_and_worker_admission_suite(tmp_path):
    # Hub and worker copies require the native run fixture. Case clones
    # intentionally cannot create other databases.
    graph = tomllib.loads((ROOT / ".devcoordinator.toml").read_text())["test"]["stalled-campaign-recovery"]
    checks = {item["name"]: item for item in graph["check"]}
    registered = checks["registered-campaign"]
    assert graph["postgres"]["database"] == "aerodb"
    assert registered["command"] == ["/bin/bash", str(DRIVER.relative_to(ROOT)), "campaign"]
    assert "cases" not in registered and "case_command" not in registered
    assert "coverage-driver-contract" in registered["requires"]
    assert all(case["id"] != "campaign" for case in checks["backend-integration"]["cases"])
    diagnostics = [case for case in checks["backend-integration"]["cases"] if case["id"] == "diagnostics"]
    assert diagnostics == [{"id": "diagnostics", "args": ["diagnostics"]}]
    _, *diagnostic_tests = profile_setup(tmp_path, "diagnostics", dict(os.environ))
    assert diagnostic_tests == ["@aerodb/sweeper", "test/native-failure-diagnostic.test.ts",
                                "test/reconcile-budget.test.ts", "test/progressive-terminal-mirror.test.ts"]
    _, *campaign = profile_setup(tmp_path, "campaign", dict(os.environ))
    assert campaign[:3] == ["@aerodb/db", "test/campaign-profile-enrollment.test.ts", "-t"]
    for name in completion_campaign_report()[31:34]:
        full_name = name.get("name")
        assert full_name in campaign[3].split("|")
        assert re.search(campaign[3], full_name)
    _, *authority = profile_setup(tmp_path, "authority", dict(os.environ))
    assert authority == ["@aerodb/sweeper", "test/progressive-cfd-jobs.test.ts", "test/progressive-remote-admission.test.ts",
                         "test/admission-predicate-transitions.test.ts", "test/closed-progressive-retention.test.ts", "test/progressive-parallel-admission.test.ts",
                         "test/result-interpretations-rans-hold.test.ts"]
    transfers = [case for case in checks["backend-integration"]["cases"] if case["id"] == "transfer-close"]
    assert transfers == [{"id": "transfer-close", "args": ["transfer-close"], "postgres": "artifact-transfer"}]
    _, *selected = profile_setup(tmp_path, "transfer-close", dict(os.environ))
    assert selected[:-2] == ["@aerodb/sweeper", *dict.fromkeys(module for _, module, _ in TRANSFER_CASES)]
    assert selected[-2] == "-t"
    assert all(re.search(selected[-1], name) for _, _, name in TRANSFER_CASES)
    _, *checkpoints = profile_setup(tmp_path, "unused-checkpoint", dict(os.environ))
    assert checkpoints == ["@aerodb/db", "test/progressive-unused-checkpoint-rearm.test.ts"]
    _, *settlement = profile_setup(tmp_path, "settlement", dict(os.environ))
    assert settlement == ["@aerodb/db", "test/progressive-delivery-selection.test.ts"]
    uploads = [case for case in checks["backend-integration"]["cases"] if case["id"] == "media-uploads"]
    assert uploads == [{"id": "media-uploads", "args": ["media-uploads"], "postgres": "artifact-transfer"}]
    _, *selected = profile_setup(tmp_path, "media-uploads", dict(os.environ))
    assert selected == ["@aerodb/sweeper", "test/retention.test.ts", "test/media-object-store.test.ts",
                        "-t", "media upload discovery|result media object storage"]


@pytest.mark.parametrize("profile", ["campaign", "diagnostics"])
@pytest.mark.parametrize("changed", [None, "case-database", "shared-port", "default-port", "remote-host",
                                     "wrong-role", "empty-password", "invalid-port", "not-test", "wrong-check", "missing-run"])
def test_registered_database_profiles_require_the_disposable_run_fixture(tmp_path, profile, changed):
    # Exercise only the actual connection guard: no PostgreSQL or runner setup.
    guard = re.search(r"""    "\$campaign_python" - "\$campaign_profile" <<'PY'\n(.*?)\nPY""",
                      DRIVER.read_text(), re.DOTALL)
    assert guard is not None
    environment = {
        "DEVCOORDINATOR_RUN_ID": "t20261217T013733Z-5f16bc",
        "DEVCOORDINATOR_CHECK_NAME": "registered-campaign" if profile == "campaign" else "backend-integration",
        "NODE_ENV": "test", "PGHOST": "127.0.0.1", "PGPORT": "49152", "PGUSER": "aerodb",
        "PGPASSWORD": "disposable-fixture-password", "PGDATABASE": "aerodb",
    }
    mutations = {
        "case-database": {"PGDATABASE": "dc2_case_" + "a" * 32},
        "shared-port": {"PGPORT": "5544"}, "default-port": {"PGPORT": "5432"},
        "remote-host": {"PGHOST": "database.invalid"}, "wrong-role": {"PGUSER": "other_fixture"},
        "empty-password": {"PGPASSWORD": ""}, "invalid-port": {"PGPORT": "049152"},
        "not-test": {"NODE_ENV": "production"}, "wrong-check": {"DEVCOORDINATOR_CHECK_NAME": "authority"},
        "missing-run": {"DEVCOORDINATOR_RUN_ID": ""},
    }
    environment.update(mutations.get(changed, {}))
    environment["DATABASE_URL"] = (f"postgresql://{environment['PGUSER']}:{environment['PGPASSWORD']}"
                                   f"@{environment['PGHOST']}:{environment['PGPORT']}/{environment['PGDATABASE']}")
    result = subprocess.run([sys.executable, "-c", guard[1], profile], cwd=tmp_path, env=environment,
                            capture_output=True, text=True, timeout=15)
    assert result.stdout == ""
    if changed is None:
        assert result.returncode == 0, result.stderr
        assert result.stderr == ""
    else:
        assert result.returncode != 0
        assert result.stderr.strip() == "Registered hub/worker copies require the Coordinator run PostgreSQL fixture"
    if environment["PGPASSWORD"]:
        assert environment["PGPASSWORD"] not in result.stdout + result.stderr


def test_both_official_suites_select_all_registered_targeted_short_work_cases(tmp_path):
    _, *campaign = profile_setup(tmp_path, "campaign", dict(os.environ))
    assert campaign[:3] == ["@aerodb/db", "test/campaign-profile-enrollment.test.ts", "-t"]
    mirror_driver = ROOT / "scripts/dev/check-registered-terminal-mirrors.sh"
    # POSIX shells remove backslash-newline continuations before tokenizing.
    mirror_args = shlex.split(mirror_driver.read_text().replace("\\\n", ""), comments=True)
    assert mirror_args.count("-t") == 1
    db_command = mirror_args.index("@aerodb/db")
    assert mirror_args[db_command:db_command + 3] == ["@aerodb/db", "test/campaign-profile-enrollment.test.ts", "-t"]
    mirror_filter = mirror_args[mirror_args.index("-t") + 1]
    for pattern in (campaign[3], mirror_filter):
        for name in REGISTERED_TARGETED_SHORT_WORK_CASES:
            assert re.search(pattern, "progressive CPU admission > " + name), (pattern, name)


def test_registered_drivers_scope_scratch_to_real_archive_restores(tmp_path, monkeypatch):
    graphs = tomllib.loads((ROOT / ".devcoordinator.toml").read_text())["test"]
    checks = {check["name"]: check for check in graphs["stalled-campaign-recovery"]["check"]}
    retention_driver = next(check for check in graphs["closed-progressive-retention"]["check"]
                            if check["name"] == "driver-contract")
    assert retention_driver["command"] == checks["coverage-driver-contract"]["command"]
    assert retention_driver["timeout_seconds"] == checks["coverage-driver-contract"]["timeout_seconds"] == 300
    driver = ["/bin/bash", str(DRIVER.relative_to(ROOT))]
    profiles = set()
    for check in checks.values():
        if check.get("command", [])[:2] == driver:
            profiles.add(check["command"][2])
    assert checks["backend-integration"]["case_command"] == driver
    profiles.update(case["args"][0] for case in checks["backend-integration"]["cases"])
    assert {"driver", "engine", "engine-evidence", "recovery-operations", "authority", "force-core", "ordinary-original"} <= profiles
    source = DRIVER.read_text()
    selection = "campaign_scratch=()\n" + source.split("campaign_scratch=()\n", 1)[1].split("\ncampaign_status=0", 1)[0]
    wrapped = set()
    for profile in sorted(profiles):
        result = subprocess.run(["/bin/bash", "-euc", selection + '\nfor arg in "${campaign_scratch[@]}"; do printf "%s\\n" "$arg"; done'],
                                cwd=tmp_path, env={**os.environ, "campaign_profile": profile, "campaign_python": "/approved/python"},
                                capture_output=True, text=True, timeout=15)
        assert result.returncode == 0, result.stderr
        prefix = result.stdout.splitlines()
        if prefix:
            assert prefix == ["/approved/python", "scripts/dev/run-test-scratch.py", "--tmpfs-fallback", "--"]
            wrapped.add(profile)
    assert wrapped == {"engine", "engine-evidence", "recovery-operations", "authority"}
    dispatch = source.split("\ncampaign_status=0\n", 1)[1]
    assert dispatch.count('"${campaign_scratch[@]}"') == 2
    assert '"$campaign_python" -m pytest -q "$@"' in dispatch
    assert '/bin/bash scripts/dev/run-vitest-with-diagnostics.sh "$@"' in dispatch
    assert '--junitxml="$DEVCOORDINATOR_DIAGNOSTICS_DIR/report.xml"' in dispatch

    archive = {check["name"]: check for check in graphs["progressive-report-archive"]["check"]}
    closed = archive["closed-job-file-verification"]
    assert closed["case_command"] == ["/bin/sh", "scripts/dev/check-closed-retention.sh", "retirement"]
    assert "command" not in closed
    assert closed["cases"] == [{"id": f"native-{index}", "args": [str(index)]} for index in range(3)]
    assert closed["env"] == {"NODE_ENV": "test"}
    runner = DRIVER.with_name("isolated-retirement.py").read_text()
    assert 'if [ "$1" = retirement ]; then exec "$python" scripts/dev/isolated-retirement.py "${2:?Declared retirement shard required}"; fi' in DRIVER.with_name("check-closed-retention.sh").read_text()
    assert 'sys.executable, "scripts/dev/run-test-scratch.py", "--tmpfs-fallback", "--",' in runner
    assert 'sys.executable, "-m", "pytest", "-q", "tests/test_retention.py", f"--junitxml={report}",' in runner
    assert 'for preflight in ("pg16", "locks")' in runner
    assert 'pg_read_all_stats' in runner and 'GRANT ' not in runner
    assert closed["timeout_seconds"] == 1800
    assert closed["diagnostic_sources"] == [{"format": "junit", "path": "report.xml"}]
    custody = archive["closed-job-custody"]
    assert custody["case_command"] == ["/bin/sh", "scripts/dev/check-closed-retention.sh", "custody"]
    # A full release or selection of this check runs every workload. Each case
    # gets the configured ceiling and its own diagnostics, without fake ordering.
    assert custody["requires"] == ["workspace"]
    assert custody["tier"] == "development"
    # The DB clone used 1144s even before reaching every negative restore.
    assert custody["timeout_seconds"] == 1500
    assert custody["diagnostic_sources"] == [{"format": "junit", "path": "report.xml"}]
    assert custody["cases"] == [
        {"id": "closed-job-native", "args": ["native"]},
        {"id": "closed-job-api", "args": ["api"], "postgres": "relation-retention"},
        {"id": "closed-job-database", "args": [], "postgres": "relation-retention"},
    ]
    closed_driver = DRIVER.with_name("check-closed-retention.sh").read_text()
    # Every archive-bearing invocation remains visible to this registered
    # driver check. Preserve all earlier suites and verify the additions in
    # their actual branch, including the native consumer under apps/sweeper.
    assert closed_driver.count("scripts/dev/run-test-scratch.py") == 5
    assert "scratch_name" not in closed_driver
    wrapper = '"$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- '
    engine = 'if [ "$1" = engine ]; then exec "$python" scripts/dev/isolated-retirement.py "${2:?Declared engine shard required}"; fi'
    assert engine in closed_driver
    assert closed_driver.count('"$python" scripts/dev/isolated-retirement.py') == 3
    retention = {check["name"]: check for check in graphs["closed-progressive-retention"]["check"]}
    for name, mode, timeout in (
        ("engine-retention", "engine", 1800),
        ("cancelled-historical-release", "historical", 1500),
    ):
        check = retention[name]
        assert check["case_command" if name == "engine-retention" else "command"] == [
            "/bin/sh", "scripts/dev/check-closed-retention.sh", mode,
        ]
        assert check["requires"] == ["workspace", "driver-contract"]
        assert check["env"] == {"NODE_ENV": "test"}
        assert check["timeout_seconds"] == timeout
        assert check["diagnostic_sources"] == [{"format": "junit", "path": "report.xml"}]
    assert retention["engine-retention"]["cases"] == [
        {"id": f"native-{index}", "args": [str(index)]} for index in range(3)
    ]

    # A local 3.12 test environment cannot produce the sealed 3.13 modules.
    # All native retention entry points share the same approved fallback.
    interpreter = DRIVER.with_name('retention-python.sh')
    assert closed_driver.count('. ./scripts/dev/retention-python.sh') == 2
    assert '. ./scripts/dev/retention-python.sh' in DRIVER.with_name('check-cancelled-v1.sh').read_text()
    for local, fallback in ((None, 13), (12, 13), (13, 12), (12, 12)):
        fixture = tmp_path / f'interpreter-{local}-{fallback}'
        local_bin, common_bin, fake_bin = [fixture / part for part in
            ('.venv/bin', 'common/.venv/bin', 'bin')]
        for directory in (local_bin, common_bin, fake_bin):
            directory.mkdir(parents=True)
        for directory, version in ((local_bin, local), (common_bin, fallback)):
            if version is not None:
                candidate = directory / 'python'
                candidate.write_text(f'#!/bin/sh\nexit {0 if version == 13 else 1}\n')
                candidate.chmod(0o700)
        git = fake_bin / 'git'
        git.write_text('#!/bin/sh\nprintf "%s\\n" ' + shlex.quote(str(fixture / 'common/.git')) + '\n')
        git.chmod(0o700)
        selected = subprocess.run(['/bin/sh', '-euc',
            '. ' + shlex.quote(str(interpreter)) + '; printf "%s\\n" "$python"'],
            cwd=fixture, env={**os.environ, 'PATH': str(fake_bin) + os.pathsep + os.environ['PATH']},
            capture_output=True, text=True, timeout=15)
        if local == fallback == 12:
            assert selected.returncode != 0
        else:
            assert selected.returncode == 0, selected.stderr
            assert selected.stdout.strip() == str((local_bin if local == 13 else common_bin) / 'python')

    spec = importlib.util.spec_from_file_location("isolated_retention_runner", DRIVER.with_name("isolated-retirement.py"))
    retirement_runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(retirement_runner)
    from scripts.dev import retention_database
    environment = {
        "DEVCOORDINATOR_RUN_ID": "t20260101T000000Z-abcdef",
        "DEVCOORDINATOR_CHECK_NAME": "engine-retention", "NODE_ENV": "test",
        "DEVCOORDINATOR_DIAGNOSTICS_DIR": str(tmp_path / "diagnostics"),
        "DATABASE_URL": "postgresql://aerodb:fixture@127.0.0.1:65432/aerodb",
        "PGHOST": "127.0.0.1", "PGPORT": "65432", "PGDATABASE": "aerodb",
        "PGUSER": "aerodb", "PGPASSWORD": "fixture",
    }
    statements, commands, preparations, private_environments = [], [], [], []
    template_ready = False

    def database(env, statement):
        nonlocal template_ready
        statements.append((env["PGDATABASE"], statement))
        if statement.startswith("SELECT current_database()='aerodb'"):
            return "t"
        if statement == "SELECT current_database()":
            return env["PGDATABASE"]
        if statement.startswith("SELECT (pg_get_userbyid(datdba)"):
            return "true" if template_ready else ""
        if statement.startswith('ALTER DATABASE "retention_seed_'):
            template_ready = True
        if statement.startswith("SELECT count(*) FROM pg_stat_activity"):
            return "0"
        if statement.startswith("SELECT json_build_object"):
            return '{"databaseBytes":1,"clusterDatabaseBytes":8,"walBytes":16}'
        return ""

    def pytest_command(command, *, env, **kwargs):
        if command[:4] == ["corepack", "pnpm", "--filter", "@aerodb/db"]:
            assert env['PGDATABASE'].startswith('retention_seed_')
            assert env['DATABASE_URL'].endswith('/' + env['PGDATABASE'])
            assert kwargs == {'cwd': ROOT, 'check': True, 'timeout': 300}
            preparations.append(command[-1])
            return SimpleNamespace(returncode=0)
        assert template_ready and preparations == ['migrate', 'seed']
        private_environments.append(dict(env))
        commands.append((env["PGDATABASE"], env["DATABASE_URL"], command))
        return SimpleNamespace(returncode=0)

    with monkeypatch.context() as patched:
        patched.setattr(retention_database, 'LOCK_ROOT', tmp_path / 'native-retention-locks')
        patched.setattr(retirement_runner, "os", SimpleNamespace(environ=environment, pathsep=os.pathsep))
        patched.setattr(retirement_runner, "sql", database)
        patched.setattr(retirement_runner, "subprocess", SimpleNamespace(run=pytest_command))
        for name, arguments in [
            (name, [str(index)]) for name in ("engine-retention", "closed-job-file-verification")
            for index in range(3)
        ] + [("cancelled-historical-release", [])]:
            environment["DEVCOORDINATOR_CHECK_NAME"] = name
            assert retirement_runner.main(arguments) == 0
        for key, value in (("NODE_ENV", "production"), ("PGPORT", "5544"),
                           ("DEVCOORDINATOR_CHECK_NAME", "unregistered-check")):
            with pytest.raises(RuntimeError, match="Coordinator run PostgreSQL fixture"):
                retirement_runner.test_cluster({**environment, key: value})
        environment["DEVCOORDINATOR_CHECK_NAME"] = "engine-retention"
        before = len(statements)
        for arguments in ([], ["3"], ["0", "1"]):
            with pytest.raises(RuntimeError, match="one declared shard"):
                retirement_runner.main(arguments)
        assert len(statements) == before
        # A receipt is not a new permission: housekeeping accepts only the
        # same disposable run, role, loopback service and exact private DB.
        for key, value in (("NODE_ENV", "production"), ("PGPORT", "5544"),
                           ("PGDATABASE", "aerodb"), ("PGUSER", "other"),
                           ("DEVCOORDINATOR_RUN_ID", "unregistered"),
                           (retention_database.PREPARED, "different-run"),
                           ("PGSERVICE", "live")):
            with pytest.raises(RuntimeError, match="exact disposable fixture"):
                retention_database.maintenance_environment({**private_environments[0], key: value})
        checkpoint_queries = []
        retention_database.checkpoint_boundary(private_environments[0],
            query=lambda env, query: checkpoint_queries.append((env, query)) or '')
        maintenance, checkpoint = checkpoint_queries[0]
        assert maintenance['PGDATABASE'] == 'aerodb'
        assert maintenance['DATABASE_URL'].endswith('/aerodb')
        assert "SET statement_timeout='30s'" in checkpoint
        assert 'pg_try_advisory_lock' in checkpoint
        assert 'pg_wal_lsn_diff(pg_current_wal_lsn(),redo_lsn)>=33554432' in checkpoint
        assert '\\if :due\n          CHECKPOINT;' in checkpoint
        # Refuse an unproven template without cloning, seeding or dropping it.
        before = len(statements), len(preparations)
        with pytest.raises(RuntimeError, match="different owner or preparation receipt"):
            with retention_database.prepared_database(environment,
                    retirement_runner.test_cluster(environment), query=lambda *_: 'false', run=pytest_command):
                pytest.fail('unowned template admitted')
        assert (len(statements), len(preparations)) == before
        lock = next(retention_database.LOCK_ROOT.iterdir())
        assert retention_database.LOCK_ROOT.stat().st_mode & 0o777 == 0o700
        assert lock.stat().st_mode & 0o777 == 0o600
    databases = [name for name, _, _ in commands]
    assert len(set(databases)) == 7 and "aerodb" not in databases
    for name, url, command in commands:
        assert url.endswith("/" + name)
        assert command[:4] == [sys.executable, "scripts/dev/run-test-scratch.py", "--tmpfs-fallback", "--"]
        assert "--junitxml=" + str(tmp_path / "diagnostics/report.xml") in command
    for index, (_, _, command) in enumerate(commands[:3]):
        assert "tests/test_hz_processor_custody.py" in command
        assert "apps/sweeper/test/test_processor_working_file_probe.py" in command
        assert command[command.index("-k") + 1] == "not cancelled_historical"
        assert command[command.index("--closed-retention-shard") + 1] == str(index)
    for index, (_, _, command) in enumerate(commands[3:6]):
        assert "-k" not in command
        assert "tests/test_hz_processor_custody.py" not in command
        assert command[command.index("--closed-retention-shard") + 1] == str(index)
    assert commands[6][2][-4:] == ["-k", "cancelled_historical", "-o", "tmp_path_retention_policy=failed"]
    creations = [query for _, query in statements if query.startswith("CREATE DATABASE ")]
    assert len(creations) == 8
    assert creations[0].startswith('CREATE DATABASE "retention_seed_')
    assert creations[0].endswith('TEMPLATE template0;')
    assert all('TEMPLATE "retention_seed_' in query and query.endswith('STRATEGY FILE_COPY;')
               for query in creations[1:])
    assert preparations == ['migrate', 'seed']
    assert all(env[retention_database.PREPARED] == retention_database.receipt(environment)
               for env in private_environments)
    assert len([query for _, query in statements if query.startswith("DROP DATABASE ")]) == 7
    assert not any('ALTER SYSTEM' in query or 'GRANT ' in query for _, query in statements)

    spec = importlib.util.spec_from_file_location("retention_shard", DRIVER.with_name("retention_shard.py"))
    partition = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(partition)
    items = [SimpleNamespace(nodeid=f"test_retention.py::case_{index}[parameter]") for index in range(1000)]
    groups = []
    for shard in range(partition.SHARDS):
        removed = []
        config = SimpleNamespace(
            getoption=lambda _, shard=shard: shard,
            hook=SimpleNamespace(pytest_deselected=lambda *, items: removed.extend(items)),
        )
        selected = items.copy()
        partition.pytest_collection_modifyitems(config, selected)
        group = {item.nodeid for item in selected}
        assert group | {item.nodeid for item in removed} == {item.nodeid for item in items}
        assert not group.intersection(item.nodeid for item in removed)
        reordered = list(reversed(items))
        partition.pytest_collection_modifyitems(config, reordered)
        assert {item.nodeid for item in reordered} == group
        assert all(not group.intersection(previous) for previous in groups)
        groups.append(group)
    assert len(groups) == 3
    assert set.union(*groups) == {item.nodeid for item in items}
    custody_marker = '    if [ "$1" = custody ]; then\n'
    assert closed_driver.count(custody_marker) == 1
    custody, node = closed_driver.split(custody_marker, 1)[1].split("\n    fi\n", 1)
    custody_commands = [line.strip() for line in custody.splitlines()
                        if line.strip() and not line.lstrip().startswith("#")]
    api_suites = ' --no-file-parallelism test/processor-working-file-source.test.ts test/processor-working-file-journey.test.ts'
    api = 'corepack pnpm --filter @aerodb/api exec vitest run' + api_suites
    worker_suites = ' --no-file-parallelism test/retention.test.ts test/closed-progressive-retention.test.ts test/processor-working-file-probe.test.ts test/registered-retention-owner.test.ts'
    assert custody_commands == [
        'case "${2:-sweeper}" in',
        'native)',
        'exec ' + wrapper + '"$python" -m pytest -o tmp_path_retention_policy=failed tests/test_hz_processor_custody.py apps/sweeper/test/test_processor_working_file_probe.py -q --junitxml="${DEVCOORDINATOR_DIAGNOSTICS_DIR:?}/report.xml" ;;',
        'api|sweeper) ;;',
        '*) exit 2 ;;',
        'esac',
        'corepack pnpm --filter @aerodb/db migrate',
        'corepack pnpm --filter @aerodb/db seed',
        'if [ "${2:-sweeper}" = api ]; then',
        'exec ' + wrapper + 'bash scripts/dev/run-vitest-with-diagnostics.sh @aerodb/api' + api_suites,
        'fi',
        'exec ' + wrapper + 'bash scripts/dev/run-vitest-with-diagnostics.sh @aerodb/sweeper' + worker_suites,
    ]
    node_commands = [line.strip() for line in node.splitlines()
                     if line.strip() and not line.lstrip().startswith("#")]
    assert node_commands[:3] == [
        wrapper + 'corepack pnpm --filter @aerodb/sweeper exec vitest run' + worker_suites,
        wrapper + api,
        'exec corepack pnpm --filter @aerodb/db exec vitest run test/campaign-profile-enrollment.test.ts -t "delivers an exact physical case beside a retained terminal material diagnostic" ;;',
    ]
    assert not any('pytest' in command for command in node_commands)
    retention = {check["name"]: check for check in graphs["closed-progressive-retention"]["check"]}
    for name, mode in (("engine-retention", "engine"), ("retention", "node")):
        assert retention[name]["case_command" if name == "engine-retention" else "command"] == [
            "/bin/sh", "scripts/dev/check-closed-retention.sh", mode,
        ]

    commands = {
        ("local-steady-startup", "startup-and-adjacent-contracts"): [
            "/home/holyglory/XFoilFOAM/.venv/bin/python", "-m", "pytest", "tests/test_local_steady_startup.py",
            "tests/test_compressible_execution.py", "tests/test_rans_hold_continuation.py", "tests/test_retention.py",
            "tests/test_local_steady_convergence.py", "tests/test_material_domain.py", "tests/test_oscillating_steady.py",
            "tests/test_mach3_failure_reproduction.py", "-q"],
        ("pressure-initialization", "initialization"): [
            "/home/holyglory/XFoilFOAM/.venv/bin/python", "-m", "pytest", "tests/test_potential_initialization.py",
            "tests/test_compressible_execution.py", "tests/test_targeted_urans_warmstart.py", "tests/test_retention.py",
            "tests/test_frame_track.py", "-q"],
        ("progressive", "restart-retention-native"): [
            "/home/holyglory/.local/bin/uv", "run", "--no-sync", "-m", "pytest", "tests/test_retention.py",
            "tests/test_compressible_execution.py::test_failed_steady_cold_retry_preserves_bytes_before_starting_clean", "-q"],
    }
    direct = {(graph, check["name"]): check
              for graph, declaration in graphs.items() if isinstance(declaration, dict)
              for check in declaration.get("check", [])
              if "tests/test_retention.py" in check.get("command", [])}
    assert direct.keys() == commands.keys()
    for key, command in commands.items():
        python = "/usr/bin/python3" if key[0] == "progressive" else command[0]
        assert direct[key]["command"] == [python, "scripts/dev/run-test-scratch.py", "--tmpfs-fallback", "--", *command]
        if key[0] != "progressive":
            assert graphs[key[0]]["timeout_seconds"] == 28800
            assert {**graphs[key[0]].get("env", {}), **direct[key].get("env", {})} == {
                "PYTHONPATH": "src", "PYTHONDONTWRITEBYTECODE": "1"}


def r14_report(profile):
    existing = {"engine": engine_report, "campaign": completion_campaign_report, "authority": authority_report}
    if profile in existing:
        return existing[profile]()
    suite = ET.Element("testsuite", name=f"R14 {profile} fixture")
    if profile == "engine-evidence":
        ET.SubElement(suite, "testcase", classname="tests.test_evidence_archive_verify_api", name="test_authenticated_bytes")
    return add_r14_cases(suite, profile)


@pytest.mark.parametrize("profile", sorted({profile for profile, *_ in R14_CASES}))
def test_r14_profiles_require_all_fresh_behavioral_passes(tmp_path, profile):
    result, coverage = verify(tmp_path, r14_report(profile), profile)
    assert result.returncode == 0, result.stderr
    assert coverage.get("failures") == "0"


@pytest.mark.parametrize("profile,guard,module,name,change", [
    (*case, change) for case in R14_CASES
    for change in (
        ("absent", "skipped", "failure", "error", "wrong-module", "name-prefix", "name-suffix", "duplicate")
        + (("automatic-id-suffix",) if case[1].startswith("r14-marched-initializer-") else ())
    )
])
def test_r14_coverage_rejects_missing_or_substituted_behavior(tmp_path, profile, guard, module, name, change):
    suite = r14_report(profile)
    case = next(case for case in suite if case.get("classname") == module and case.get("name") == name)
    other = next((other for other in suite if other is not case), ET.Element("testcase", name="unrelated fixture"))
    if change == "wrong-module":
        case.set("classname", "test/unrelated.test.ts")
    elif change in ("name-prefix", "name-suffix"):
        case.set("name", "unrelated " + name if change == "name-prefix" else name + " unrelated")
    elif change == "automatic-id-suffix":
        fidelity = "precalc" if "[precalc-" in name else "full"
        case.set("name", name[:-1] + f"-{fidelity}-aoas0]")
    elif change == "duplicate":
        suite.remove(case)
        suite.extend([deepcopy(other), deepcopy(other)])
    elif change == "absent":
        suite.remove(case)
    else:
        ET.SubElement(case, change)
    result, coverage = verify(tmp_path, suite, profile)
    assert result.returncode == 1, result.stdout
    assert coverage.find(f"testcase[@name='{guard}']/failure") is not None
    assert int(coverage.get("failures")) == 1


def test_r14_graph_keeps_separate_database_cases_and_complete_suites(tmp_path):
    configuration = (ROOT / ".devcoordinator.toml").read_bytes()
    assert len(configuration) <= 262144
    graphs = tomllib.loads(configuration.decode())["test"]
    graph = graphs["stalled-campaign-recovery"]
    checks = {check["name"]: check for check in graph["check"]}
    cases = checks["backend-integration"]["cases"]
    for profile, workspace, module, database in (
        ("force-core", "@aerodb/core", "test/rans-hold-certificate-contract.test.ts", None),
        ("force-cache", "@aerodb/db", "test/polar-cache-atomicity.test.ts", "force-evidence"),
        ("force-fit", "@aerodb/db", "test/progressive-fit-archived-evidence.test.ts", "force-evidence"),
    ):
        expected = {"id": profile, "args": [profile]}
        if database is not None:
            expected["postgres"] = database
        assert [case for case in cases if case["id"] == profile] == [expected]
        _, *selected = profile_setup(tmp_path, profile, dict(os.environ))
        assert selected == [workspace, module]  # No title filter may hide a new case.
    assert [case for case in cases if case["id"] == "force-precalc"] == [
        {"id": "force-precalc", "args": ["force-precalc"], "postgres": "force-evidence"}]
    _, *precalc = profile_setup(tmp_path, "force-precalc", dict(os.environ))
    assert precalc[:-1] == ["@aerodb/db", "test/precalc-continuation-progress.test.ts", "-t"]
    assert precalc[-1].split("|") == ["accepts the exact numbered retained coefficient dialect",
                                      "does not restart from malformed coefficient member"]
    _, *campaign = profile_setup(tmp_path, "campaign", dict(os.environ))
    for profile, _, _, name in R14_CASES:
        if profile == "campaign":
            assert re.search(campaign[-1], name)
        if profile == "force-precalc":
            assert re.search(precalc[-1], name)
    _, *evidence = profile_setup(tmp_path, "engine-evidence", dict(os.environ))
    assert evidence == ["tests/test_retention.py", "tests/test_evidence_archive_verify_api.py",
                        "tests/test_retained_polar_measurement.py"]
    # Both the alias and diagnostic delivery regressions run in the existing
    # worker suite. Keep that invocation unfiltered and its seeded DB separate.
    replay = next(check for check in graphs["progressive-report-archive"]["check"] if check["name"] == "worker-replay")
    assert replay["command"] == ["/bin/bash", "scripts/dev/run-vitest-with-diagnostics.sh",
                                 "@aerodb/sweeper", "test/progressive-worker-outbox-replay.test.ts"]
    assert "seed" in replay["requires"]
    reclamation = next(
        check for check in graphs["progressive-report-archive"]["check"]
        if check["name"] == "science-duplicate-reclamation"
    )
    assert reclamation["after"] == ["worker-replay", "closed-job-custody"]


def test_registered_postgres_templates_partition_capacity_and_keep_empty_schema():
    graphs = tomllib.loads((ROOT / ".devcoordinator.toml").read_text())["test"]
    # Independent pins: a template name alone does not partition the pool.
    # Its ordered source paths AND bytes must differ from every other group.
    groups = {
        "progressive-report-archive": {
            "worker-custody": (["pg16", "locks"], [
                ("native-report-prefix", "native-prefix-postgres"),
                ("legacy-worker-custody-contention", "isolated-worker"),
                ("legacy-custody", "isolated-custody"),
                ("pilot-native", "handoff")]),
            "relation-retention": (["pg16", "jsonb"], [
                ("legacy-report-storage", "empty-schema"),
                ("closed-job-custody", "closed-job-api"),
                ("closed-job-custody", "closed-job-database"),
                ("worker-report-native-reclamation", "disposable-relation")]),
            "legacy-transport": (["pg16", "jsonb", "locks"], [
                ("legacy-result-transport", "transport-schema")]),
            "science-reclamation": (["pg16", "cte", "jsonb"], [
                ("science-duplicate-reclamation", "isolated-owner")]),
            "report-protocol": (["pg16", "jsonb", "time"], [
                ("report-protocol", "isolated-retention"),
                ("terminal-recovery", "recovery")]),
        },
        "stalled-campaign-recovery": {
            "campaign-selection": (["pg16", "cte"], [
                ("backend-integration", name) for name in (
                    "ordinary-original", "stage-selection", "settlement", "unused-checkpoint")]),
            "worker-authority": (["pg16", "cte", "locks"], [
                ("backend-integration", name) for name in (
                    "authority", "registered-retention", "restart-retention")]),
            "artifact-transfer": (["pg16", "locks", "time"], [
                ("backend-integration", name) for name in ("media", "media-uploads", "transfer-close")]),
            "force-evidence": (["pg16", "cte", "jsonb", "time"], [
                ("backend-integration", name) for name in ("force-cache", "force-fit", "force-precalc")]),
        },
    }
    fingerprints = set()
    for graph_name, expected_groups in groups.items():
        graph = graphs[graph_name]
        postgres = graph["postgres"]
        assert {key: value for key, value in postgres.items() if key != "templates"} == {
            "image": "postgres:16-alpine", "database": "aerodb", "user": "aerodb"}
        assert set(postgres["templates"]) == set(expected_groups)
        expected_cases = {}
        for template, (inputs, cases) in expected_groups.items():
            assert 1 <= len(cases) <= 4
            paths = [f"scripts/dev/postgres/{name}.sql" for name in inputs]
            assert postgres["templates"][template] == {"init_sql": paths}
            for path in paths:
                assert (ROOT / path).is_file() and (ROOT / path).resolve().is_relative_to(ROOT)
            fingerprint = tuple((path, (ROOT / path).read_bytes()) for path in paths)
            assert fingerprint not in fingerprints, (graph_name, template)
            fingerprints.add(fingerprint)
            for check, case in cases:
                assert (check, case) not in expected_cases
                expected_cases[check, case] = {
                    "id": case, "args": [] if graph_name == "progressive-report-archive" else [case],
                    "postgres": template}
        if graph_name == "progressive-report-archive":
            expected_cases["pilot-client", "client"] = {
                "id": "client", "args": ["@aerodb/engine-client", "test/local-time-step.test.ts",
                                          "test/solver-budget.test.ts", "test/progressive-execution.test.ts"]}
            expected_cases["pilot-client", "routing"] = {
                "id": "routing", "args": ["@aerodb/sweeper", "test/progressive-remote-admission.test.ts"]}
            terminal = next(c for c in graph["check"] if c["name"] == "terminal-recovery")
            assert terminal["after"] == ["worker-replay", "closed-job-custody"]
            assert terminal["case_command"] == ["/usr/bin/env"]
            enrollment = [
                "/bin/bash", "scripts/dev/run-vitest-with-diagnostics.sh", "@aerodb/db",
                "test/campaign-profile-enrollment.test.ts", "-t",
            ]
            stop = " and holds CPU through promise expiry until physical stop"
            dispatch = "progressive remote dispatch pins one exact request"
            # The registered intake test creates true HUB and worker DBs on
            # the governed run fixture. A case-only role cannot create DBs.
            expected_cases["terminal-recovery", "physical-stop"] = {
                "id": "physical-stop", "args": ["CAMPAIGN_ENROLLMENT_CASE_DB=0", *enrollment, dispatch + stop],
            }
            expected_cases["terminal-recovery", "recovery"]["args"] = [
                "CAMPAIGN_ENROLLMENT_CASE_DB=1", *enrollment,
                "terminal evidence inventory preserves exact ownership|"
                "recovers an authenticated mixed RANS promotion from a fresh stage-2 execution|"
                f"{dispatch}(?!{stop})|progressive remote dispatch composes only after authenticated capabilities"
            ]
            expected_cases["closed-job-custody", "closed-job-api"]["args"] = ["api"]
            expected_cases["closed-job-custody", "closed-job-native"] = {
                "id": "closed-job-native", "args": ["native"]}
            for index in range(3):
                expected_cases["closed-job-file-verification", f"native-{index}"] = {
                    "id": f"native-{index}", "args": [str(index)]}
        if graph_name == "stalled-campaign-recovery":
            expected_cases["backend-integration", "force-core"] = {"id": "force-core", "args": ["force-core"]}
            expected_cases["backend-integration", "diagnostics"] = {"id": "diagnostics", "args": ["diagnostics"]}
        cases = [(check["name"], case) for check in graph["check"] for case in check.get("cases", [])]
        assert len(cases) == len(expected_cases)
        assert {(check, case["id"]): case for check, case in cases} == expected_cases

    capabilities = {
        "pg16": ["current_setting('server_version_num')", ">= 160000"],
        "cte": ["WITH RECURSIVE", "UNION ALL", "array_agg("],
        "jsonb": ["MATERIALIZED", "repeat(", "pg_column_size(", "jsonb_build_object(", "::text::jsonb"],
        "locks": ["pg_try_advisory_xact_lock(", "hashtextextended("],
        "time": ["timestamp '", "interval '", "extract(epoch FROM"],
    }
    for name, fragments in capabilities.items():
        source = (ROOT / f"scripts/dev/postgres/{name}.sql").read_text()
        sql = re.sub(r"--[^\n]*", "", source).strip()
        assert all(fragment in sql for fragment in fragments), name
        assert re.match(r"(?:SELECT|WITH)\b", sql), name
        assert sql.endswith(";") and sql.count(";") == 1, name
        assert not re.search(
            r"\b(?:CREATE|ALTER|DROP|INSERT|UPDATE|DELETE|MERGE|INTO|TRUNCATE|COPY|GRANT|REVOKE|SET|RESET|DO|CALL)\b",
            sql, re.IGNORECASE), name
        assert "aerodb" not in sql and "dc2_seed_" not in sql, name
