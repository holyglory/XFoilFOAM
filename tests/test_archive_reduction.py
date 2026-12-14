"""Raw-archive clean-cycle reduction contract tests.

Legacy fixtures isolate raw numerical behavior; producer-shaped archives and
the optional sealed private replay exercise the official authenticated reader.
Transported summaries constrain revalidation but never replace raw evidence.
"""

from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from dataclasses import replace
import base64
import gzip
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
import shutil
import tarfile

import google_crc32c
import zstandard

import pytest

import airfoilfoam.archive_reduction as archive_reduction
from airfoilfoam.archive_reduction import (
    ArchiveReductionError,
    SteadyEquivalentArchiveRevalidation,
    reduce_remote_archive_clean_cycles,
)
from airfoilfoam.evidence_store import (
    ARCHIVE_MIME_TYPE,
    POINTER_SCHEMA_VERSION,
    EvidenceObjectStore,
    RemoteEvidencePointer,
)
from airfoilfoam.postprocess.unsteady import (
    CleanCycleAudit,
    CycleAudit,
    ForceHistory,
    PeriodEstimate,
)


class FakeVerifiedArchiveStore:
    """Small authenticating-member stand-in for the object-store boundary."""

    def __init__(self, members: dict[str, Path]):
        self.members = members
        self.verifications: list[tuple[RemoteEvidencePointer, bytes | None, bool]] = []

    @contextmanager
    def member_source(self, pointer: RemoteEvidencePointer, member_path: str):
        del pointer
        try:
            yield self.members[member_path]
        except KeyError as exc:  # Mirrors a missing authenticated member.
            raise RuntimeError(f"missing archive member {member_path}") from exc

    def verify_all_manifest_members(
        self,
        pointer: RemoteEvidencePointer,
        *,
        expected_manifest: bytes | None = None,
        fresh_download: bool = False,
    ) -> int:
        self.verifications.append((pointer, expected_manifest, fresh_download))
        # A real store verifies each manifest-declared checksum/size.  This
        # fake proves the reducer asks it to do so before trusting coefficients.
        return len(self.members)


def _pointer() -> RemoteEvidencePointer:
    return RemoteEvidencePointer(
        bucket="airfoils-pro-storage-bucket",
        object_key="solver-evidence/v1/sha256/aa/" + "a" * 64 + ".tar.zst",
        generation=18446744073709551615,
        stored_sha256="a" * 64,
        stored_size=1234,
        tar_sha256="b" * 64,
        tar_size=5678,
        crc32c="AAAAAA==",
        zstd_level=10,
        created_at="2026-07-28T00:00:00.000Z",
    )


def _write_coefficient_history(path: Path) -> tuple[float, float]:
    """12 cycles: an intentionally corrupt prefix then a clean 60 Hz tail."""
    frequency = 60.0
    period = 1.0 / frequency
    dt = period / 120.0
    rows = [
        "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) "
        "CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"
    ]
    for index in range(12 * 120 + 1):
        time_s = index * dt
        if time_s < 2.0 * period:
            # Deliberately nonphysical start-up/noise: a valid clean-tail
            # interpretation must exclude it rather than averaging it in.
            cl = 0.70 + 0.24 * math.sin(2.0 * math.pi * 23.0 * time_s)
            cd = 0.035 + 0.012 * math.cos(2.0 * math.pi * 37.0 * time_s)
            cm = -0.08 + 0.07 * math.sin(2.0 * math.pi * 17.0 * time_s)
        else:
            cl = 0.70 + 0.075 * math.sin(2.0 * math.pi * frequency * time_s)
            cd = 0.035 + 0.004 * math.sin(
                2.0 * math.pi * frequency * time_s + 0.35
            )
            cm = -0.08 + 0.012 * math.sin(
                2.0 * math.pi * frequency * time_s - 0.20
            )
        rows.append(
            f"{time_s:.12g} {cd:.12g} 0 0 {cl:.12g} 0 0 "
            f"{cm:.12g} 0 0 0 0 0"
        )
    path.write_text("\n".join(rows) + "\n")
    return frequency, period


def _write_flat_coefficient_history(
    path: Path,
    *,
    samples: int = 101,
    end_time: float = 0.4,
    corrupt_prefix: bool = False,
    cm_amplitude: float = 0.0,
    terminal_nonfinite: bool = False,
) -> None:
    """Small raw archive trace for no-shedding contract tests.

    At the manifest default c=0.1 m / U=30 m/s, the shared slow-wake horizon
    is 0.14 s.  A 0.4 s trace therefore lets tests prove that only the exact
    terminal horizon contributes to the accepted steady-equivalent result.
    """
    if samples < 2:
        raise ValueError("flat archive fixture needs at least two rows")
    rows = [
        "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) "
        "CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"
    ]
    for index in range(samples):
        time_s = end_time * index / (samples - 1)
        if corrupt_prefix and time_s < 0.12:
            cl = 0.7 + 0.2 * math.sin(2.0 * math.pi * 47.0 * time_s)
            cd = 0.035 + 0.02 * math.cos(2.0 * math.pi * 31.0 * time_s)
            cm = -0.08 + 0.1 * math.sin(2.0 * math.pi * 59.0 * time_s)
        else:
            cl = 0.7
            cd = 0.035
            cm = -0.08 + cm_amplitude * math.sin(2.0 * math.pi * 60.0 * time_s)
        rows.append(
            f"{time_s:.12g} {cd:.12g} 0 0 {cl:.12g} 0 0 "
            f"{cm:.12g} 0 0 0 0 0"
        )
    if terminal_nonfinite:
        # It is deliberately *after* the last valid time.  A permissive
        # numeric reader drops it, so this is the exact regression for the
        # raw_latest_time certificate boundary.
        time_s = end_time + end_time / max(samples - 1, 1)
        rows.append(
            f"{time_s:.12g} 0.035 0 0 nan 0 0 -0.08 0 0 0 0 0"
        )
    path.write_text("\n".join(rows) + "\n")


def _manifest(
    coefficient_path: str | None,
    field_times: list[float],
    *,
    transient_start: float | None = None,
) -> dict:
    files: list[dict[str, object]] = []
    if coefficient_path:
        files.append({"path": coefficient_path, "role": "force_coefficients"})
    files.extend(
        {
            "path": f"time_directories/{time_s:.12g}/U",
            "role": "time_directory",
        }
        for time_s in field_times
    )
    if transient_start is not None:
        files.append(
            {
                "path": "openfoam/transient/transient_start.json",
                "role": "transient_start_marker",
            }
        )
    return {
        "schemaVersion": 2,
        "chordM": 0.1,
        "speedMps": 30.0,
        "aoaDeg": 12.0,
        "unsteady": True,
        "files": files,
    }


def test_archive_coefficient_members_select_only_the_current_generation():
    entries = [
        {"path": "openfoam/postProcessing/forceCoeffs1/0/coefficient.dat", "role": "force_coefficients"},
        {"path": "openfoam/postProcessing/forceCoeffs1/0/coefficient_0.dat", "role": "force_coefficients"},
        {"path": "openfoam/postProcessing/forceCoeffs1/0/coefficient_12.dat", "role": "force_coefficients"},
        {"path": "openfoam/postProcessing/forceCoeffs1/10/coefficient.dat", "role": "force_coefficients"},
        {"path": "openfoam/postProcessing/forceCoeffs1/10/coefficient_2.dat", "role": "force_coefficients"},
    ]

    assert archive_reduction._coefficient_members(entries) == [
        "openfoam/postProcessing/forceCoeffs1/0/coefficient_12.dat",
        "openfoam/postProcessing/forceCoeffs1/10/coefficient_2.dat",
    ]


def test_archive_coefficient_members_refuse_ambiguous_numeric_generations():
    entries = [
        {"path": "openfoam/postProcessing/forceCoeffs1/0/coefficient_1.dat", "role": "force_coefficients"},
        {"path": "openfoam/postProcessing/forceCoeffs1/0/coefficient_01.dat", "role": "force_coefficients"},
    ]

    with pytest.raises(ArchiveReductionError, match="ambiguous force coefficient generations"):
        archive_reduction._coefficient_members(entries)


def test_archive_coefficient_members_refuse_mixed_dialects_and_segment_aliases():
    with pytest.raises(ArchiveReductionError, match="ambiguous force coefficient dialects"):
        archive_reduction._coefficient_members([
            {"path": "openfoam/postProcessing/forceCoeffs1/0/coefficient.dat", "role": "force_coefficients"},
            {"path": "openfoam/postProcessing/forceCoeffs1/0/forceCoeffs.dat", "role": "force_coefficients"},
        ])

    with pytest.raises(ArchiveReductionError, match="ambiguous force coefficient segments"):
        archive_reduction._coefficient_members([
            {"path": "openfoam/postProcessing/forceCoeffs1/0/coefficient.dat", "role": "force_coefficients"},
            {"path": "openfoam/postProcessing/forceCoeffs1/0.0/coefficient.dat", "role": "force_coefficients"},
            {"path": "openfoam/postProcessing/forceCoeffs1/10/coefficient.dat", "role": "force_coefficients"},
        ])


def test_archive_reduction_does_not_fall_back_to_an_older_generation(tmp_path: Path):
    old = tmp_path / "coefficient.dat"
    _write_flat_coefficient_history(old)
    current = tmp_path / "coefficient_1.dat"
    current.write_text("# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)\n")
    old_member = "postProcessing/forceCoeffs1/0/coefficient.dat"
    current_member = "postProcessing/forceCoeffs1/0/coefficient_1.dat"
    manifest = _manifest(current_member, [])
    manifest["files"].insert(0, {"path": old_member, "role": "force_coefficients"})
    manifest_path = tmp_path / "evidence_manifest.json"
    manifest_path.write_bytes(json.dumps(manifest, sort_keys=True).encode("utf-8"))
    store = FakeVerifiedArchiveStore(
        {
            "evidence_manifest.json": manifest_path,
            old_member: old,
            current_member: current,
        }
    )

    with pytest.raises(ArchiveReductionError, match="force coefficient members cannot be reduced"):
        reduce_remote_archive_clean_cycles(store, _pointer(), fidelity="urans_full")


def test_raw_archive_backfill_excludes_corrupt_startup_and_records_clean_cycles(
    tmp_path: Path,
) -> None:
    coefficient_member = "postProcessing/forceCoeffs1/0/coefficient.dat"
    coefficient_path = tmp_path / "coefficient.dat"
    _frequency, period = _write_coefficient_history(coefficient_path)
    # Twenty-five genuine field writes per period; these are archive facts,
    # not a generated frame track.
    field_times = [
        period * (cycle + frame / 25.0)
        for cycle in range(12)
        for frame in range(25)
    ]
    manifest_bytes = json.dumps(
        _manifest(coefficient_member, field_times, transient_start=0.0),
        sort_keys=True,
    ).encode("utf-8")
    manifest_path = tmp_path / "evidence_manifest.json"
    manifest_path.write_bytes(manifest_bytes)
    transient_start_path = tmp_path / "transient_start.json"
    transient_start_path.write_text(json.dumps({"transient_start": 0.0}))
    store = FakeVerifiedArchiveStore(
        {
            "evidence_manifest.json": manifest_path,
            coefficient_member: coefficient_path,
            "openfoam/transient/transient_start.json": transient_start_path,
        }
    )

    reduction = reduce_remote_archive_clean_cycles(
        store,
        _pointer(),
        fidelity="urans_precalc",
    )

    assert reduction.state == "accepted"
    assert reduction.point["force_history"] is None
    assert reduction.point.get("frame_track") is None
    certificate = reduction.point["urans_cycle_certificate"]
    assert certificate is not None
    assert certificate["certified"] is True
    assert certificate["required_clean_cycles"] == 3
    assert certificate["selected_cycle_start_index"] is not None
    selected = [
        cycle for cycle in certificate["cycles"] if cycle["disposition"] == "selected"
    ]
    # The archive may contain a longer clean tail, but FAST's immutable
    # publication interpretation owns exactly the final three cycles.
    assert len(selected) == 3
    assert certificate["terminal_clean_cycles"] >= len(selected)
    assert min(cycle["field_frames"] for cycle in selected) >= 20
    # The first two physical periods were corrupt and must be excluded.  Cycle
    # indices are local to the selected tail candidate, so assert time rather
    # than incorrectly treating them as global history indices.
    assert min(cycle["t_start"] for cycle in selected) >= 2.0 * period
    assert reduction.point["cl"] == pytest.approx(0.70, abs=0.01)
    assert reduction.point["cd"] == pytest.approx(0.035, abs=0.002)
    assert len(store.verifications) == 1
    verified_pointer, verified_manifest, fresh_download = store.verifications[0]
    assert verified_pointer == _pointer()
    assert verified_manifest == manifest_bytes
    assert fresh_download is True


def test_raw_archive_backfill_does_not_hide_a_terminal_nonfinite_coefficient(
    tmp_path: Path,
) -> None:
    """A raw NaN remains a failed final period, not an interpolated clean tail."""
    coefficient_member = "postProcessing/forceCoeffs1/0/coefficient.dat"
    coefficient_path = tmp_path / "coefficient.dat"
    _frequency, period = _write_coefficient_history(coefficient_path)
    lines = coefficient_path.read_text().splitlines()
    # The helper writes 120 coefficient rows per physical period.  Put the
    # defect well inside the final one so it cannot be dismissed as a partial
    # terminal write or a cycle-boundary ambiguity.
    fields = lines[-60].split()
    fields[4] = "nan"  # Cl
    lines[-60] = " ".join(fields)
    coefficient_path.write_text("\n".join(lines) + "\n")
    field_times = [
        period * (cycle + frame / 25.0)
        for cycle in range(12)
        for frame in range(25)
    ]
    manifest_bytes = json.dumps(
        _manifest(coefficient_member, field_times, transient_start=0.0),
        sort_keys=True,
    ).encode("utf-8")
    manifest_path = tmp_path / "evidence_manifest.json"
    manifest_path.write_bytes(manifest_bytes)
    transient_start_path = tmp_path / "transient_start.json"
    transient_start_path.write_text(json.dumps({"transient_start": 0.0}))
    store = FakeVerifiedArchiveStore(
        {
            "evidence_manifest.json": manifest_path,
            coefficient_member: coefficient_path,
            "openfoam/transient/transient_start.json": transient_start_path,
        }
    )

    reduction = reduce_remote_archive_clean_cycles(
        store,
        _pointer(),
        fidelity="urans_precalc",
    )

    # The archive already used the full FAST recovery budget, so the failure
    # is critical rather than a request to integrate beyond its authenticated
    # physical interval.  Either result is preferable to a false acceptance.
    assert reduction.state == "recovery_exhausted"
    certificate = reduction.point["urans_cycle_certificate"]
    assert certificate is not None
    assert certificate["certified"] is False
    assert any(
        "non-finite coefficient sample" in cycle["reasons"]
        for cycle in certificate["cycles"]
    )


def test_raw_archive_backfill_reports_missing_force_evidence_after_full_manifest_check(
    tmp_path: Path,
) -> None:
    manifest_bytes = json.dumps(_manifest(None, []), sort_keys=True).encode("utf-8")
    manifest_path = tmp_path / "evidence_manifest.json"
    manifest_path.write_bytes(manifest_bytes)
    store = FakeVerifiedArchiveStore({"evidence_manifest.json": manifest_path})

    reduction = reduce_remote_archive_clean_cycles(
        store,
        _pointer(),
        fidelity="urans_full",
    )

    assert reduction.state == "missing_evidence"
    assert reduction.point["force_history"] is None
    assert reduction.point["urans_cycle_certificate"] is None
    assert "force coefficient" in reduction.diagnostics["reason"]
    assert len(store.verifications) == 1
    assert store.verifications[0][2] is True


def test_raw_archive_backfill_routes_a_damaged_final_cycle_to_exact_continuation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A real cadence plus one damaged terminal cycle is recoverable.

    This is deliberately not a synthetic frame track: the manifest contains
    saved time-directory facts.  A cadence audit marks the last physical cycle
    as corrupt, so a FAST interpretation cannot publish its final three-cycle
    suffix.  The reducer must preserve the authenticated archive and request
    a bounded exact-case continuation rather than declaring the old result a
    terminal rerun.
    """
    coefficient_member = "postProcessing/forceCoeffs1/0/coefficient.dat"
    coefficient_path = tmp_path / "coefficient.dat"
    _frequency, period = _write_coefficient_history(coefficient_path)
    field_times = [
        period * (cycle + frame / 25.0)
        for cycle in range(12)
        for frame in range(25)
    ]
    # This archived transient began after a saved steady/init prefix. The
    # reducer must derive the recovery cap from this authenticated boundary,
    # not from the older coefficient rows retained for forensic context.
    transient_start = 8.0 * period
    manifest_bytes = json.dumps(
        _manifest(
            coefficient_member,
            field_times,
            transient_start=transient_start,
        ),
        sort_keys=True,
    ).encode("utf-8")
    manifest_path = tmp_path / "evidence_manifest.json"
    manifest_path.write_bytes(manifest_bytes)
    transient_start_path = tmp_path / "transient_start.json"
    transient_start_path.write_text(
        json.dumps({"transient_start": transient_start})
    )
    store = FakeVerifiedArchiveStore(
        {
            "evidence_manifest.json": manifest_path,
            coefficient_member: coefficient_path,
            "openfoam/transient/transient_start.json": transient_start_path,
        }
    )
    # The recurrence detector proved a cadence, but its tail selector did not
    # certify a publishable suffix because the last saved physical cycle had
    # a discontinuity.  Model that narrow recovery boundary directly: it
    # belongs to the archive reducer, not to a particular FFT bin choice.
    corrupt_final = CycleAudit(
        index=3,
        start=3.0 * period,
        end=4.0 * period,
        samples=120,
        frames=25,
        phase_gap=0.01,
        phase_shift_bins=0,
        cl_mean=0.7,
        cd_mean=0.035,
        cm_mean=-0.08,
        cl_shape_error=0.01,
        cd_shape_error=0.01,
        cm_shape_error=0.01,
        cl_amplitude_deviation=0.01,
        cd_amplitude_deviation=0.01,
        cm_amplitude_deviation=0.01,
        cl_high_frequency=0.2,
        cd_high_frequency=0.0,
        cm_high_frequency=0.0,
        hard_reasons=("cl high-frequency burst",),
        soft_reasons=(),
    )
    audit = CleanCycleAudit(
        period_s=period,
        phase_samples=96,
        cycles=(corrupt_final,),
        terminal_clean_cycles=0,
        required_clean_cycles=3,
        template_cycles=0,
        shape_error=0.2,
    )
    monkeypatch.setattr(archive_reduction, "clean_periodic_tail", lambda *_a, **_k: None)
    monkeypatch.setattr(
        archive_reduction,
        "estimate_period",
        lambda *_a, **_k: PeriodEstimate(
            period_s=period,
            ambiguous=False,
            first_half_s=period,
            second_half_s=period,
        ),
    )
    monkeypatch.setattr(
        archive_reduction,
        "audit_period_cycles",
        lambda *_a, **_k: audit,
    )

    reduction = reduce_remote_archive_clean_cycles(
        store,
        _pointer(),
        fidelity="urans_precalc",
    )

    assert reduction.state == "continuation_required"
    certificate = reduction.point["urans_cycle_certificate"]
    assert certificate is not None
    assert certificate["certified"] is False
    assert certificate["terminal_clean_cycles"] == 0
    assert reduction.diagnostics["requiredCleanCycles"] == 3
    # A damaged terminal cycle gets the bounded three-period recovery chunk.
    assert reduction.diagnostics["recommendedAdditionalPeriods"] == 3
    assert "periodic cadence" in reduction.diagnostics["reason"]
    assert len(store.verifications) == 1
    assert store.verifications[0][2] is True


def test_raw_archive_backfill_never_continues_without_authenticated_transient_origin(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A damaged tail without the source trajectory boundary needs a rerun.

    Counting retained coefficient rows would make a stale steady prefix look
    like actual transient progress and can both exhaust the cap early and
    authorize a continuation from an unknown case.  The archive must carry its
    authenticated `transient_start` marker before the reducer can request more
    same-case periods.
    """
    coefficient_member = "postProcessing/forceCoeffs1/0/coefficient.dat"
    coefficient_path = tmp_path / "coefficient.dat"
    _frequency, period = _write_coefficient_history(coefficient_path)
    manifest_path = tmp_path / "evidence_manifest.json"
    manifest_path.write_bytes(
        json.dumps(
            _manifest(
                coefficient_member,
                [period * (cycle + frame / 25.0) for cycle in range(12) for frame in range(25)],
            ),
            sort_keys=True,
        ).encode("utf-8")
    )
    store = FakeVerifiedArchiveStore(
        {
            "evidence_manifest.json": manifest_path,
            coefficient_member: coefficient_path,
        }
    )
    corrupt = CycleAudit(
        index=0,
        start=0.0,
        end=period,
        samples=120,
        frames=25,
        phase_gap=0.01,
        phase_shift_bins=0,
        cl_mean=0.7,
        cd_mean=0.035,
        cm_mean=-0.08,
        cl_shape_error=0.01,
        cd_shape_error=0.01,
        cm_shape_error=0.01,
        cl_amplitude_deviation=0.01,
        cd_amplitude_deviation=0.01,
        cm_amplitude_deviation=0.01,
        cl_high_frequency=0.2,
        cd_high_frequency=0.0,
        cm_high_frequency=0.0,
        hard_reasons=("cl high-frequency burst",),
        soft_reasons=(),
    )
    audit = CleanCycleAudit(
        period_s=period,
        phase_samples=96,
        cycles=(corrupt,),
        terminal_clean_cycles=0,
        required_clean_cycles=3,
        template_cycles=0,
        shape_error=0.2,
    )
    monkeypatch.setattr(archive_reduction, "clean_periodic_tail", lambda *_a, **_k: None)
    monkeypatch.setattr(
        archive_reduction,
        "estimate_period",
        lambda *_a, **_k: PeriodEstimate(
            period_s=period,
            ambiguous=False,
            first_half_s=period,
            second_half_s=period,
        ),
    )
    monkeypatch.setattr(
        archive_reduction,
        "audit_period_cycles",
        lambda *_a, **_k: audit,
    )

    reduction = reduce_remote_archive_clean_cycles(
        store,
        _pointer(),
        fidelity="urans_precalc",
    )

    assert reduction.state == "rerun_required"
    assert "same-case transient start" in reduction.diagnostics["reason"]
    assert "recommendedAdditionalPeriods" not in reduction.diagnostics


@pytest.mark.parametrize(
    ("fidelity", "audited_periods", "required_cycles"),
    [
        ("urans_precalc", 9, 3),
        ("urans_full", 12, 5),
    ],
)
def test_raw_archive_backfill_marks_the_explicit_clean_cycle_cap_critical(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fidelity: str,
    audited_periods: int,
    required_cycles: int,
) -> None:
    """FAST 9 / FINAL 12 measured periods are terminal, never requeued."""

    coefficient_member = "postProcessing/forceCoeffs1/0/coefficient.dat"
    coefficient_path = tmp_path / "coefficient.dat"
    _frequency, period = _write_coefficient_history(coefficient_path)
    field_times = [
        period * (cycle + frame / 25.0)
        for cycle in range(12)
        for frame in range(25)
    ]
    manifest_bytes = json.dumps(
        _manifest(coefficient_member, field_times, transient_start=0.0),
        sort_keys=True,
    ).encode("utf-8")
    manifest_path = tmp_path / "evidence_manifest.json"
    manifest_path.write_bytes(manifest_bytes)
    transient_start_path = tmp_path / "transient_start.json"
    transient_start_path.write_text(json.dumps({"transient_start": 0.0}))
    store = FakeVerifiedArchiveStore(
        {
            "evidence_manifest.json": manifest_path,
            coefficient_member: coefficient_path,
            "openfoam/transient/transient_start.json": transient_start_path,
        }
    )
    audit = CleanCycleAudit(
        period_s=period,
        phase_samples=96,
        cycles=tuple(
            CycleAudit(
                index=index,
                start=index * period,
                end=(index + 1) * period,
                samples=120,
                frames=25,
                phase_gap=0.01,
                phase_shift_bins=0,
                cl_mean=0.7,
                cd_mean=0.035,
                cm_mean=-0.08,
                cl_shape_error=0.01,
                cd_shape_error=0.01,
                cm_shape_error=0.01,
                cl_amplitude_deviation=0.01,
                cd_amplitude_deviation=0.01,
                cm_amplitude_deviation=0.01,
                cl_high_frequency=0.2,
                cd_high_frequency=0.0,
                cm_high_frequency=0.0,
                hard_reasons=("cl high-frequency burst",),
                soft_reasons=(),
            )
            for index in range(audited_periods)
        ),
        terminal_clean_cycles=0,
        required_clean_cycles=required_cycles,
        template_cycles=0,
        shape_error=0.2,
    )
    monkeypatch.setattr(archive_reduction, "clean_periodic_tail", lambda *_a, **_k: None)
    monkeypatch.setattr(
        archive_reduction,
        "estimate_period",
        lambda *_a, **_k: PeriodEstimate(
            period_s=period,
            ambiguous=False,
            first_half_s=period,
            second_half_s=period,
        ),
    )
    monkeypatch.setattr(
        archive_reduction,
        "audit_period_cycles",
        lambda *_a, **_k: audit,
    )

    reduction = reduce_remote_archive_clean_cycles(
        store,
        _pointer(),
        fidelity=fidelity,
    )

    assert reduction.state == "recovery_exhausted"
    assert reduction.point["urans_cycle_certificate"] is not None
    assert reduction.diagnostics["critical"] is True
    assert reduction.diagnostics["auditedPeriods"] == audited_periods
    assert reduction.diagnostics["maximumPeriods"] == audited_periods
    assert reduction.diagnostics["requiredCleanCycles"] == required_cycles
    assert "recommendedAdditionalPeriods" not in reduction.diagnostics


def _flat_archive_reduction(
    tmp_path: Path,
    *,
    samples: int = 101,
    end_time: float = 0.4,
    corrupt_prefix: bool = False,
    cm_amplitude: float = 0.0,
    terminal_nonfinite: bool = False,
) -> tuple[object, Path]:
    coefficient_member = "postProcessing/forceCoeffs1/0/coefficient.dat"
    coefficient_path = tmp_path / "flat-coefficient.dat"
    _write_flat_coefficient_history(
        coefficient_path,
        samples=samples,
        end_time=end_time,
        corrupt_prefix=corrupt_prefix,
        cm_amplitude=cm_amplitude,
        terminal_nonfinite=terminal_nonfinite,
    )
    manifest_bytes = json.dumps(
        _manifest(coefficient_member, [], transient_start=0.0), sort_keys=True
    ).encode("utf-8")
    manifest_path = tmp_path / "flat-evidence_manifest.json"
    manifest_path.write_bytes(manifest_bytes)
    transient_start_path = tmp_path / "flat-transient_start.json"
    transient_start_path.write_text(json.dumps({"transient_start": 0.0}))
    store = FakeVerifiedArchiveStore(
        {
            "evidence_manifest.json": manifest_path,
            coefficient_member: coefficient_path,
            "openfoam/transient/transient_start.json": transient_start_path,
        }
    )
    return (
        reduce_remote_archive_clean_cycles(
            store,
            _pointer(),
            fidelity="urans_precalc",
        ),
        coefficient_path,
    )


def test_archive_no_shedding_uses_only_the_clean_terminal_physical_horizon(
    tmp_path: Path,
) -> None:
    """A broken startup may be retained, but cannot bias an accepted mean."""
    reduction, _coefficient_path = _flat_archive_reduction(
        tmp_path,
        corrupt_prefix=True,
    )

    assert reduction.state == "accepted"
    assert reduction.diagnostics["regime"] == "steady_equivalent"
    certificate = reduction.point["no_shedding_certificate"]
    history = reduction.point["force_history"]
    assert certificate is not None
    assert history is not None
    assert reduction.point["unsteady"] is False
    assert reduction.point["urans_cycle_certificate"] is None
    # c=0.1, U=30 -> exact slow-wake floor 0.14 s; raw tail ends at 0.4 s.
    assert certificate["observation_start_time"] == pytest.approx(0.26)
    assert certificate["observation_end_time"] == pytest.approx(0.4)
    assert certificate["source_sample_count"] >= 20
    assert certificate["transport_sample_count"] >= 20
    assert history["t"][0] == pytest.approx(certificate["observation_start_time"])
    assert history["t"][-1] == pytest.approx(certificate["observation_end_time"])
    assert reduction.point["cl"] == pytest.approx(0.7)
    assert reduction.point["cd"] == pytest.approx(0.035)
    assert reduction.point["cm"] == pytest.approx(-0.08)


def test_archive_no_shedding_certificate_stamps_the_bounded_transport_witness() -> None:
    """Source statistics and the downsampled witness are separate facts.

    The intentionally inconsistent source summary models a damaged or stale
    transport projection.  The archive reducer must not copy those source
    numbers into the transport fields: the control plane can later recompute
    these values from the transmitted force history and reject the mismatch.
    """
    times = [4.2 * index / 20 for index in range(21)]
    history = ForceHistory(
        t=times,
        cl=[0.4] + [0.7] * 20,
        cd=[0.035] * 21,
        cm=[-0.08] * 21,
        # These represent the exact raw source interval, not the deliberately
        # perturbed bounded transport above.
        cl_mean=0.7,
        cl_rms=0.0001,
        cd_mean=0.035,
        cd_rms=0.0001,
        cm_mean=-0.08,
        cm_rms=0.0001,
        shedding_freq_hz=0.0,
        strouhal=0.0,
        samples=21,
        period_s=None,
        retained_cycles=None,
        window_start=0.0,
        window_end=4.2,
    )

    certificate = archive_reduction._no_shedding_certificate(
        history,
        required_observation_s=4.2,
        raw_source_sample_count=21,
    )

    assert certificate is not None
    assert certificate.cl_mean == pytest.approx(0.7)
    assert certificate.cl_rms == pytest.approx(0.0001)
    # Time-weighted trapezoidal witness values from [0.4, 0.7, ..., 0.7].
    assert certificate.transport_cl_mean == pytest.approx(0.6925)
    assert certificate.transport_cl_rms == pytest.approx(0.04683, abs=1e-5)
    assert certificate.transport_cl_mean != certificate.cl_mean
    assert certificate.transport_cl_rms != certificate.cl_rms
    assert certificate.transport_cd_mean == pytest.approx(0.035)
    assert certificate.transport_cd_rms == pytest.approx(0.0)
    assert certificate.transport_cm_mean == pytest.approx(-0.08)
    assert certificate.transport_cm_rms == pytest.approx(0.0)


def test_archive_no_shedding_rejects_a_nonfinite_row_after_the_last_valid_sample(
    tmp_path: Path,
) -> None:
    """MUST-CATCH: raw_latest includes a terminal NaN, not just valid rows."""
    reduction, _coefficient_path = _flat_archive_reduction(
        tmp_path,
        terminal_nonfinite=True,
    )

    assert reduction.state == "rerun_required"
    assert reduction.point["no_shedding_certificate"] is None
    assert "non-finite coefficient sample" in reduction.diagnostics["reason"]


def test_archive_no_shedding_allows_an_old_corrupt_startup_row_outside_the_tail(
    tmp_path: Path,
) -> None:
    """The raw bad-row guard is terminal-window scoped, not a whole-run ban."""
    reduction, coefficient_path = _flat_archive_reduction(tmp_path)
    assert reduction.state == "accepted"

    lines = coefficient_path.read_text().splitlines()
    fields = lines[4].split()  # t=0.012, safely before the 0.26 s tail start.
    fields[4] = "nan"
    lines[4] = " ".join(fields)
    coefficient_path.write_text("\n".join(lines) + "\n")

    # Rebuild the exact immutable reduction from the altered raw member rather
    # than mutating a point transport.  The startup corruption stays archived
    # but is outside the accepted terminal physical observation.
    coefficient_member = "postProcessing/forceCoeffs1/0/coefficient.dat"
    manifest_path = tmp_path / "flat-evidence_manifest-recheck.json"
    manifest_path.write_bytes(
        json.dumps(_manifest(coefficient_member, [], transient_start=0.0), sort_keys=True).encode(
            "utf-8"
        )
    )
    transient_start_path = tmp_path / "flat-transient_start-recheck.json"
    transient_start_path.write_text(json.dumps({"transient_start": 0.0}))
    store = FakeVerifiedArchiveStore(
        {
            "evidence_manifest.json": manifest_path,
            coefficient_member: coefficient_path,
            "openfoam/transient/transient_start.json": transient_start_path,
        }
    )
    rerun = reduce_remote_archive_clean_cycles(
        store,
        _pointer(),
        fidelity="urans_precalc",
    )
    assert rerun.state == "accepted"
    assert rerun.point["no_shedding_certificate"] is not None


def test_archive_no_shedding_requires_twenty_raw_and_transport_samples(
    tmp_path: Path,
) -> None:
    """Two sparse endpoint-style rows never demonstrate a missing slow wake."""
    reduction, _coefficient_path = _flat_archive_reduction(
        tmp_path,
        samples=19,
        # Make total span exactly the slow-wake floor so sample density, not
        # duration, is the rejection cause.
        end_time=0.14,
    )

    assert reduction.state != "accepted"
    assert reduction.point.get("no_shedding_certificate") is None


def test_archive_no_shedding_rejects_a_noisy_moment_channel(
    tmp_path: Path,
) -> None:
    """Large Cl must not hide a distinct Cm oscillation."""
    reduction, _coefficient_path = _flat_archive_reduction(
        tmp_path,
        cm_amplitude=0.02,
    )

    assert reduction.state != "accepted"
    assert reduction.point.get("no_shedding_certificate") is None


class _LocalPinnedArchiveTransport:
    """Local bytes replace GCS transport only; the official store does all proof.

    The original pointer remains the transport's immutable identity. No ADC,
    network, prior extraction, cached verification receipt or fake member
    verification is used, including by the private four-archive replay.
    """

    def __init__(self, archive: Path, pointer: RemoteEvidencePointer):
        self.archive = archive
        self.pointer = pointer
        self.downloads = 0
        self.generation = pointer.generation
        self.crc32c = pointer.crc32c
        self.content_type = ARCHIVE_MIME_TYPE
        self.metadata = {
            "airfoilfoam-schema-version": str(POINTER_SCHEMA_VERSION),
            "format": pointer.format,
            "stored-sha256": pointer.stored_sha256,
            "stored-size": str(pointer.stored_size),
            "tar-sha256": pointer.tar_sha256,
            "tar-size": str(pointer.tar_size),
            "zstd-level": str(pointer.zstd_level),
        }

    def bucket(self, name):
        if name != self.pointer.bucket:
            raise RuntimeError("local replay bucket identity differs")
        return self

    def blob(self, name):
        if name != self.pointer.object_key:
            raise RuntimeError("local replay object identity differs")
        return self

    def reload(self, *, timeout):
        assert timeout > 0
        self.size = self.archive.stat().st_size

    def download_to_filename(self, filename, *, if_generation_match, checksum, timeout):
        if if_generation_match != self.pointer.generation:
            raise RuntimeError("local replay generation differs")
        assert checksum == "crc32c" and timeout > 0
        shutil.copyfile(self.archive, filename)
        self.downloads += 1


def _manifest_bytes(manifest):
    return json.dumps(manifest, sort_keys=True).encode("utf-8")


def _seal_fixture_members(manifest, members):
    for entry in manifest["files"]:
        data = members[entry["path"]]
        entry.update(byteSize=len(data), sha256=hashlib.sha256(data).hexdigest())


class _NonReentrantEvidenceObjectStore(EvidenceObjectStore):
    """Use the real reader, but fail before a nested member could deadlock."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.active_member = None
        self.member_reads = []

    @contextmanager
    def member_source(self, pointer, member_path):
        assert self.active_member is None, "archive member access must not be reentrant"
        self.active_member = member_path
        try:
            with super().member_source(pointer, member_path) as source:
                self.member_reads.append(member_path)
                yield source
        finally:
            self.active_member = None

    def verify_all_manifest_members(self, pointer, **kwargs):
        assert self.active_member is None, "verification must not overlap a member lease"
        return super().verify_all_manifest_members(pointer, **kwargs)


@pytest.mark.parametrize("member_count", [1, 2, 12])
@pytest.mark.parametrize("consumer_fails", [False, True])
def test_archive_coefficient_sources_keep_bytes_and_release_leases(
    tmp_path, member_count, consumer_fails,
):
    names = [
        f"postProcessing/forceCoeffs1/{time}/coefficient.dat.gz"
        for time in range(10, 10 + member_count)
    ]
    payloads = {name: gzip.compress(f"# exact member {index}\n".encode(), mtime=0) for index, name in enumerate(names)}
    # Reuse and evict one backend path to expose both byte aliasing and any
    # reliance on a member after its protecting context has exited.
    cache_path = tmp_path / "coefficient.dat.gz"

    class EvictingStore:
        active = None

        @contextmanager
        def member_source(self, pointer, member):
            assert self.active is None, "nested member lease"
            self.active = member
            cache_path.write_bytes(payloads[member])
            try:
                yield cache_path
            finally:
                cache_path.unlink()
                self.active = None

    store = EvictingStore()
    observed = []

    def consume():
        with archive_reduction._coefficient_sources(store, _pointer(), names) as paths:
            observed.extend(paths)
            assert len(set(paths)) == len(names)
            assert [path.read_bytes() for path in paths] == [payloads[name] for name in names]
            if member_count == 1:
                assert paths == [cache_path] and store.active == names[0]
            else:
                assert store.active is None
                assert [path.name for path in paths] == ["coefficient.dat.gz"] * member_count
                assert [path.parent.name for path in paths] == [cache_path.parent.name] * member_count
                assert sorted(map(str, paths)) == list(map(str, paths))
            if consumer_fails:
                raise ValueError("coefficient consumer failed")

    if consumer_fails:
        with pytest.raises(ValueError, match="coefficient consumer failed"):
            consume()
    else:
        consume()
    assert store.active is None and not cache_path.exists()
    assert observed and all(not path.exists() for path in observed)


def _local_producer_archive(tmp_path, manifest, members):
    """Small synthetic archive with actual checksums and the producer layout."""
    manifest_bytes = _manifest_bytes(manifest)
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w") as archive:
        for name, data in {"evidence_manifest.json": manifest_bytes, **members}.items():
            entry = tarfile.TarInfo(name)
            entry.size = len(data)
            archive.addfile(entry, io.BytesIO(data))
    raw = stream.getvalue()
    compressed = zstandard.ZstdCompressor(level=7).compress(raw)
    digest = hashlib.sha256(compressed).hexdigest()
    pointer = replace(
        _pointer(),
        bucket="test-evidence-bucket",
        object_key=f"solver-evidence/v1/sha256/{digest[:2]}/{digest}.tar.zst",
        stored_sha256=digest, stored_size=len(compressed),
        tar_sha256=hashlib.sha256(raw).hexdigest(), tar_size=len(raw),
        crc32c=base64.b64encode(google_crc32c.Checksum(compressed).digest()).decode(),
        zstd_level=7,
    )
    archive = tmp_path / "producer.tar.zst"
    archive.write_bytes(compressed)
    transport = _LocalPinnedArchiveTransport(archive, pointer)
    store = _NonReentrantEvidenceObjectStore(pointer.bucket, tmp_path / "cache", client=transport)
    return store, pointer, transport


def _producer_no_shedding_source(tmp_path):
    """Version-14 FULL producer shape, including real producer certification.

    This is generated test data, not a purported retained CFD calculation.
    The steady initialization has iteration labels 1..10; only the transient
    trajectory starts at physical time 10.0000008 and owns the terminal mean.
    """
    from airfoilfoam.pipeline import (
        CaseSpec,
        UransQuality,
        _no_shedding_observation_certificate,
    )

    coefficient = tmp_path / "postProcessing/forceCoeffs1/10/coefficient.dat"
    coefficient.parent.mkdir(parents=True)
    _write_flat_coefficient_history(coefficient, samples=4001, corrupt_prefix=True)
    shifted = []
    for line in coefficient.read_text().splitlines():
        if line.startswith("#"):
            shifted.append(line)
        else:
            values = line.split()
            values[0] = format(10.0000008 + float(values[0]), ".17g")
            shifted.append(" ".join(values))
    coefficient.write_text("\n".join(shifted) + "\n")
    end = float(shifted[-1].split()[0])
    start = end - archive_reduction.no_shedding_min_observation_s(30.0, 0.1)
    history = archive_reduction.force_history(
        [coefficient], speed=30.0, chord=0.1, discard_fraction=0.0,
        observation_start_time=start, preserve_observation_window=True,
        alpha_deg=12.0,
    )
    certificate, reason = _no_shedding_observation_certificate(
        history,
        UransQuality(
            ok=True, no_shedding=True, can_refine=False,
            reason="synthetic producer-shape test",
            retained_start_time=start, retained_end_time=end,
        ),
        CaseSpec(chord=0.1, speed=30.0, aoa_deg=12.0),
        raw_coefficient_paths=[coefficient],
    )
    assert certificate is not None, reason
    engine = {
        "family": "openfoam", "distribution": "opencfd", "version": "2606",
        "numerics_revision": "2", "adapter_contract_version": 1,
        "build_id": "synthetic-producer-fixture", "binary_sha256": "f" * 64,
    }
    point = {
        "aoa_deg": 12.0, "method_key": "openfoam.urans", "fidelity": "urans_full",
        "engine": deepcopy(engine), "unsteady": False, "converged": True,
        "case_slug": "c0p1_u30", "continuation_transient_subdir": "transient_a0",
        "error": None, "urans_cycle_certificate": None,
        "aperiodic_mean_certificate": None, "frame_track": None,
        "no_shedding_certificate": certificate.model_dump(mode="json"),
        # The registered stored producer point retains this history metadata;
        # fresh raw reduction reconstructs its bounded arrays independently.
        "force_history": {
            key: value for key, value in archive_reduction._force_history_transport(history).items()
            if key not in {"t", "cl", "cd", "cm"}
        },
        "images": {
            "pressure": "/jobs/synthetic-job/files/cases/c0p1_u30/a0/images/pressure.png",
            "velocity_magnitude": "/jobs/synthetic-job/files/cases/c0p1_u30/a0/images/velocity_magnitude.png",
        },
        "mean_images": {}, "video": {},
    }
    for channel in ("cl", "cd", "cm"):
        point[channel] = getattr(certificate, f"{channel}_mean")
        point[f"{channel}_std"] = getattr(certificate, f"{channel}_rms")

    coefficient_member = "openfoam/postProcessing/forceCoeffs1/10/coefficient.dat"
    initialization = (
        "openfoam/transient/steady_initialization/"
        "postProcessing/forceCoeffs1/0/coefficient.dat"
    )
    members = {
        coefficient_member: coefficient.read_bytes(),
        initialization: (
            "# Time Cd Cl CmPitch\n" +
            "".join(f"{i} 0.035 0.7 -0.08\n" for i in range(1, 11))
        ).encode(),
        "openfoam/transient/transient_start.json": b'{"transient_start": 10.0}\n',
        "openfoam/transient/system/controlDict": (
            b"FoamFile { version 2.0; format ascii; class dictionary; object controlDict; }\n"
            b"application pimpleFoam;\n"
            b"lRef 0.1;\nmagUInf 30;\n"
            + (
                f"dragDir ({math.cos(math.radians(12.0))} {math.sin(math.radians(12.0))} 0);\n"
                f"liftDir ({-math.sin(math.radians(12.0))} {math.cos(math.radians(12.0))} 0);\n"
            ).encode()
        ),
    }
    roles = {
        coefficient_member: "force_coefficients", initialization: "force_coefficients",
        "openfoam/transient/transient_start.json": "continuation_state",
        "openfoam/transient/system/controlDict": "dictionary",
    }
    for index in range(21):
        timestamp = start + (end - start) * (index + 0.5) / 21
        for field in ("U", "p"):
            name = f"time_directories/{timestamp:.17g}/{field}"
            members[name] = (
                f"FoamFile {{ version 2.0; format ascii; object {field}; }}\n"
                "internalField uniform " + ("(30 0 0)" if field == "U" else "0") + ";\n"
            ).encode()
            roles[name] = "time_directory"
    manifest = {
        "schemaVersion": 2, "methodKey": "openfoam.urans",
        "uransRecoveryVersion": 14, "engine": engine,
        "engineNamespace": "openfoam:opencfd:2606:numerics-2",
        "casePath": "/data/airfoilfoam/jobs/synthetic-job/cases/c0p1_u30",
        "postPath": "/data/airfoilfoam/jobs/synthetic-job/cases/c0p1_u30/transient_a0",
        "aoaDeg": 12.0, "chordM": 0.1, "speedMps": 30.0, "unsteady": False,
        "windowStart": start, "windowEnd": end, "bundleExcludes": ["frames"],
        "media": {
            "requestedFields": list(point["images"]), "expectedRoles": ["instantaneous"],
            "instantaneous": {
                field: f"a0/images/{field}.png" for field in point["images"]
            },
            "mean": {}, "video": {}, "unavailable": {},
        },
        "files": [{"path": name, "role": role} for name, role in roles.items()],
    }
    _seal_fixture_members(manifest, members)
    return manifest, members, point


def _producer_revalidation(manifest, point):
    return SteadyEquivalentArchiveRevalidation(
        manifest_sha256=hashlib.sha256(_manifest_bytes(manifest)).hexdigest(),
        chord_m=0.1, speed_mps=30.0, aoa_deg=12.0, urans_recovery_version=14,
        point=point,
    )


@pytest.mark.parametrize("split_transient", [False, True])
def test_archive_real_producer_shape_requires_explicit_full_revalidation(tmp_path, split_transient):
    manifest, members, point = _producer_no_shedding_source(tmp_path)
    if split_transient:
        # Two actual bundle members share a basename but have distinct time
        # parents. Preserve every original row, header and certificate.
        first = "openfoam/postProcessing/forceCoeffs1/10/coefficient.dat"
        lines = members[first].splitlines(keepends=True)
        header = b"".join(line for line in lines if line.startswith(b"#"))
        rows = [line for line in lines if line.strip() and not line.startswith(b"#")]
        middle = len(rows) // 2
        boundary = float(rows[middle].split()[0])
        second = f"openfoam/postProcessing/forceCoeffs1/{boundary:.17g}/coefficient.dat"
        members[first] = header + b"".join(rows[:middle])
        members[second] = header + b"".join(rows[middle:])
        manifest["files"].append({"path": second, "role": "force_coefficients"})
        _seal_fixture_members(manifest, members)
    store, pointer, transport = _local_producer_archive(tmp_path, manifest, members)
    before = hashlib.sha256(transport.archive.read_bytes()).hexdigest()
    with pytest.raises(ArchiveReductionError, match="not marked as URANS"):
        reduce_remote_archive_clean_cycles(store, pointer, fidelity="urans_full")
    revalidation = _producer_revalidation(manifest, point)
    result = reduce_remote_archive_clean_cycles(
        store, pointer, fidelity="urans_full",
        steady_equivalent_revalidation=revalidation,
    )
    assert result.state == "accepted"
    assert result.point["no_shedding_certificate"] == point["no_shedding_certificate"]
    assert result.point["unsteady"] is False
    assert result.point["urans_cycle_certificate"] is None
    assert result.point["frame_track"] is None
    assert result.diagnostics["regime"] == "steady_equivalent"
    assert result.diagnostics["unsteadyEvidence"] is True
    assert result.diagnostics["authenticatedTransientStart"] == 10.0
    assert result.diagnostics["savedFieldFrameCount"] == 21
    assert result.input_evidence_signature == archive_reduction._manifest_signature(
        pointer, _manifest_bytes(manifest),
        archive_reduction._coefficient_members(manifest["files"]),
        archive_reduction._frame_times(manifest["files"]),
    )
    assert result.diagnostics["rawManifestSha256"] == revalidation.manifest_sha256
    assert transport.downloads >= 2  # independent full-reader fresh verification
    assert hashlib.sha256(transport.archive.read_bytes()).hexdigest() == before
    assert store.active_member is None
    coefficient_members = archive_reduction._coefficient_members(manifest["files"])
    assert len(coefficient_members) == (3 if split_transient else 2)
    assert all(store.member_reads.count(member) == 1 for member in coefficient_members)


@pytest.mark.parametrize("method_key", [None, "openfoam.urans"])
def test_archive_true_urans_marker_preserves_the_independent_path(tmp_path, method_key):
    manifest, members, point = _producer_no_shedding_source(tmp_path)
    manifest.update(unsteady=True, methodKey=method_key)
    store, pointer, _ = _local_producer_archive(tmp_path, manifest, members)
    result = reduce_remote_archive_clean_cycles(store, pointer, fidelity="urans_full")
    assert result.state == "accepted"
    assert result.point["no_shedding_certificate"] == point["no_shedding_certificate"]
    assert "steadyEquivalentRevalidation" not in result.diagnostics


@pytest.mark.parametrize(
    ("target", "key", "value"),
    [
        ("manifest", "methodKey", "openfoam.rans"),
        ("manifest", "methodKey", None),
        ("manifest", "unsteady", True),
        ("manifest", "unsteady", 0),
        ("manifest", "uransRecoveryVersion", 13),
        ("manifest", "uransRecoveryVersion", 15),
        ("manifest", "uransRecoveryVersion", "14"),
        ("manifest", "uransRecoveryVersion", True),
        ("manifest", "uransRecoveryVersion", None),
        ("manifest", "schemaVersion", 1),
        ("manifest", "schemaVersion", 2.0),
        ("manifest", "aoaDeg", 13.0),
        ("manifest", "chordM", 0.2),
        ("manifest", "speedMps", 31.0),
        ("manifest", "engineNamespace", "openfoam:opencfd:2606:numerics-1"),
        ("manifest", "engine", None),
        ("manifest", "casePath", "/data/airfoilfoam/jobs/other-job/cases/c0p1_u30"),
        ("manifest", "postPath", "/data/airfoilfoam/jobs/synthetic-job/cases/c0p1_u30/transient_a1"),
        ("manifest", "bundleExcludes", ["frames", "openfoam"]),
        ("point", "method_key", "openfoam.rans"),
        ("point", "method_key", None),
        ("point", "fidelity", "urans_precalc"),
        ("point", "unsteady", True),
        ("point", "converged", False),
        ("point", "error", "solver failed"),
        ("point", "aoa_deg", 11.0),
        ("point", "engine", None),
        ("point", "case_slug", "other-case"),
        ("point", "continuation_transient_subdir", "transient_a1"),
        ("point", "images", {"pressure": "/jobs/other-job/files/cases/c0p1_u30/a0/images/pressure.png"}),
        ("point", "no_shedding_certificate", None),
        ("point", "no_shedding_certificate", {"certified": True}),
        ("point", "force_history", None),
        ("point", "urans_cycle_certificate", {"certified": True}),
        ("point", "aperiodic_mean_certificate", {"certified": True}),
        ("point", "frame_track", {"period": 1.0}),
        ("point", "cl", 0.8),
        ("certificate", "certified", False),
        ("certificate", "certified", 1),
        ("certificate", "reducer_version", "no-shedding-v0"),
        ("certificate", "relative_tolerance", 0.1),
        ("certificate", "absolute_floor", 0.1),
        ("certificate", "observation_end_time", math.inf),
        ("history", "samples", True),
        ("history", "period_s", 0.01),
        ("history", "retained_cycles", 5),
        ("history", "shedding_freq_hz", 60.0),
        ("history", "source_start_time", None),
        ("history", "source_start_time", 9.0),
        ("history", "source_start_time", 10.1),
        ("media", "expectedRoles", ["instantaneous", "mean", "video"]),
        ("media", "video", {"pressure": "a0/pressure.mp4"}),
        ("media", "instantaneous", {}),
        ("media", "requestedFields", ["pressure"]),
        ("media", "unavailable", {"instantaneous": ["pressure"]}),
    ],
)
def test_archive_steady_equivalent_refuses_incompatible_declarations(
    tmp_path, target, key, value,
):
    manifest, members, point = _producer_no_shedding_source(tmp_path)
    targets = {
        "manifest": manifest, "point": point,
        "certificate": point["no_shedding_certificate"],
        "history": point["force_history"], "media": manifest["media"],
    }
    targets[target][key] = value
    store, pointer, _ = _local_producer_archive(tmp_path, manifest, members)
    with pytest.raises(ArchiveReductionError):
        reduce_remote_archive_clean_cycles(
            store, pointer, fidelity="urans_full",
            steady_equivalent_revalidation=_producer_revalidation(manifest, point),
        )


@pytest.mark.parametrize("changes", [
    {"chord_m": 0.2}, {"speed_mps": 31.0}, {"aoa_deg": 11.0},
    {"urans_recovery_version": 13}, {"urans_recovery_version": True}, {"point": None},
])
def test_archive_steady_equivalent_requires_the_exact_owner_context(tmp_path, changes):
    manifest, members, point = _producer_no_shedding_source(tmp_path)
    store, pointer, _ = _local_producer_archive(tmp_path, manifest, members)
    context = replace(_producer_revalidation(manifest, point), **changes)
    with pytest.raises(ArchiveReductionError):
        reduce_remote_archive_clean_cycles(
            store, pointer, fidelity="urans_full", steady_equivalent_revalidation=context,
        )


@pytest.mark.parametrize("fidelity", ["urans_precalc", "rans"])
def test_archive_steady_equivalent_does_not_expand_to_other_tiers(tmp_path, fidelity):
    manifest, members, point = _producer_no_shedding_source(tmp_path)
    store, pointer, _ = _local_producer_archive(tmp_path, manifest, members)
    with pytest.raises(ArchiveReductionError):
        reduce_remote_archive_clean_cycles(
            store, pointer, fidelity=fidelity,
            steady_equivalent_revalidation=_producer_revalidation(manifest, point),
        )


@pytest.mark.parametrize("case", [
    "missing-method", "missing-version", "missing-marker", "marker-role",
    "marker-malformed", "marker-nonfinite", "marker-string", "marker-late",
    "missing-control", "steady-application", "commented-application",
    "included-application", "no-fields", "missing-pressure", "field-role",
    "empty-field", "outside-field", "mixed-fields", "mixed-coefficients",
    "no-transient-coefficients", "initialization-overlap", "incomplete-engine", "future-adapter",
    "wrong-force-chord", "wrong-force-speed", "wrong-force-direction",
    "aliased-field", "aliased-coefficient",
])
def test_archive_steady_equivalent_requires_raw_same_case_proof(tmp_path, case):
    manifest, members, point = _producer_no_shedding_source(tmp_path)
    marker = "openfoam/transient/transient_start.json"
    control = "openfoam/transient/system/controlDict"

    def remove_matching(predicate):
        removed = [entry for entry in manifest["files"] if predicate(entry)]
        manifest["files"] = [entry for entry in manifest["files"] if not predicate(entry)]
        for entry in removed:
            del members[entry["path"]]

    if case == "missing-method":
        del manifest["methodKey"]
    elif case == "missing-version":
        del manifest["uransRecoveryVersion"]
    elif case in {"missing-marker", "missing-control"}:
        remove_matching(lambda entry: entry["path"] == (marker if case == "missing-marker" else control))
    elif case == "marker-role":
        next(entry for entry in manifest["files"] if entry["path"] == marker)["role"] = "dictionary"
    elif case.startswith("marker-"):
        members[marker] = {
            "marker-malformed": b"not JSON", "marker-nonfinite": b'{"transient_start": NaN}',
            "marker-string": b'{"transient_start": "10"}',
            "marker-late": json.dumps({"transient_start": manifest["windowStart"] + 0.01}).encode(),
        }[case]
    elif case.endswith("application"):
        members[control] = {
            "steady-application": b"application simpleFoam;\n",
            "commented-application": b"// application pimpleFoam;\napplication simpleFoam;\n",
            "included-application": b'application pimpleFoam;\n#include "other"\n',
        }[case]
    elif case == "no-fields":
        remove_matching(lambda entry: entry["role"] == "time_directory")
    elif case == "missing-pressure":
        remove_matching(lambda entry: entry["path"].endswith("/p"))
    elif case in {"field-role", "empty-field", "outside-field", "mixed-fields"}:
        entry = next(entry for entry in manifest["files"] if entry["path"].endswith("/p"))
        if case == "field-role":
            entry["role"] = "field_data"
        elif case == "empty-field":
            members[entry["path"]] = b""
        else:
            data = members.pop(entry["path"])
            entry["path"] = (
                "time_directories/999/p" if case == "outside-field"
                else "unrelated/time_directories/10.3/p"
            )
            members[entry["path"]] = data
    elif case == "mixed-coefficients":
        entry = next(entry for entry in manifest["files"] if entry["path"].startswith("openfoam/postProcessing/"))
        data = members.pop(entry["path"])
        entry["path"] = "other_case/postProcessing/forceCoeffs1/10/coefficient.dat"
        members[entry["path"]] = data
    elif case == "no-transient-coefficients":
        remove_matching(lambda entry: entry["path"].startswith("openfoam/postProcessing/"))
    elif case.startswith("wrong-force-"):
        old, new = {
            "wrong-force-chord": (b"lRef 0.1;", b"lRef 0.2;"),
            "wrong-force-speed": (b"magUInf 30;", b"magUInf 31;"),
            "wrong-force-direction": (b"dragDir (", b"dragDir (1 "),
        }[case]
        members[control] = members[control].replace(old, new)
    elif case == "aliased-field":
        entry = next(entry for entry in manifest["files"] if entry["path"].endswith("/p"))
        data = members.pop(entry["path"])
        parts = entry["path"].split("/")
        parts[1] = "0" + parts[1]
        entry["path"] = "/".join(parts)
        members[entry["path"]] = data
    elif case == "aliased-coefficient":
        entry = next(entry for entry in manifest["files"] if entry["path"].startswith("openfoam/postProcessing/"))
        alias = deepcopy(entry)
        alias["path"] = alias["path"].replace("/10/", "/010/")
        manifest["files"].append(alias)
        members[alias["path"]] = members[entry["path"]]
    elif case == "incomplete-engine":
        del manifest["engine"]["family"]
        del point["engine"]["family"]
    elif case == "future-adapter":
        manifest["engine"]["adapter_contract_version"] = 2
        point["engine"]["adapter_contract_version"] = 2
    elif case == "initialization-overlap":
        name = next(name for name in members if "steady_initialization" in name)
        members[name] += b"10.3 0.035 0.7 -0.08\n"
    else:
        raise AssertionError("unhandled negative fixture")
    _seal_fixture_members(manifest, members)
    store, pointer, _ = _local_producer_archive(tmp_path, manifest, members)
    with pytest.raises(ArchiveReductionError):
        reduce_remote_archive_clean_cycles(
            store, pointer, fidelity="urans_full",
            steady_equivalent_revalidation=_producer_revalidation(manifest, point),
        )


@pytest.mark.parametrize("case", [
    "periodic", "noisy-moment", "negative-drag", "nonfinite", "truncated-row",
    "truncated-history", "sparse", "certificate-count", "certificate-transport",
    "history-window", "interior-window",
])
def test_archive_steady_equivalent_metadata_never_replaces_raw_science(tmp_path, case):
    manifest, members, point = _producer_no_shedding_source(tmp_path)
    name = next(name for name in members if name.startswith("openfoam/postProcessing/"))
    rows = members[name].decode().splitlines()
    if case in {"periodic", "noisy-moment", "negative-drag"}:
        for index in range(1, len(rows)):
            values = rows[index].split()
            timestamp = float(values[0])
            if case == "periodic":
                values[4] = str(0.7 + 0.075 * math.sin(2 * math.pi * 60 * timestamp))
                values[1] = str(0.035 + 0.004 * math.sin(2 * math.pi * 60 * timestamp))
                values[7] = str(-0.08 + 0.012 * math.sin(2 * math.pi * 60 * timestamp))
            elif case == "noisy-moment":
                values[7] = str(-0.08 + 0.02 * math.sin(2 * math.pi * 60 * timestamp))
            else:
                values[1] = "-0.035"
            rows[index] = " ".join(values)
    elif case == "nonfinite":
        values = rows[-1].split()
        values[4] = "nan"
        rows[-1] = " ".join(values)
    elif case == "truncated-row":
        rows[-1] = rows[-1].split()[0] + " 0.035"
    elif case == "truncated-history":
        rows = rows[:-20]
    elif case == "sparse":
        rows = [rows[0], rows[1], rows[-1]]
    elif case == "certificate-count":
        point["no_shedding_certificate"]["source_sample_count"] += 1
    elif case == "certificate-transport":
        point["no_shedding_certificate"]["transport_cl_mean"] += 1e-5
    elif case == "history-window":
        point["force_history"]["window_end"] -= 0.01
    elif case == "interior-window":
        # A mutually consistent old certificate/manifest/summary is still
        # invalid if it leaves later authenticated raw observations unused.
        certificate = point["no_shedding_certificate"]
        for key in ("observation_start_time", "observation_end_time"):
            certificate[key] -= 0.01
        for key in ("window_start", "window_end"):
            point["force_history"][key] -= 0.01
        manifest["windowStart"] -= 0.01
        manifest["windowEnd"] -= 0.01
        retained = []
        for entry in manifest["files"]:
            if entry["role"] == "time_directory" and not (
                manifest["windowStart"] <= float(entry["path"].split("/")[1])
                <= manifest["windowEnd"]
            ):
                del members[entry["path"]]
            else:
                retained.append(entry)
        manifest["files"] = retained
    members[name] = ("\n".join(rows) + "\n").encode()
    _seal_fixture_members(manifest, members)
    store, pointer, _ = _local_producer_archive(tmp_path, manifest, members)
    try:
        result = reduce_remote_archive_clean_cycles(
            store, pointer, fidelity="urans_full",
            steady_equivalent_revalidation=_producer_revalidation(manifest, point),
        )
    except ArchiveReductionError:
        return
    assert result.state != "accepted"
    assert result.point["no_shedding_certificate"] is None
    assert result.point["urans_cycle_certificate"] is None


@pytest.mark.parametrize("case", ["digest", "generation", "missing-member", "member-hash", "member-size", "compressed-bytes"])
def test_archive_steady_equivalent_never_bypasses_official_authentication(tmp_path, case):
    manifest, members, point = _producer_no_shedding_source(tmp_path)
    revalidation = _producer_revalidation(manifest, point)
    name = next(name for name in members if name.endswith("/p"))
    if case == "missing-member":
        del members[name]
    elif case == "member-hash":
        members[name] += b"altered\n"
    elif case == "member-size":
        next(entry for entry in manifest["files"] if entry["path"] == name)["byteSize"] += 1
        revalidation = _producer_revalidation(manifest, point)
    store, pointer, transport = _local_producer_archive(tmp_path, manifest, members)
    if case == "digest":
        revalidation = replace(revalidation, manifest_sha256="0" * 64)
    elif case == "generation":
        pointer = replace(pointer, generation=pointer.generation - 1)
    elif case == "compressed-bytes":
        data = transport.archive.read_bytes()
        transport.archive.write_bytes(data[:-8])
    with pytest.raises(ArchiveReductionError):
        reduce_remote_archive_clean_cycles(
            store, pointer, fidelity="urans_full",
            steady_equivalent_revalidation=revalidation,
        )


def test_archive_explicit_rans_method_cannot_claim_unsteady_urans(tmp_path):
    manifest, members, _point = _producer_no_shedding_source(tmp_path)
    manifest.update(unsteady=True, methodKey="openfoam.rans")
    store, pointer, _ = _local_producer_archive(tmp_path, manifest, members)
    with pytest.raises(ArchiveReductionError, match="incompatible numerical method"):
        reduce_remote_archive_clean_cycles(store, pointer, fidelity="urans_full")


# Content seals only: no retained coordinates, source identifiers, cloud paths,
# raw coefficients or media are embedded in this repository.
_S3025_REPLAY_SEALS = {
    -2: {
        "pointer.json": (558, "a7c30090017b6f56ec91ab8834d768aa4b3e925d57eec687de0a13fb7554df81"),
        "retained/evidence_manifest.json": (271375, "f2370afc00361903f3ab7bf6967050d108135ba6f620f2ca5b5fdc0bfc8c3bdc"),
        "archive.tar.zst": (63399093, "a97d4efd451fe12fd966a284d555dcfff348390ded60f567abb23c939087b277"),
    },
    -1: {
        "pointer.json": (558, "7e19668adcb7f3409556057f436f28fd25bcac850ed74fea44654393fb0b1665"),
        "retained/evidence_manifest.json": (391233, "4fdf44b771f7b7f8f92dd2615e986bc0a1dc6e8a57da0afba7301bf7ed5bf9df"),
        "archive.tar.zst": (72818865, "61dd07f43215b79c740035c0fad943dcdbeed7641ac22eee80aba4a98db4f30d"),
    },
    0: {
        "pointer.json": (558, "efb0c2271b622615fffa5e770aedd4c6931f2a8e602e66a0036e3cf47058770d"),
        "retained/evidence_manifest.json": (399531, "d9adc015ba1468bd19cd4417d3274a51a1ff8bad33b22ddbd53f65ee563c2452"),
        "archive.tar.zst": (82721551, "a298653de3575d0450b6586920021c885e9552b1f6844cf90b1bf066da507e59"),
    },
    1: {
        "pointer.json": (558, "04ed60d493321d82a2568381a642d32fcd977d603602b5c43826a682b1a408a6"),
        "retained/evidence_manifest.json": (377866, "5c88efdc05aa7c55c9aeb0c8e929df50c023b455127f8e699065573607e010b0"),
        "archive.tar.zst": (77174739, "e6b1401927ccae5a47ac44c0d99625723c4714504748ca797cba112e7575271c"),
    },
}
_S3025_CONTEXT_SEALS = {
    "metadata-initial.json": (5782414, "18304c8737265ced47767542d620bbf26dfcd0461a4cbbc296083449b569a0c5"),
    "identity-checks.json": (16124, "17291ac74ff96a8bdfd6d51256eaab8259fb7d24c9f83656a51eec5228cd3076"),
}


def _assert_private_evidence_seal(path, seal):
    """Fail closed for supplied but incomplete, writable or substituted inputs."""
    assert not path.is_symlink() and path.is_file(), "private replay file is missing or linked"
    mode = path.stat().st_mode
    assert mode & 0o277 == 0, "private replay files must be read-only and private (0400)"
    assert path.stat().st_size == seal[0], "private replay byte size differs"
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    assert digest.hexdigest() == seal[1], "private replay content seal differs"


def _assert_s3025_scientific_identity(store, pointer, manifest, row, identity):
    """Recheck geometry/mesh/force identities from freshly authenticated members.

    Recorded diagnosis booleans alone are not new proof. The all-member reader
    authenticates the large mesh/field bytes; these checks reconstruct their
    scientific identities and compare the actual dictionaries and geometry.
    """
    import numpy as np
    from airfoilfoam.airfoil import Airfoil
    from airfoilfoam.meshing.cartesian2d import Cartesian2DExternalMesh
    from airfoilfoam.models import MeshParams

    entries = {entry["path"]: entry for entry in manifest["files"]}

    def member_bytes(name):
        assert name in entries, "scientific identity member is undeclared"
        with store.member_source(pointer, name) as path:
            data = Path(path).read_bytes()
        spec = entries[name]
        assert len(data) == spec["byteSize"], "scientific identity member size differs"
        assert hashlib.sha256(data).hexdigest() == spec["sha256"], "scientific identity member digest differs"
        return data

    physical, request = row["physical"], row["engine_request"]
    assert bool(physical["geometry"] == request["airfoil"]["points"]), "sealed/requested geometry differs"
    assert manifest["chordM"] == physical["reference"]["referenceLengthM"] == request["chord_lengths"][0]
    assert manifest["speedMps"] == physical["flow"]["speedMps"] == request["speeds"][0]
    assert manifest["aoaDeg"] == row["alpha"] == row["stored_payload"]["aoa_deg"]
    assert request["solver"]["force_transient"] is True
    assert request["solver"]["flow_solver_family"] == "pimpleFoam"
    assert request["solver"]["urans_fidelity"] == "full"
    assert request["expected_urans_recovery_version"] == manifest["uransRecoveryVersion"] == 14
    assert bool(manifest["engine"] == row["stored_payload"]["engine"]), "producing engine differs"
    for key, value in request["expected_engine"].items():
        assert bool(manifest["engine"][key] == value), "requested engine identity differs"
    assert manifest["engineNamespace"] == identity["engine_namespace"]
    for sealed_key, runtime_key in (
        ("family", "family"), ("distribution", "distribution"),
        ("releaseVersion", "version"), ("numericsRevision", "numerics_revision"),
        ("adapterContractVersion", "adapter_contract_version"),
    ):
        assert bool(
            row["recipe"]["engine"][sealed_key] == manifest["engine"][runtime_key]
        ), "sealed recipe engine differs"

    mesh = json.loads(member_bytes("openfoam/mesh_evidence/manifest.json"))
    actual, resolved = mesh["actualMesh"], mesh["resolvedMeshIdentity"]
    assert mesh["meshRecoveryVersion"] == row["stored_payload"]["mesh_recovery_version"]
    assert mesh["qaVerdict"]["failedChecks"] == 0
    assert mesh["qaVerdict"]["negativeVolume"] is False
    assert member_bytes("openfoam/mesh_evidence/manifest.sha256").decode().split()[0] == hashlib.sha256(
        member_bytes("openfoam/mesh_evidence/manifest.json")
    ).hexdigest()
    records = []
    prefix = "openfoam/constant/polyMesh/"
    for name in sorted(name for name in entries if name.startswith(prefix)):
        entry = entries[name]
        relative = name[len(prefix):]
        records.append({
            "path": relative, "logicalByteSize": entry["byteSize"], "sha256": entry["sha256"],
        })
        transient = entries["openfoam/transient/constant/polyMesh/" + relative]
        assert bool(
            (entry["byteSize"], entry["sha256"]) ==
            (transient["byteSize"], transient["sha256"])
        ), "transient and shared meshes differ"
    assert records, "retained mesh is unavailable"
    content = archive_reduction._stable_json_sha256({"schemaVersion": 1, "files": records})
    recipe = archive_reduction._stable_json_sha256({
        "schemaVersion": 1, "chordM": float(actual["chordM"]),
        "params": MeshParams(**actual["params"]).model_dump(mode="json"),
        "mesher": actual["mesher"],
    })
    assert content == resolved["contentSha256"] == identity["mesh_content_sha256"]
    assert recipe == resolved["recipeSha256"] == identity["mesh_recipe_sha256"]
    assert len(records) == resolved["fileCount"]
    assert sum(entry["logicalByteSize"] for entry in records) == resolved["logicalByteSize"]
    airfoil = Airfoil.from_contour(
        request["airfoil"]["name"], np.asarray(request["airfoil"]["points"], dtype=float)
    )
    surface = Cartesian2DExternalMesh().build_fms(
        airfoil, MeshParams(**actual["params"]), manifest["chordM"]
    ).encode()
    assert bool(surface == member_bytes("openfoam/mesh_evidence/geometry/airfoil-external.fms")), "actual source geometry differs"
    assert hashlib.sha256(surface).hexdigest() == identity["archived_fms_sha256"]

    control = member_bytes("openfoam/transient/system/controlDict").decode()

    def control_value(key):
        values = re.findall(r"(?m)^\s*" + re.escape(key) + r"\s+([^;]+);", control)
        assert len(values) == 1, "ambiguous force dictionary"
        return values[0].strip()

    assert control_value("application") == "pimpleFoam"
    assert float(control_value("lRef")) == manifest["chordM"]
    assert float(control_value("magUInf")) == manifest["speedMps"]
    assert float(control_value("rhoInf")) == physical["flow"]["density"]
    assert float(control_value("Aref")) == actual["chordM"] ** 2 * actual["spanChords"]
    angle = math.radians(manifest["aoaDeg"])
    for key, expected in (
        ("dragDir", [math.cos(angle), math.sin(angle), 0.0]),
        ("liftDir", [-math.sin(angle), math.cos(angle), 0.0]),
    ):
        values = [float(value) for value in control_value(key).strip("()").split()]
        assert values == pytest.approx(expected, abs=1e-14)
    transport = member_bytes("openfoam/transient/constant/transportProperties").decode()
    viscosity = float(re.search(r"\bnu\s+\[[^]]+\]\s+([^;]+);", transport)[1])
    assert viscosity == identity["kinematic_viscosity_in_dictionary"]
    # Only dictionary decimal-format roundoff; this is not a science threshold.
    assert viscosity == pytest.approx(physical["flow"]["kinematicViscosity"], rel=1e-8, abs=0)
    turbulence = member_bytes("openfoam/transient/constant/turbulenceProperties").decode()
    schemes = member_bytes("openfoam/transient/system/fvSchemes").decode()
    assert re.search(r"\bRASModel\s+kOmegaSST\s*;", turbulence)
    assert re.search(r"ddtSchemes\s*\{\s*default\s+Euler\s*;", schemes)
    assert re.search(r"div\(phi,U\)\s+Gauss\s+linearUpwind\s+grad\(U\)\s*;", schemes)


@pytest.mark.parametrize("alpha", [-2, -1, 0, 1])
def test_full_observation_retained_s3025_archives(tmp_path, alpha):
    """Governed real replay; the release caller must require all four cells.

    Stage exact read-only private copies under
    $XFOILFOAM_URANS_OBSERVATION_EVIDENCE_DIR/s3025/:
      metadata-initial.json, identity-checks.json,
      angle-{alpha}/archive.tar.zst, pointer.json,
      angle-{alpha}/retained/evidence_manifest.json.
    No source credentials, cloud transport, production mutation, media fetch,
    re-render, archive normalization or synthetic replacement is permitted.
    An unset variable skips ordinary developer runs; a governed release must
    supply it and reject skipped replay cells. Supplied bad evidence fails.
    """
    evidence_root = os.environ.get("XFOILFOAM_URANS_OBSERVATION_EVIDENCE_DIR")
    if not evidence_root:
        pytest.skip("private retained evidence was not supplied by the governed caller")
    root = Path(evidence_root) / "s3025"
    assert root.is_dir() and not root.is_symlink(), "private s3025 evidence is not staged"
    for name, seal in _S3025_CONTEXT_SEALS.items():
        _assert_private_evidence_seal(root / name, seal)
    rows = json.loads((root / "metadata-initial.json").read_bytes())
    identities = json.loads((root / "identity-checks.json").read_bytes())
    assert len(rows) == 4 and {row["alpha"] for row in rows} == {-2, -1, 0, 1}
    row, = [item for item in rows if item["alpha"] == alpha]
    identity, = [item for item in identities if item["alpha"] == alpha]
    assert row["epoch_current"] is True
    assert bool(row["current_result_attempt_id"] == row["raw_id"]), "retained owner differs"
    assert bool(row["plan_revision_id"] == row["current_plan_revision_id"]), "retained plan differs"
    assert row["review_blocks"] == 0 and row["fidelity"] == "urans_full"
    assert row["source_receipts"] and all(
        receipt["solver_unrevoked"] and receipt["inventory_bound"] and not receipt["storage_only"]
        for receipt in row["source_receipts"]
    ), "original registered custody evidence is incomplete"
    directory = root / f"angle-{alpha}"
    assert not directory.is_symlink() and not (directory / "retained").is_symlink()
    for name, seal in _S3025_REPLAY_SEALS[alpha].items():
        _assert_private_evidence_seal(directory / name, seal)

    pointer = RemoteEvidencePointer.from_dict(json.loads((directory / "pointer.json").read_bytes()))
    assert bool(
        (pointer.bucket, pointer.object_key, str(pointer.generation),
         pointer.stored_sha256, pointer.stored_size, pointer.tar_sha256,
         pointer.tar_size, pointer.crc32c) ==
        (row["bucket"], row["object_key"], str(row["generation"]),
         row["stored_sha256"], row["stored_size"], row["tar_sha256"],
         row["tar_size"], row["crc32c"])
    ), "original generation-pinned pointer differs"
    manifest_bytes = (directory / "retained/evidence_manifest.json").read_bytes()
    manifest = json.loads(manifest_bytes)
    registered_manifest, = row["manifests"]
    assert len(manifest_bytes) == registered_manifest["bytes"]
    assert hashlib.sha256(manifest_bytes).hexdigest() == registered_manifest["sha256"]

    transport = _LocalPinnedArchiveTransport(directory / "archive.tar.zst", pointer)
    # A new production reader and empty cache for each exact real archive.
    store = _NonReentrantEvidenceObjectStore(pointer.bucket, tmp_path / "fresh-cache", client=transport)
    context = SteadyEquivalentArchiveRevalidation(
        manifest_sha256=registered_manifest["sha256"],
        chord_m=row["physical"]["reference"]["referenceLengthM"],
        speed_mps=row["physical"]["flow"]["speedMps"],
        aoa_deg=row["alpha"],
        urans_recovery_version=row["engine_request"]["expected_urans_recovery_version"],
        point=row["stored_payload"],
    )
    result = reduce_remote_archive_clean_cycles(
        store, pointer, fidelity="urans_full", steady_equivalent_revalidation=context,
    )
    assert store.active_member is None
    coefficient_members = archive_reduction._coefficient_members(manifest["files"])
    assert len(coefficient_members) > 1, "real replay must exercise multiple member leases"
    assert all(store.member_reads.count(member) == 1 for member in coefficient_members)
    assert result.state == "accepted"
    assert result.diagnostics["regime"] == "steady_equivalent"
    assert result.diagnostics["unsteadyEvidence"] is True
    assert result.diagnostics["steadyEquivalentRevalidation"] is True
    assert result.diagnostics["rawManifestSha256"] == registered_manifest["sha256"]
    assert result.diagnostics["verifiedMemberCount"] == sum(
        not entry["path"].startswith("frames/") for entry in manifest["files"]
    )
    assert transport.downloads >= 2, "fresh all-member verification was bypassed"
    assert bool(
        result.point["no_shedding_certificate"] ==
        row["stored_payload"]["no_shedding_certificate"]
    ), "fresh raw certificate differs from the original in at least one field"
    assert result.point["urans_cycle_certificate"] is None
    assert result.point["frame_track"] is None and result.point["unsteady"] is False
    certificate, history = result.point["no_shedding_certificate"], result.point["force_history"]
    assert history["t"][0] == manifest["windowStart"] == certificate["observation_start_time"]
    assert history["t"][-1] == manifest["windowEnd"] == certificate["observation_end_time"]
    assert history["source_start_time"] == row["stored_payload"]["force_history"]["source_start_time"]
    assert len(history["t"]) == certificate["transport_sample_count"]
    with store.member_source(pointer, "openfoam/transient/transient_start.json") as source:
        origin = json.loads(Path(source).read_bytes())["transient_start"]
    assert result.diagnostics["authenticatedTransientStart"] == origin
    assert origin <= history["source_start_time"] <= history["t"][0]
    assert result.input_evidence_signature == archive_reduction._manifest_signature(
        pointer, manifest_bytes, archive_reduction._coefficient_members(manifest["files"]),
        archive_reduction._frame_times(manifest["files"]),
    )
    _assert_s3025_scientific_identity(store, pointer, manifest, row, identity)
    for name, seal in _S3025_REPLAY_SEALS[alpha].items():
        _assert_private_evidence_seal(directory / name, seal)
    for name, seal in _S3025_CONTEXT_SEALS.items():
        _assert_private_evidence_seal(root / name, seal)
