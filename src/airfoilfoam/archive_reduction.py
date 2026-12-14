"""Immutable clean-cycle reductions from archived URANS evidence.

This is deliberately separate from the live solver pipeline.  It consumes an
exact generation-pinned archive, authenticates its complete manifest, and
derives a *new* interpretation from raw force-coefficient members plus actual
saved field-time directories.  It never writes into a case directory and it
never changes a result projection.

The control plane calls this module through an authenticated internal route;
the sweeper stores its response in the append-only interpretation ledger.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import math
from pathlib import Path, PurePosixPath
import re
import shutil
from tempfile import TemporaryDirectory
from typing import Any, Iterable, Iterator, Mapping, Protocol

from .evidence_store import EvidenceObjectStore, RemoteEvidencePointer
from .models import (
    EngineRuntimeIdentity,
    NoSheddingCertificate,
    UransCycleCertificate,
    UransCycleCertificateCycle,
    UransCycleDisposition,
)
from .openfoam.dialects import force_coefficient_file_generation
from .postprocess.unsteady import (
    CLEAN_CYCLE_CERTIFICATION_VERSION,
    NO_SHEDDING_ABS_FLOOR,
    NO_SHEDDING_MIN_SAMPLE_COUNT,
    NO_SHEDDING_REL_TOL,
    CleanCycleAudit,
    additional_periods_for_clean_suffix,
    audit_period_cycles,
    clean_cycle_max_periods,
    clean_cycle_minimum,
    clean_cycle_recovery_exhausted,
    clean_periodic_tail,
    coefficient_invalid_value_times,
    coefficient_series,
    estimate_period,
    force_history,
    force_history_transport_statistics,
    is_no_shedding,
    no_shedding_min_observation_s,
    period_window_stats,
    terminal_period_estimate,
    with_clean_cycle_recovery_progress,
)


class ArchiveMemberStore(Protocol):
    """The narrow verified-member surface needed for one archive reduction."""

    def member_source(self, pointer: RemoteEvidencePointer, member_path: str):
        ...

    def verify_all_manifest_members(
        self,
        pointer: RemoteEvidencePointer,
        *,
        expected_manifest: bytes | None = None,
        fresh_download: bool = False,
    ) -> int:
        ...


class ArchiveReductionError(RuntimeError):
    """The archive is authentic but cannot supply a reducible raw trajectory."""


_TRANSIENT_START_ARCHIVE_MEMBER = "openfoam/transient/transient_start.json"


@dataclass(frozen=True)
class SteadyEquivalentArchiveRevalidation:
    """Explicit, private revalidation of an original FULL URANS producer point.

    The caller supplies the registered manifest digest, resolved physical
    identity and verbatim original point from that archive's owner. These are
    constraints, never replacement scientific evidence or permission to select
    a public result. Only the version-14 producer contract is supported here.
    """

    manifest_sha256: str
    chord_m: float
    speed_mps: float
    aoa_deg: float
    urans_recovery_version: int
    point: Mapping[str, Any]


@dataclass(frozen=True)
class ArchiveCleanCycleReduction:
    """One raw-evidence interpretation response suitable for the ledger."""

    state: str
    input_evidence_signature: str
    point: dict[str, Any]
    diagnostics: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "state": self.state,
            "inputEvidenceSignature": self.input_evidence_signature,
            "point": self.point,
            "diagnostics": self.diagnostics,
        }


def _stable_json_sha256(value: object) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode(
            "utf-8"
        )
    ).hexdigest()


def _require_object(value: object, label: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ArchiveReductionError(f"{label} must be an object")
    return value


def _finite(value: object, label: str) -> float:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise ArchiveReductionError(f"{label} must be a finite number")
    result = float(value)
    if not math.isfinite(result):
        raise ArchiveReductionError(f"{label} must be a finite number")
    return result


def _positive(value: object, label: str) -> float:
    result = _finite(value, label)
    if result <= 0:
        raise ArchiveReductionError(f"{label} must be positive")
    return result


def _safe_member_path(value: object, label: str) -> str:
    if not isinstance(value, str) or not value or value.strip() != value:
        raise ArchiveReductionError(f"{label} must be a non-empty exact path")
    if value.startswith("/") or "\\" in value or "\x00" in value:
        raise ArchiveReductionError(f"{label} must be a safe relative path")
    if any(part in {"", ".", ".."} for part in value.split("/")):
        raise ArchiveReductionError(f"{label} must be a safe relative path")
    return value


def _manifest_from_bytes(manifest_bytes: bytes) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    try:
        raw = json.loads(manifest_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ArchiveReductionError("raw evidence manifest is invalid JSON") from exc
    manifest = _require_object(raw, "raw evidence manifest")
    files = manifest.get("files")
    if not isinstance(files, list):
        raise ArchiveReductionError("raw evidence manifest has no files array")
    parsed: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, entry_value in enumerate(files):
        entry = _require_object(entry_value, f"manifest file {index}")
        path = _safe_member_path(entry.get("path"), f"manifest file {index} path")
        if path in seen:
            raise ArchiveReductionError("raw evidence manifest has duplicate member paths")
        seen.add(path)
        role = entry.get("role")
        if role is not None and (
            not isinstance(role, str) or not role or role.strip() != role
        ):
            raise ArchiveReductionError(f"manifest file {index} role is malformed")
        parsed.append(entry)
    return manifest, parsed


def _frame_times(entries: Iterable[Mapping[str, object]]) -> list[float]:
    """Saved OpenFOAM field times, never a synthetic frame cadence.

    Evidence archives retain every file under ``time_directories/<physical
    time>/``.  Counting distinct numeric directory names proves that a real
    field write existed at each returned time without having to copy every
    field into a temporary render tree.
    """

    times: set[float] = set()
    for entry in entries:
        if entry.get("role") != "time_directory":
            continue
        path = entry.get("path")
        if not isinstance(path, str):
            continue
        parts = path.split("/")
        if len(parts) < 3 or parts[0] != "time_directories":
            continue
        try:
            value = float(parts[1])
        except ValueError:
            continue
        if math.isfinite(value) and value >= 0:
            times.add(value)
    return sorted(times)


def _coefficient_members(entries: Iterable[Mapping[str, object]]) -> list[str]:
    generations: dict[tuple[object, ...], dict[str, Any]] = {}
    for entry in entries:
        if entry.get("role") != "force_coefficients":
            continue
        path = _safe_member_path(entry.get("path"), "force coefficient path")
        parsed_path = PurePosixPath(path)
        parsed = force_coefficient_file_generation(parsed_path.name)
        if parsed is None:
            raise ArchiveReductionError(
                "force coefficient path has an unsupported filename generation"
            )
        filename, generation = parsed
        segment_parent = parsed_path.parent
        try:
            segment_start = float(segment_parent.name)
        except (TypeError, ValueError, OverflowError):
            output_key: tuple[object, ...] = ("literal", segment_parent)
        else:
            output_key = (
                ("numeric", segment_parent.parent, segment_start)
                if math.isfinite(segment_start)
                else ("literal", segment_parent)
            )
        group = generations.setdefault(
            output_key,
            {"parents": set(), "families": set(), "by_generation": {}},
        )
        parents: set[PurePosixPath] = group["parents"]
        parents.add(segment_parent)
        if len(parents) != 1:
            raise ArchiveReductionError("ambiguous force coefficient segments")
        families: set[str] = group["families"]
        families.add(filename)
        if len(families) != 1:
            raise ArchiveReductionError("ambiguous force coefficient dialects")
        by_generation: dict[int, str] = group["by_generation"]
        if generation in by_generation:
            raise ArchiveReductionError("ambiguous force coefficient generations")
        by_generation[generation] = path

    # OpenFOAM may leave coefficient.dat beside coefficient_0.dat and later
    # numbered generations after a cold restart.  The highest numeric
    # generation owns that exact output directory.  Keep every other
    # authenticated manifest member in custody, but never feed an older
    # generation into a reduction as a second segment.
    return sorted(
        max(group["by_generation"].items(), key=lambda item: item[0])[1]
        for group in generations.values()
    )


@contextmanager
def _coefficient_sources(
    store: ArchiveMemberStore | EvidenceObjectStore,
    pointer: RemoteEvidencePointer,
    members: list[str],
) -> Iterator[list[Path]]:
    """Keep at most one authenticated member context open for this pointer.

    Member contexts protect the cache with a shared lock after materializing
    under an exclusive lock. Entering another context while one is yielded
    would wait on our own shared lock. Multiple histories therefore need
    independent byte copies before reduction, not overlapping cache leases.
    """
    if len(members) == 1:
        with store.member_source(pointer, members[0]) as source:
            yield [Path(source)]
        return
    with TemporaryDirectory(prefix="airfoilfoam-archive-coefficients-") as temporary:
        paths = []
        width = len(str(len(members)))
        for index, member in enumerate(members):
            # Preserve the numeric time parent and exact filename/suffix for
            # segment ordering and gzip readers. Distinct roots prevent any
            # basename or backend-materialization alias from sharing bytes.
            with store.member_source(pointer, member) as source:
                original = Path(source)
                destination = (
                    Path(temporary) / f"member-{index:0{width}d}"
                    / original.parent.name / original.name
                )
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(original, destination)
            paths.append(destination)
        yield paths


def _authenticated_transient_start(
    store: ArchiveMemberStore | EvidenceObjectStore,
    pointer: RemoteEvidencePointer,
    entries: Iterable[Mapping[str, object]],
) -> float | None:
    """Read the exact same-case start marker only when it is archived.

    A coefficient tail can prove a scientific average but cannot prove how
    much physical time the case already consumed.  Exact continuation needs
    the latter so it never resets the FAST=9 / FINAL=12 recovery ceiling.
    The caller has already authenticated every manifest member; absence or a
    malformed marker is therefore an honest reason to choose a fresh rerun,
    not a reason to invent an origin from a trimmed coefficient suffix.
    """
    if not any(entry.get("path") == _TRANSIENT_START_ARCHIVE_MEMBER for entry in entries):
        return None
    try:
        with store.member_source(pointer, _TRANSIENT_START_ARCHIVE_MEMBER) as source:
            raw = json.loads(Path(source).read_text())
    except Exception:  # noqa: BLE001 - a bad archive marker is non-restartable
        return None
    if not isinstance(raw, dict):
        return None
    value = raw.get("transient_start")
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return None
    start = float(value)
    return start if math.isfinite(start) and start >= 0.0 else None


def _steady_equivalent_declaration(
    manifest: dict[str, Any],
    manifest_bytes: bytes,
    entries: list[dict[str, Any]],
    *,
    fidelity: str,
    revalidation: SteadyEquivalentArchiveRevalidation,
) -> NoSheddingCertificate:
    """Constrain the exception to the authenticated real producer shape."""
    if not isinstance(revalidation, SteadyEquivalentArchiveRevalidation):
        raise ArchiveReductionError("steady-equivalent revalidation context is invalid")
    if (
        fidelity != "urans_full"
        or manifest.get("unsteady") is not False
        or type(manifest.get("schemaVersion")) is not int
        or manifest["schemaVersion"] != 2
        or manifest.get("methodKey") != "openfoam.urans"
        or type(manifest.get("uransRecoveryVersion")) is not int
        or manifest["uransRecoveryVersion"] != 14
        or type(revalidation.urans_recovery_version) is not int
        or revalidation.urans_recovery_version != 14
    ):
        raise ArchiveReductionError("unsupported steady-equivalent URANS declaration")
    if hashlib.sha256(manifest_bytes).hexdigest() != revalidation.manifest_sha256:
        raise ArchiveReductionError("steady-equivalent registered manifest identity differs")
    for key, expected in (
        ("chordM", revalidation.chord_m),
        ("speedMps", revalidation.speed_mps),
        ("aoaDeg", revalidation.aoa_deg),
    ):
        if _finite(manifest.get(key), key) != _finite(expected, f"expected {key}"):
            raise ArchiveReductionError("steady-equivalent physical identity differs")

    point = _require_object(revalidation.point, "original steady-equivalent point")
    if (
        point.get("method_key") != "openfoam.urans"
        or point.get("fidelity") != "urans_full"
        or point.get("unsteady") is not False
        or point.get("converged") is not True
        or point.get("error") is not None
        or point.get("urans_cycle_certificate") is not None
        or point.get("aperiodic_mean_certificate") is not None
        or point.get("frame_track") is not None
        or _finite(point.get("aoa_deg"), "original AoA") != revalidation.aoa_deg
    ):
        raise ArchiveReductionError("incompatible original steady-equivalent point")
    engine = _require_object(manifest.get("engine"), "steady-equivalent engine")
    if not {
        "family", "distribution", "version", "numerics_revision", "adapter_contract_version"
    }.issubset(engine):
        raise ArchiveReductionError("incomplete steady-equivalent engine identity")
    try:
        runtime = EngineRuntimeIdentity.model_validate(engine, strict=True)
    except ValueError as exc:
        raise ArchiveReductionError("invalid steady-equivalent engine identity") from exc
    if (
        engine != point.get("engine")
        or runtime.compatibility_key != "openfoam:opencfd:2606:numerics-2"
        or runtime.adapter_contract_version != 1
        or manifest.get("engineNamespace") != runtime.compatibility_key
    ):
        raise ArchiveReductionError("steady-equivalent producing engine identity differs")

    raw_certificate = _require_object(
        point.get("no_shedding_certificate"), "original no-shedding certificate"
    )
    try:
        if (
            raw_certificate.get("certified") is not True
            or set(raw_certificate) != set(NoSheddingCertificate.model_fields)
        ):
            raise ValueError("certificate is not the complete certified contract")
        certificate = NoSheddingCertificate.model_validate(raw_certificate, strict=True)
    except ValueError as exc:
        raise ArchiveReductionError("invalid original no-shedding certificate") from exc
    if (
        certificate.relative_tolerance != NO_SHEDDING_REL_TOL
        or certificate.absolute_floor != NO_SHEDDING_ABS_FLOOR
        or certificate.required_observation_s != no_shedding_min_observation_s(
            speed=revalidation.speed_mps, chord=revalidation.chord_m
        )
        or certificate.observation_start_time
        != _finite(manifest.get("windowStart"), "steady-equivalent windowStart")
        or certificate.observation_end_time
        != _finite(manifest.get("windowEnd"), "steady-equivalent windowEnd")
    ):
        raise ArchiveReductionError("steady-equivalent certificate window or policy differs")
    for channel in ("cl", "cd", "cm"):
        if (
            _finite(point.get(channel), f"original {channel}")
            != getattr(certificate, f"{channel}_mean")
            or _finite(point.get(f"{channel}_std"), f"original {channel} RMS")
            != getattr(certificate, f"{channel}_rms")
        ):
            raise ArchiveReductionError("original point differs from its no-shedding certificate")

    history = _require_object(point.get("force_history"), "original force history")
    if (
        type(history.get("samples")) is not int
        or history["samples"] < certificate.source_sample_count
        or history.get("period_s") is not None
        or history.get("retained_cycles") is not None
        or _finite(history.get("shedding_freq_hz"), "original shedding frequency") != 0
        or _finite(history.get("window_start"), "original history start")
        != certificate.observation_start_time
        or _finite(history.get("window_end"), "original history end")
        != certificate.observation_end_time
    ):
        raise ArchiveReductionError("incompatible original no-shedding force history")

    case_value, post_value = manifest.get("casePath"), manifest.get("postPath")
    if not isinstance(case_value, str) or not isinstance(post_value, str):
        raise ArchiveReductionError("steady-equivalent case ownership is missing")
    case, post = PurePosixPath(case_value), PurePosixPath(post_value)
    if (
        not case.is_absolute()
        or len(case.parts) < 5
        or case.parts[-4] != "jobs"
        or case.parts[-2] != "cases"
        or ".." in case.parts
        or post.parent != case
        or re.fullmatch(r"transient_a[0-9]+", post.name) is None
        or point.get("case_slug") != case.name
        or point.get("continuation_transient_subdir") != post.name
    ):
        raise ArchiveReductionError("steady-equivalent case ownership differs")

    media = _require_object(manifest.get("media"), "steady-equivalent media")
    requested = media.get("requestedFields")
    images = _require_object(media.get("instantaneous"), "instantaneous media")
    if (
        media.get("expectedRoles") != ["instantaneous"]
        or media.get("mean") != {}
        or media.get("video") != {}
        or media.get("unavailable") != {}
        or not isinstance(point.get("images"), dict)
        or set(point["images"]) != set(images)
        or point.get("mean_images") != {}
        or point.get("video") != {}
        or not isinstance(requested, list)
        or not requested
        or any(not isinstance(field, str) or not field for field in requested)
        or len(set(requested)) != len(requested)
        or set(requested) != set(images)
        or any(not isinstance(path, str) or not path for path in images.values())
        or manifest.get("bundleExcludes") != ["frames"]
    ):
        raise ArchiveReductionError("incompatible steady-equivalent field/media roles")

    # Stored engine points carry job-file URL paths; the immutable manifest
    # retains paths relative to this exact case and angle window. Never compare
    # suffixes alone or infer media from another point/job.
    image_window = post.name[len("transient_"):]
    for field, relative in images.items():
        relative = _safe_member_path(relative, "steady-equivalent image path")
        if (
            relative != f"{image_window}/images/{field}.png"
            or point["images"][field]
            != f"/jobs/{case.parts[-3]}/files/cases/{case.name}/{relative}"
        ):
            raise ArchiveReductionError("steady-equivalent media ownership differs")

    roles = {entry["path"]: entry.get("role") for entry in entries}
    if (
        roles.get(_TRANSIENT_START_ARCHIVE_MEMBER) != "continuation_state"
        or roles.get("openfoam/transient/system/controlDict") != "dictionary"
    ):
        raise ArchiveReductionError("steady-equivalent transient proof is not declared")
    fields: dict[float, set[str]] = {}
    field_labels: dict[float, str] = {}
    coefficient_starts: set[float] = set()
    for path in _coefficient_members(entries):
        parts = path.split("/")
        parsed_filename = force_coefficient_file_generation(parts[-1])
        if (
            len(parts) == 7
            and parts[:6] == [
                "openfoam", "transient", "steady_initialization",
                "postProcessing", "forceCoeffs1", "0",
            ]
            and parsed_filename is not None
            and parsed_filename[0] == "coefficient.dat"
        ):
            continue
        if (
            len(parts) != 5
            or parts[:3] != ["openfoam", "postProcessing", "forceCoeffs1"]
            or parsed_filename is None
            or parsed_filename[0] != "coefficient.dat"
        ):
            raise ArchiveReductionError("mixed steady-equivalent coefficient sources")
        try:
            segment_start = float(parts[3])
        except ValueError as exc:
            raise ArchiveReductionError("invalid transient coefficient segment") from exc
        if not math.isfinite(segment_start) or segment_start < 0:
            raise ArchiveReductionError("invalid transient coefficient segment")
        if segment_start in coefficient_starts:
            raise ArchiveReductionError("ambiguous transient coefficient segments")
        coefficient_starts.add(segment_start)
    for entry in entries:
        if entry.get("role") != "time_directory":
            continue
        path = entry["path"]
        parts = path.split("/")
        if len(parts) < 3 or parts[0] != "time_directories":
            raise ArchiveReductionError("mixed steady-equivalent field sources")
        try:
            timestamp = float(parts[1])
        except ValueError as exc:
            raise ArchiveReductionError("invalid steady-equivalent field time") from exc
        if not (
            certificate.observation_start_time <= timestamp
            <= certificate.observation_end_time
        ):
            raise ArchiveReductionError("steady-equivalent field time is outside observation")
        if timestamp in field_labels and field_labels[timestamp] != parts[1]:
            raise ArchiveReductionError("ambiguous steady-equivalent field times")
        field_labels[timestamp] = parts[1]
        field_set = fields.setdefault(timestamp, set())
        if len(parts) == 3 and parts[2] in {"U", "p"}:
            if type(entry.get("byteSize")) is not int or entry["byteSize"] <= 0:
                raise ArchiveReductionError("steady-equivalent field member is empty")
            field_set.add(parts[2])
    if not fields or any(not {"U", "p"}.issubset(names) for names in fields.values()):
        raise ArchiveReductionError("steady-equivalent observation has no complete U/p fields")
    return certificate


def _steady_equivalent_transient_proof(
    store: ArchiveMemberStore | EvidenceObjectStore,
    pointer: RemoteEvidencePointer,
    *,
    transient_start: float | None,
    revalidation: SteadyEquivalentArchiveRevalidation,
    certificate: NoSheddingCertificate,
) -> None:
    """Read only after full generation-pinned all-member authentication."""
    history = revalidation.point["force_history"]
    source_start = _finite(history.get("source_start_time"), "original transient source start")
    if transient_start is None or not (
        transient_start <= source_start <= certificate.observation_start_time
    ):
        raise ArchiveReductionError("steady-equivalent transient origin is unproved")
    try:
        with store.member_source(pointer, "openfoam/transient/system/controlDict") as source:
            control = Path(source).read_text()
    except Exception as exc:  # noqa: BLE001
        raise ArchiveReductionError("steady-equivalent transient dictionary is unreadable") from exc
    control = re.sub(r"/\*.*?\*/|//[^\n]*", "", control, flags=re.DOTALL)
    # This narrow producer contract has no dictionary includes/substitutions.
    # Do not interpret arbitrary OpenFOAM code or guess which application won.
    if (
        "#" in control
        or "$" in control
        or re.findall(r"\bapplication\s+([^;{}]+);", control) != ["pimpleFoam"]
    ):
        raise ArchiveReductionError("steady-equivalent archive does not prove pimpleFoam")


    def declaration(key: str) -> str:
        values = re.findall(r"\b" + re.escape(key) + r"\s+([^;{}]+);", control)
        if len(values) != 1:
            raise ArchiveReductionError("ambiguous steady-equivalent force reference")
        return values[0].strip()

    try:
        if (
            _finite(float(declaration("lRef")), "archived force chord") != revalidation.chord_m
            or _finite(float(declaration("magUInf")), "archived force speed") != revalidation.speed_mps
        ):
            raise ArchiveReductionError("steady-equivalent force reference identity differs")
        angle = math.radians(revalidation.aoa_deg)
        for key, expected in (
            ("dragDir", (math.cos(angle), math.sin(angle), 0.0)),
            ("liftDir", (-math.sin(angle), math.cos(angle), 0.0)),
        ):
            value = declaration(key)
            if not value.startswith("(") or not value.endswith(")"):
                raise ArchiveReductionError("malformed steady-equivalent force direction")
            vector = tuple(float(part) for part in value[1:-1].split())
            # Exact producing-dictionary identity, not a new aerodynamic
            # tolerance or a replacement for raw coefficient certification.
            if vector != expected:
                raise ArchiveReductionError("steady-equivalent force direction identity differs")
    except ValueError as exc:
        raise ArchiveReductionError("unreadable steady-equivalent force reference") from exc


def _recovery_progress_diagnostics(
    audit: CleanCycleAudit,
    fidelity: str,
    *,
    recommended_additional_periods: int | None = None,
) -> dict[str, int]:
    """Additive cross-runtime recovery budget contract.

    `measuredPeriods` is capped because an exhausted response represents the
    exact controller ceiling, while the immutable certificate still preserves
    any longer observed audit for forensic inspection.
    """
    maximum = clean_cycle_max_periods(fidelity)
    progress: dict[str, int] = {
        "measuredPeriods": min(audit.physical_periods, maximum),
        "maxPeriods": maximum,
    }
    if recommended_additional_periods is not None:
        progress["recommendedAdditionalPeriods"] = int(
            recommended_additional_periods
        )
    return progress


def _cycle_disposition(
    cycle: object,
    *,
    selected_start: float | None,
) -> UransCycleDisposition:
    """Map reducer diagnostics into the stable persisted certificate enum."""

    # ``CleanCycleAudit`` is intentionally an engine-local data class.  Keep
    # this thin adapter explicit so a later reducer can change diagnostics
    # while the ledger contract remains append-only and inspectable.
    if cycle.clean and selected_start is not None and cycle.start + 1e-10 >= selected_start:
        return UransCycleDisposition.selected
    if cycle.clean:
        return UransCycleDisposition.startup
    reasons = (*cycle.hard_reasons, *cycle.soft_reasons)
    lowered = " ".join(reasons).lower()
    if "frame" in lowered or "phase gap" in lowered or "sample" in lowered:
        return UransCycleDisposition.insufficient_frames
    if "high-frequency" in lowered or "noise" in lowered:
        return UransCycleDisposition.numerically_noisy
    if cycle.hard_reasons:
        return UransCycleDisposition.hard_corrupt
    return UransCycleDisposition.settling_outlier


def clean_cycle_certificate(audit: CleanCycleAudit) -> UransCycleCertificate:
    """Convert one raw audit to the public/persisted certificate contract."""

    selected_start = audit.selected_start
    selected = [
        cycle
        for cycle in audit.cycles
        if cycle.clean
        and selected_start is not None
        and cycle.start + 1e-10 >= selected_start
    ]
    return UransCycleCertificate(
        reducer_version=CLEAN_CYCLE_CERTIFICATION_VERSION,
        period_s=audit.period_s,
        phase_samples=audit.phase_samples,
        required_clean_cycles=audit.required_clean_cycles,
        terminal_clean_cycles=audit.terminal_clean_cycles,
        selected_cycle_start_index=selected[0].index if selected else None,
        certified=audit.certified,
        cadence_adjusted=audit.cadence_adjusted,
        cycles=[
            UransCycleCertificateCycle(
                index=cycle.index,
                t_start=cycle.start,
                t_end=cycle.end,
                coefficient_samples=cycle.samples,
                field_frames=cycle.frames or 0,
                phase_max_gap=cycle.phase_gap,
                phase_shift_bins=abs(cycle.phase_shift_bins),
                cl_mean=cycle.cl_mean,
                cd_mean=cycle.cd_mean,
                cm_mean=cycle.cm_mean,
                cl_shape_error=cycle.cl_shape_error,
                cd_shape_error=cycle.cd_shape_error,
                cm_shape_error=cycle.cm_shape_error,
                cl_amplitude_deviation=cycle.cl_amplitude_deviation,
                cd_amplitude_deviation=cycle.cd_amplitude_deviation,
                cm_amplitude_deviation=cycle.cm_amplitude_deviation,
                cl_high_frequency=cycle.cl_high_frequency,
                cd_high_frequency=cycle.cd_high_frequency,
                cm_high_frequency=cycle.cm_high_frequency,
                disposition=_cycle_disposition(cycle, selected_start=selected_start),
                reasons=[*cycle.hard_reasons, *cycle.soft_reasons],
            )
            for cycle in audit.cycles
        ],
    )


def _base_point(*, aoa_deg: float, certificate: UransCycleCertificate | None) -> dict[str, Any]:
    return {
        "aoa_deg": aoa_deg,
        "unsteady": True,
        "converged": bool(certificate and certificate.certified),
        "first_order_fallback": False,
        "images": {},
        "video": {},
        "mean_images": {},
        "urans_cycle_certificate": (
            certificate.model_dump(mode="json") if certificate is not None else None
        ),
        # A current archive-derived no-shedding result replaces this with its
        # bounded proof transport. Periodic reductions never attach a
        # downsampled history: their raw coefficient member plus exact archive
        # identity are the only reduction input.
        "force_history": None,
        "no_shedding_certificate": None,
    }


def _force_history_transport(history: Any) -> dict[str, Any]:
    """Return the bounded force witness tied to a no-shedding certificate.

    The raw archive remains the authoritative source. This small transport is
    persisted only so the control plane can independently verify the current
    certificate's sample count, endpoints, and published means before an
    archive interpretation becomes canonical.
    """
    payload = {
        "t": [float(value) for value in history.t],
        "cl": [float(value) for value in history.cl],
        "cd": [float(value) for value in history.cd],
        "cm": [float(value) for value in history.cm],
        "shedding_freq_hz": float(history.shedding_freq_hz),
        "samples": int(history.samples),
        "period_s": history.period_s,
        "retained_cycles": history.retained_cycles,
        "window_start": float(history.window_start),
        "window_end": float(history.window_end),
    }
    origin = getattr(history, "source_start_time", None)
    if origin is not None:
        if not math.isfinite(origin) or not history.t or origin > history.t[0]:
            raise ValueError("Invalid source history start")
        payload["source_start_time"] = float(origin)
    return payload


def _no_shedding_certificate(
    history: Any,
    *,
    required_observation_s: float,
    raw_source_sample_count: int,
) -> NoSheddingCertificate | None:
    """Build one typed certificate from the exact terminal raw observation."""
    channels = (history.t, history.cl, history.cd, history.cm)
    transport_count = len(history.t)
    if transport_count < 2 or any(len(channel) != transport_count for channel in channels):
        return None
    try:
        values = [float(value) for channel in channels for value in channel]
        source_count = int(raw_source_sample_count)
        start = float(history.t[0])
        end = float(history.t[-1])
        required = float(required_observation_s)
    except (TypeError, ValueError, OverflowError):
        return None
    if (
        source_count < NO_SHEDDING_MIN_SAMPLE_COUNT
        or transport_count < NO_SHEDDING_MIN_SAMPLE_COUNT
        or source_count < transport_count
        or not all(math.isfinite(value) for value in values)
        or not math.isfinite(required)
        or required <= 0
        or end <= start
        or any(float(history.t[index + 1]) <= float(history.t[index]) for index in range(transport_count - 1))
    ):
        return None
    try:
        transport_statistics = force_history_transport_statistics(history)
        return NoSheddingCertificate(
            reducer_version="no-shedding-v1",
            certified=True,
            required_observation_s=required,
            observation_start_time=start,
            observation_end_time=end,
            observed_observation_s=end - start,
            source_sample_count=source_count,
            transport_sample_count=transport_count,
            relative_tolerance=NO_SHEDDING_REL_TOL,
            absolute_floor=NO_SHEDDING_ABS_FLOOR,
            cl_mean=float(history.cl_mean),
            cd_mean=float(history.cd_mean),
            cm_mean=float(history.cm_mean),
            cl_rms=float(history.cl_rms),
            cd_rms=float(history.cd_rms),
            cm_rms=float(history.cm_rms),
            transport_cl_mean=transport_statistics.cl_mean,
            transport_cd_mean=transport_statistics.cd_mean,
            transport_cm_mean=transport_statistics.cm_mean,
            transport_cl_rms=transport_statistics.cl_rms,
            transport_cd_rms=transport_statistics.cd_rms,
            transport_cm_rms=transport_statistics.cm_rms,
        )
    except (TypeError, ValueError, OverflowError):
        return None


def _manifest_signature(
    pointer: RemoteEvidencePointer,
    manifest_bytes: bytes,
    coefficient_paths: list[str],
    frame_times: list[float],
) -> str:
    return _stable_json_sha256(
        {
            "contract": "archive-clean-cycle-reduction-v1",
            "pointer": pointer.to_dict(),
            "manifestSha256": hashlib.sha256(manifest_bytes).hexdigest(),
            "coefficientPaths": coefficient_paths,
            "fieldFrameTimes": frame_times,
        }
    )


def _recovery_exhausted_reduction(
    *,
    signature: str,
    point: dict[str, Any],
    base_diagnostics: Mapping[str, Any],
    audit: CleanCycleAudit,
    fidelity: str,
    required_cycles: int,
    reason: str,
) -> ArchiveCleanCycleReduction:
    """Preserve exhausted raw evidence without scheduling another physical run.

    The archive worker is allowed to discover a critical exhausted trajectory,
    but it is never allowed to quietly turn that discovery into another
    continuation.  The sweeper stages its immutable cycle audit as a terminal
    interpretation and records no recovery-action handoff for this state.
    """

    return ArchiveCleanCycleReduction(
        state="recovery_exhausted",
        input_evidence_signature=signature,
        point=point,
        diagnostics={
            **base_diagnostics,
            "reason": reason,
            "critical": True,
            "recoveryState": "exhausted",
            "auditedPeriods": len(audit.cycles),
            "maximumPeriods": clean_cycle_max_periods(fidelity),
            "recoveryProgress": _recovery_progress_diagnostics(audit, fidelity),
            "terminalCleanCycles": audit.terminal_clean_cycles,
            "requiredCleanCycles": required_cycles,
        },
    )


def reduce_remote_archive_clean_cycles(
    store: ArchiveMemberStore | EvidenceObjectStore,
    pointer: RemoteEvidencePointer,
    *,
    fidelity: str,
    steady_equivalent_revalidation: SteadyEquivalentArchiveRevalidation | None = None,
) -> ArchiveCleanCycleReduction:
    """Reduce one exact GCS archive from raw coefficient/field evidence.

    The all-member verification is intentionally before any value is returned:
    a valid tar digest alone is not proof that each manifest-declared force and
    field member is present.  This makes the response fit for an immutable
    interpretation ledger and prevents a backfill from treating a rendered,
    downsampled payload as a substitute for the raw simulation.

    The default still requires the independent unsteady-evidence marker.
    An explicit original-owner revalidation context enables only the supported
    FULL no-shedding producer shape; it cannot enable periodic acceptance or
    mutate/select a stored result.
    """

    if fidelity not in {"urans_precalc", "urans_full"}:
        raise ArchiveReductionError("archive clean-cycle reduction requires URANS fidelity")
    try:
        with store.member_source(pointer, "evidence_manifest.json") as manifest_path:
            manifest_bytes = Path(manifest_path).read_bytes()
    except Exception as exc:  # noqa: BLE001 - storage backend errors are typed externally
        raise ArchiveReductionError(
            f"raw archive manifest cannot be materialized: {exc}"
        ) from exc
    manifest, entries = _manifest_from_bytes(manifest_bytes)
    # A legacy true marker remains an independent proof path. A positive
    # declaration of another method can never borrow that marker.
    if manifest.get("methodKey") is not None and manifest["methodKey"] != "openfoam.urans":
        raise ArchiveReductionError("raw archive declares an incompatible numerical method")
    original_no_shedding_certificate = None
    if steady_equivalent_revalidation is not None:
        original_no_shedding_certificate = _steady_equivalent_declaration(
            manifest, manifest_bytes, entries,
            fidelity=fidelity, revalidation=steady_equivalent_revalidation,
        )
    elif manifest.get("unsteady") is not True:
        raise ArchiveReductionError("raw archive is not marked as URANS evidence")
    chord = _positive(manifest.get("chordM"), "raw archive chordM")
    speed = _positive(manifest.get("speedMps"), "raw archive speedMps")
    aoa_deg = _finite(manifest.get("aoaDeg"), "raw archive aoaDeg")
    coefficient_paths = _coefficient_members(entries)
    frame_times = _frame_times(entries)
    signature = _manifest_signature(pointer, manifest_bytes, coefficient_paths, frame_times)

    # A full fresh verification binds both the raw manifest and every saved
    # field member to this exact immutable GCS generation.  It is expensive by
    # design, but this is a one-time evidence migration—not a browser poll.
    try:
        verified_member_count = store.verify_all_manifest_members(
            pointer,
            expected_manifest=manifest_bytes,
            fresh_download=True,
        )
    except Exception as exc:  # noqa: BLE001
        raise ArchiveReductionError(
            f"raw archive member verification failed: {exc}"
        ) from exc

    transient_start = _authenticated_transient_start(store, pointer, entries)
    if steady_equivalent_revalidation is not None:
        assert original_no_shedding_certificate is not None
        _steady_equivalent_transient_proof(
            store, pointer, transient_start=transient_start,
            revalidation=steady_equivalent_revalidation,
            certificate=original_no_shedding_certificate,
        )

    base_diagnostics: dict[str, Any] = {
        "source": "archive_backfill",
        # Numerical URANS provenance is separate from the physical wake.
        # The marker or opt-in authenticated producer proof distinguishes
        # an actual flat URANS observation from an ordinary RANS calculation.
        "unsteadyEvidence": True,
        "rawManifestSha256": hashlib.sha256(manifest_bytes).hexdigest(),
        "verifiedMemberCount": verified_member_count,
        "forceCoefficientMembers": coefficient_paths,
        "savedFieldFrameCount": len(frame_times),
        "fidelity": fidelity,
        "authenticatedTransientStart": transient_start,
    }
    if steady_equivalent_revalidation is not None:
        base_diagnostics["steadyEquivalentRevalidation"] = True
        base_diagnostics["producerUransRecoveryVersion"] = manifest["uransRecoveryVersion"]
    if not coefficient_paths:
        return ArchiveCleanCycleReduction(
            state="missing_evidence",
            input_evidence_signature=signature,
            point=_base_point(aoa_deg=aoa_deg, certificate=None),
            diagnostics={
                **base_diagnostics,
                "reason": "archive has no manifest-declared raw force coefficient member",
            },
        )

    try:
        with _coefficient_sources(store, pointer, coefficient_paths) as raw_coefficient_paths:
            reduction_paths = raw_coefficient_paths
            if steady_equivalent_revalidation is not None:
                # A warm-start iteration label must never become transient
                # elapsed time, overlap this observation or supply its rows.
                transient_paths = []
                for member, source in zip(coefficient_paths, raw_coefficient_paths):
                    if member.startswith("openfoam/postProcessing/"):
                        boundary = float(member.split("/")[3])
                        if transient_start is None or not (
                            transient_start <= boundary <= manifest["windowEnd"]
                        ):
                            raise ArchiveReductionError("transient coefficient ownership differs")
                        transient_paths.append(source)
                    else:
                        initial_times, *_ = coefficient_series(source)
                        if transient_start is None or float(initial_times[-1]) > transient_start:
                            raise ArchiveReductionError("steady initialization overlaps transient data")
                if not transient_paths:
                    raise ArchiveReductionError("no raw transient coefficient history")
                transient_times, *_ = coefficient_series(transient_paths)
                if float(transient_times[0]) != _finite(
                    steady_equivalent_revalidation.point["force_history"].get("source_start_time"),
                    "original transient source start",
                ):
                    raise ArchiveReductionError("raw transient history identity differs")
                reduction_paths = transient_paths
            times, cl, cd, cm = coefficient_series(reduction_paths)
            invalid_coefficient_times = coefficient_invalid_value_times(
                reduction_paths
            )
            if times.size == 0:
                raise ArchiveReductionError(
                    "raw archive has no finite force coefficient samples"
                )
            required_no_shedding_observation = no_shedding_min_observation_s(
                speed=speed,
                chord=chord,
            )
            invalid_latest = (
                max(float(timestamp) for timestamp in invalid_coefficient_times)
                if invalid_coefficient_times.size
                else float("-inf")
            )
            raw_latest_time = max(float(times[-1]), invalid_latest)
            terminal_no_shedding_start = (
                raw_latest_time - required_no_shedding_observation
                if math.isfinite(required_no_shedding_observation)
                else math.inf
            )
            # Grade the *terminal physical slow-wake horizon*, not the entire
            # retained trajectory. A damaged startup must not poison a clean
            # late steady wake, but a terminal NaN/noisy sample must never be
            # averaged away. ``force_history`` interpolates the exact boundary
            # between actual samples, so this duration cannot be shortened by
            # an adaptive time step.
            no_shedding_history = force_history(
                reduction_paths,
                speed=speed,
                chord=chord,
                discard_fraction=0.0,
                observation_start_time=(
                    terminal_no_shedding_start
                    if math.isfinite(terminal_no_shedding_start)
                    else None
                ),
                preserve_observation_window=True,
                alpha_deg=aoa_deg,
            )
    except Exception as exc:  # noqa: BLE001
        raise ArchiveReductionError(
            f"raw archive force coefficient members cannot be reduced: {exc}"
        ) from exc

    no_shedding_start = (
        float(no_shedding_history.t[0]) if no_shedding_history.t else math.inf
    )
    no_shedding_end = (
        float(no_shedding_history.t[-1]) if no_shedding_history.t else -math.inf
    )
    no_shedding_endpoint_tolerance = 1e-10 * max(
        1.0,
        abs(no_shedding_start),
        abs(no_shedding_end),
        abs(raw_latest_time),
        abs(terminal_no_shedding_start),
    )
    # The raw terminal timestamp includes rows the permissive numeric reader
    # has discarded.  This is the key fail-closed distinction: a NaN after the
    # last valid row cannot redefine the end of the physical observation.
    terminal_window_matches_raw = (
        math.isfinite(terminal_no_shedding_start)
        and abs(no_shedding_start - terminal_no_shedding_start)
        <= no_shedding_endpoint_tolerance
        and abs(no_shedding_end - raw_latest_time)
        <= no_shedding_endpoint_tolerance
    )
    invalid_no_shedding_sample = bool(
        any(
            terminal_no_shedding_start - no_shedding_endpoint_tolerance
            <= float(timestamp)
            <= raw_latest_time + no_shedding_endpoint_tolerance
            for timestamp in invalid_coefficient_times
        )
    )
    terminal_raw_source_samples = int(
        sum(
            terminal_no_shedding_start - no_shedding_endpoint_tolerance
            <= float(timestamp)
            <= raw_latest_time + no_shedding_endpoint_tolerance
            for timestamp in times
        )
    )
    if steady_equivalent_revalidation is not None and (
        manifest["windowStart"] != terminal_no_shedding_start
        or manifest["windowEnd"] != raw_latest_time
        or no_shedding_start != manifest["windowStart"]
        or no_shedding_end != manifest["windowEnd"]
    ):
        raise ArchiveReductionError("steady-equivalent raw observation window differs")

    if is_no_shedding(no_shedding_history):
        certificate = _no_shedding_certificate(
            no_shedding_history,
            required_observation_s=required_no_shedding_observation,
            raw_source_sample_count=terminal_raw_source_samples,
        )
        if (
            invalid_no_shedding_sample
            or not terminal_window_matches_raw
            or certificate is None
            or certificate.cd_mean <= 0
            or (
                original_no_shedding_certificate is not None
                and (
                    certificate.model_dump(mode="json")
                    != original_no_shedding_certificate.model_dump(mode="json")
                    or no_shedding_history.samples
                    != steady_equivalent_revalidation.point["force_history"]["samples"]
                )
            )
        ):
            reason = (
                "terminal no-shedding observation contains a non-finite coefficient sample"
                if invalid_no_shedding_sample
                else "terminal no-shedding observation does not reach the latest raw coefficient timestamp"
                if not terminal_window_matches_raw
                else "terminal no-shedding observation has non-positive drag"
                if certificate is not None and certificate.cd_mean <= 0
                else "terminal no-shedding observation differs from the original certified source"
                if certificate is not None and original_no_shedding_certificate is not None
                else "terminal no-shedding observation cannot produce a typed physical certificate"
            )
            return ArchiveCleanCycleReduction(
                state="rerun_required",
                input_evidence_signature=signature,
                point=_base_point(aoa_deg=aoa_deg, certificate=None),
                diagnostics={
                    **base_diagnostics,
                    "regime": "steady_equivalent",
                    "reason": reason,
                },
            )
        point = _base_point(aoa_deg=aoa_deg, certificate=None)
        point.update(
            {
                "unsteady": False,
                "converged": True,
                "cl": certificate.cl_mean,
                "cd": certificate.cd_mean,
                "cm": certificate.cm_mean,
                "cl_cd": (
                    certificate.cl_mean / certificate.cd_mean
                    if certificate.cd_mean != 0
                    else None
                ),
                "cl_std": certificate.cl_rms,
                "cd_std": certificate.cd_rms,
                "cm_std": certificate.cm_rms,
                "frame_track": None,
                "force_history": _force_history_transport(no_shedding_history),
                "no_shedding_certificate": certificate.model_dump(mode="json"),
            }
        )
        return ArchiveCleanCycleReduction(
            state="accepted",
            input_evidence_signature=signature,
            point=point,
            diagnostics={
                **base_diagnostics,
                "regime": "steady_equivalent",
                "noSheddingCertificate": certificate.model_dump(mode="json"),
            },
        )

    if steady_equivalent_revalidation is not None:
        return ArchiveCleanCycleReduction(
            state="rerun_required",
            input_evidence_signature=signature,
            point=_base_point(aoa_deg=aoa_deg, certificate=None),
            diagnostics={
                **base_diagnostics,
                "reason": "declared steady-equivalent source fails current raw no-shedding gates",
            },
        )

    required_cycles = clean_cycle_minimum(fidelity)
    latest_physical_time = max(
        raw_latest_time,
        float(frame_times[-1]) if frame_times else float("-inf"),
    )
    tail = clean_periodic_tail(
        times,
        cl,
        cd,
        cm,
        speed=speed,
        chord=chord,
        required_cycles=required_cycles,
        fidelity=fidelity,
        frame_times=frame_times,
        min_frames_per_cycle=20,
        alpha_deg=aoa_deg,
        recovery_origin_time=transient_start,
        recovery_latest_time=latest_physical_time,
        invalid_coefficient_times=invalid_coefficient_times,
    )
    audit: CleanCycleAudit | None = tail.audit if tail is not None else None
    if audit is None:
        estimate = estimate_period(
            times,
            cl,
            speed=speed,
            chord=chord,
            alpha_deg=aoa_deg,
        )
        if estimate is None or estimate.ambiguous:
            estimate = terminal_period_estimate(
                times,
                cl,
                cd,
                cm,
                speed=speed,
                chord=chord,
                required_cycles=required_cycles,
                fidelity=fidelity,
                alpha_deg=aoa_deg,
            )
        if estimate is not None and not estimate.ambiguous and estimate.period_s > 0:
            audit = audit_period_cycles(
                times,
                cl,
                cd,
                cm,
                estimate.period_s,
                fidelity=fidelity,
                required_cycles=required_cycles,
                frame_times=frame_times,
                min_frames_per_cycle=20,
                invalid_coefficient_times=invalid_coefficient_times,
            )
            audit = with_clean_cycle_recovery_progress(
                audit,
                origin_time=transient_start,
                latest_time=latest_physical_time,
            )
    certificate = clean_cycle_certificate(audit) if audit is not None else None
    point = _base_point(aoa_deg=aoa_deg, certificate=certificate)
    if certificate is None:
        return ArchiveCleanCycleReduction(
            state="rerun_required",
            input_evidence_signature=signature,
            point=point,
            diagnostics={
                **base_diagnostics,
                "reason": "raw evidence has no corroborated periodic cadence",
                "terminalCleanCycles": 0,
                "requiredCleanCycles": required_cycles,
            },
        )

    # A real periodic cadence with an uncertified tail is not an excuse to
    # throw away a restartable physical trajectory.  Its immutable archive has
    # precisely the evidence needed to continue the exact case under the
    # clean-cycle controller.  Reserve ``rerun_required`` for the narrower
    # case where raw evidence cannot even establish a periodic cadence.
    if tail is None:
        if transient_start is None:
            return ArchiveCleanCycleReduction(
                state="rerun_required",
                input_evidence_signature=signature,
                point=point,
                diagnostics={
                    **base_diagnostics,
                    "reason": (
                        "raw evidence has a periodic cadence but no authenticated "
                        "same-case transient start for an exact continuation"
                    ),
                    "terminalCleanCycles": certificate.terminal_clean_cycles,
                    "requiredCleanCycles": required_cycles,
                },
            )
        if clean_cycle_recovery_exhausted(audit, fidelity=fidelity):
            return _recovery_exhausted_reduction(
                signature=signature,
                point=point,
                base_diagnostics=base_diagnostics,
                audit=audit,
                fidelity=fidelity,
                required_cycles=required_cycles,
                reason=(
                    "raw evidence reached the clean-cycle recovery cap without "
                    "a publishable terminal suffix"
                ),
            )
        recommended = additional_periods_for_clean_suffix(
            audit,
            fidelity=fidelity,
            required_cycles=required_cycles,
        )
        return ArchiveCleanCycleReduction(
            state="continuation_required",
            input_evidence_signature=signature,
            point=point,
            diagnostics={
                **base_diagnostics,
                "reason": "raw evidence has a periodic cadence but no certified terminal clean-cycle suffix",
                "terminalCleanCycles": certificate.terminal_clean_cycles,
                "requiredCleanCycles": required_cycles,
                "recommendedAdditionalPeriods": recommended,
                "recoveryProgress": _recovery_progress_diagnostics(
                    audit,
                    fidelity,
                    recommended_additional_periods=recommended,
                ),
            },
        )

    stats = period_window_stats(
        *tail.series,
        tail.estimate.period_s,
        established_oscillation=fidelity == "urans_precalc",
    )
    if stats is None:
        raise ArchiveReductionError("certified raw clean-cycle tail has no statistics window")
    point.update(
        {
            "converged": certificate.certified and stats.stationary,
            "cl": stats.cl.mean,
            "cd": stats.cd.mean,
            "cm": stats.cm.mean,
            "cl_cd": stats.cl.mean / stats.cd.mean if stats.cd.mean != 0 else None,
            "cl_std": stats.cl.std,
            "cd_std": stats.cd.std,
            "cm_std": stats.cm.std,
            # It is intentionally absent, not reconstructed from downsampled
            # transport frames.  The certificate records the raw field-frame
            # proof and the UI can fetch stored media separately.
        }
    )
    if not certificate.certified or not stats.stationary:
        if transient_start is None:
            return ArchiveCleanCycleReduction(
                state="rerun_required",
                input_evidence_signature=signature,
                point=point,
                diagnostics={
                    **base_diagnostics,
                    "regime": "periodic",
                    "periodS": tail.estimate.period_s,
                    "reason": (
                        "raw evidence needs more settling periods but has no "
                        "authenticated same-case transient start for continuation"
                    ),
                    "terminalCleanCycles": certificate.terminal_clean_cycles,
                    "requiredCleanCycles": certificate.required_clean_cycles,
                },
            )
        if clean_cycle_recovery_exhausted(audit, fidelity=fidelity):
            return _recovery_exhausted_reduction(
                signature=signature,
                point=point,
                base_diagnostics={
                    **base_diagnostics,
                    "regime": "periodic",
                    "periodS": tail.estimate.period_s,
                    "statisticsStationary": stats.stationary,
                    "statisticsReason": stats.stationary_reason,
                },
                audit=audit,
                fidelity=fidelity,
                required_cycles=required_cycles,
                reason=(
                    "raw evidence reached the clean-cycle recovery cap without "
                    "stationary publishable coefficients"
                ),
            )
        recommended = additional_periods_for_clean_suffix(
            audit,
            fidelity=fidelity,
            required_cycles=required_cycles,
        )
        return ArchiveCleanCycleReduction(
            state="continuation_required",
            input_evidence_signature=signature,
            point=point,
            diagnostics={
                **base_diagnostics,
                "regime": "periodic",
                "periodS": tail.estimate.period_s,
                "terminalCleanCycles": certificate.terminal_clean_cycles,
                "requiredCleanCycles": certificate.required_clean_cycles,
                "statisticsStationary": stats.stationary,
                "statisticsReason": stats.stationary_reason,
                "recommendedAdditionalPeriods": recommended,
                "recoveryProgress": _recovery_progress_diagnostics(
                    audit,
                    fidelity,
                    recommended_additional_periods=recommended,
                ),
            },
        )
    return ArchiveCleanCycleReduction(
        state="accepted",
        input_evidence_signature=signature,
        point=point,
        diagnostics={
            **base_diagnostics,
            "regime": "periodic",
            "periodS": tail.estimate.period_s,
            "terminalCleanCycles": certificate.terminal_clean_cycles,
            "requiredCleanCycles": certificate.required_clean_cycles,
            "statisticsStationary": stats.stationary,
            "statisticsReason": stats.stationary_reason,
        },
    )
