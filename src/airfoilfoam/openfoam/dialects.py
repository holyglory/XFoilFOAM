"""Versioned OpenFOAM distribution dialects.

OpenCFD and the OpenFOAM Foundation share physics vocabulary but not a stable
case/CLI/output dialect.  This module is the single boundary for those
differences; the pipeline consumes commands and dictionary specifications from
an adapter instead of branching on distribution strings throughout execution.
"""
from __future__ import annotations

import math
import re
from dataclasses import dataclass
from pathlib import Path

from ..models import (
    ALL_IMAGE_FIELDS,
    EngineCapabilities,
    EngineIdentity,
    ImageField,
    TurbulenceModel,
)
from .foam_dict import Raw, dimensions


class UnsupportedEngineIdentity(ValueError):
    """The runtime has no adapter for the requested logical engine identity."""


@dataclass(frozen=True)
class FoamDictionarySpec:
    path: Path
    class_name: str
    object_name: str
    contents: dict


@dataclass(frozen=True)
class OpenFoamDialect:
    identity: EngineIdentity
    queue_name: str
    coefficient_filename: str
    force_libraries: tuple[str, ...]
    force_interval_key: str
    steady_solver_command: str
    transient_solver_command: str
    potential_foam_command: str
    y_plus_command: str
    vtk_all_times_command: str
    vtk_latest_time_command: str
    control_solver_key: str
    control_solver_value_steady: str
    control_solver_value_transient: str

    def control_solver_entry(self, *, transient: bool) -> dict[str, str]:
        return {
            self.control_solver_key: (
                self.control_solver_value_transient
                if transient
                else self.control_solver_value_steady
            )
        }

    def constant_dictionary_specs(
        self,
        nu: float,
        ras_model: str,
        density: float = 1.0,
    ) -> tuple[FoamDictionarySpec, ...]:
        raise NotImplementedError

    def capabilities(self) -> EngineCapabilities:
        return EngineCapabilities(
            engine=self.identity,
            routing_key=self.queue_name,
            analysis_methods=["rans", "urans"],
            steady=True,
            transient=True,
            volume_fields=True,
            mesh_evidence=True,
            stored_media=True,
            custom_field_rendering=True,
            multi_element_geometry=False,
            supported_turbulence_models=[model.value for model in TurbulenceModel],
            supported_image_fields=[field.value for field in ALL_IMAGE_FIELDS],
        )


@dataclass(frozen=True)
class OpenCfdDialect(OpenFoamDialect):
    def constant_dictionary_specs(
        self,
        nu: float,
        ras_model: str,
        density: float = 1.0,
    ) -> tuple[FoamDictionarySpec, ...]:
        return (
            FoamDictionarySpec(
                Path("constant") / "transportProperties",
                "dictionary",
                "transportProperties",
                {
                    "transportModel": "Newtonian",
                    "nu": Raw(f"{dimensions(0, 2, -1, 0, 0, 0, 0)} {nu:.10g}"),
                },
            ),
            FoamDictionarySpec(
                Path("constant") / "turbulenceProperties",
                "dictionary",
                "turbulenceProperties",
                {
                    "simulationType": "RAS",
                    "RAS": {
                        "RASModel": ras_model,
                        "turbulence": "on",
                        "printCoeffs": "on",
                    },
                },
            ),
        )


@dataclass(frozen=True)
class Foundation14Dialect(OpenFoamDialect):
    def constant_dictionary_specs(
        self,
        nu: float,
        ras_model: str,
        density: float = 1.0,
    ) -> tuple[FoamDictionarySpec, ...]:
        # Foundation v14's modular incompressibleFluid solver reads these two
        # dictionaries; transportProperties/turbulenceProperties are an OpenCFD
        # dialect and must never be emitted into a Foundation case.
        return (
            FoamDictionarySpec(
                Path("constant") / "physicalProperties",
                "dictionary",
                "physicalProperties",
                {
                    "viscosityModel": "constant",
                    "rho": density,
                    "nu": nu,
                },
            ),
            FoamDictionarySpec(
                Path("constant") / "momentumTransport",
                "dictionary",
                "momentumTransport",
                {
                    "simulationType": "RAS",
                    "RAS": {
                        "model": ras_model,
                        "turbulence": "on",
                    },
                },
            ),
        )


OPENCFD_2406_IDENTITY = EngineIdentity(
    family="openfoam",
    distribution="opencfd",
    version="2406",
    numerics_revision="1",
    adapter_contract_version=1,
)

OPENCFD_2606_IDENTITY = EngineIdentity(
    family="openfoam",
    distribution="opencfd",
    version="2606",
    numerics_revision="2",
    adapter_contract_version=1,
)

FOUNDATION_14_IDENTITY = EngineIdentity(
    family="openfoam",
    distribution="foundation",
    version="14",
    numerics_revision="1",
    adapter_contract_version=1,
)

OPENCFD_2606 = OpenCfdDialect(
    identity=OPENCFD_2606_IDENTITY,
    queue_name="openfoam-opencfd-2606-numerics-2",
    coefficient_filename="coefficient.dat",
    force_libraries=("forces",),
    force_interval_key="writeInterval",
    steady_solver_command="simpleFoam",
    transient_solver_command="pimpleFoam",
    potential_foam_command="potentialFoam -writephi -initialiseUBCs",
    y_plus_command="simpleFoam -postProcess -func yPlus -latestTime",
    vtk_all_times_command="foamToVTK -poly-decomp",
    vtk_latest_time_command="foamToVTK -poly-decomp -latestTime",
    control_solver_key="application",
    control_solver_value_steady="simpleFoam",
    control_solver_value_transient="pimpleFoam",
)

FOUNDATION_14 = Foundation14Dialect(
    identity=FOUNDATION_14_IDENTITY,
    queue_name="openfoam-foundation-14",
    coefficient_filename="forceCoeffs.dat",
    force_libraries=('"libforces.so"',),
    force_interval_key="timeInterval",
    steady_solver_command="foamRun -solver incompressibleFluid",
    transient_solver_command="foamRun -solver incompressibleFluid",
    potential_foam_command="potentialFoam -writePhi -initialiseUBCs",
    y_plus_command="foamPostProcess -solver incompressibleFluid -func yPlus -latestTime",
    vtk_all_times_command="foamToVTK -useTimeName",
    vtk_latest_time_command="foamToVTK -latestTime -useTimeName",
    control_solver_key="solver",
    control_solver_value_steady="incompressibleFluid",
    control_solver_value_transient="incompressibleFluid",
)

_DIALECTS: tuple[OpenFoamDialect, ...] = (OPENCFD_2606, FOUNDATION_14)


def supported_openfoam_identities() -> list[EngineIdentity]:
    return [dialect.identity.model_copy(deep=True) for dialect in _DIALECTS]


def get_openfoam_dialect(identity: EngineIdentity | None = None) -> OpenFoamDialect:
    requested = identity or OPENCFD_2606_IDENTITY
    for dialect in _DIALECTS:
        if requested == dialect.identity:
            return dialect
    raise UnsupportedEngineIdentity(
        "unsupported solver identity "
        f"{requested.family}/{requested.distribution}/{requested.version} "
        f"(numerics {requested.numerics_revision}, adapter contract "
        f"{requested.adapter_contract_version})"
    )


def dialect_for_runner(runner) -> OpenFoamDialect:
    settings = getattr(runner, "settings", None)
    identity = settings.engine_identity() if settings is not None else OPENCFD_2606_IDENTITY
    base = get_openfoam_dialect(identity)
    scoped = getattr(runner, "flow_dialect", None)
    if scoped is not None:
        if not isinstance(scoped, OpenFoamDialect) or scoped.identity != base.identity:
            raise UnsupportedEngineIdentity("Request-scoped flow dialect differs from the worker engine")
        return scoped
    return base


FORCE_COEFFICIENT_FILENAMES: tuple[str, ...] = tuple(
    dict.fromkeys(dialect.coefficient_filename for dialect in _DIALECTS)
)


def force_coefficient_file_generation(name: str) -> tuple[str, int] | None:
    """Return (dialect filename, generation), or None for an unrelated name.

    The classic filename is generation -1. OpenFOAM restart output uses
    ``<stem>_<nonnegative decimal integer>.dat``; only ASCII digits count.
    """
    for filename in FORCE_COEFFICIENT_FILENAMES:
        if name == filename:
            return filename, -1
        stem = Path(filename).stem
        match = re.fullmatch(rf"{re.escape(stem)}_([0-9]+)\.dat", name)
        if match is not None:
            try:
                return filename, int(match.group(1))
            except ValueError:
                # An unbounded digit string is not a usable generation name.
                return None
    return None


def current_force_coefficient_file(directory: Path, filename: str) -> Path | None:
    """Resolve one dialect's current generation in exactly this directory.

    Pass ``dialect.coefficient_filename``. Numbered generations supersede the
    classic file, ordered numerically rather than by mtime or sample time.
    Selection precedes file validation: an unusable current generation never
    falls back to an older one. An empty/malformed regular file is returned so
    readers can report unavailable data without borrowing earlier samples.
    Duplicate spellings of the newest numeric generation are ambiguous and
    fail closed. Callers traversing a case must also keep directory ancestors
    in that case.
    """
    if filename not in FORCE_COEFFICIENT_FILENAMES:
        raise ValueError(f"Unsupported force-coefficient filename: {filename}")
    try:
        if directory.is_symlink() or not directory.is_dir():
            return None
        candidates = []
        for path in directory.iterdir():
            generation = force_coefficient_file_generation(path.name)
            if generation is not None and generation[0] == filename:
                candidates.append((generation[1], path.name, path))
        if not candidates:
            return None
        newest_generation = max(candidate[0] for candidate in candidates)
        newest = [candidate for candidate in candidates if candidate[0] == newest_generation]
        if len(newest) != 1:
            return None
        selected = newest[0][2]
        if (
            selected.is_symlink()
            or not selected.is_file()
            or selected.resolve(strict=True).parent != directory.resolve(strict=True)
        ):
            return None
        return selected
    except (OSError, RuntimeError):
        return None


def find_force_coefficient_files(case_dir: Path) -> list[Path]:
    """Return current histories without falling back past an unusable latest segment.

    A retry may leave ``coefficient.dat`` beside numbered generations in one
    segment. Resolve that choice through :func:`current_force_coefficient_file`
    instead of globbing the legacy name. Numeric segment directories are
    ordered by their finite start time; aliases with the same start time are
    ambiguous. A segment containing both dialect families is also ambiguous.
    If the newest numeric segment cannot select exactly one safe current file,
    return no histories: callers using the last item must never certify an old
    pass instead. An unusable earlier segment is omitted when a later genuine
    continuation exists. Non-finite directory names remain unrelated output.
    """
    case_dir = Path(case_dir)
    try:
        if case_dir.is_symlink() or not case_dir.is_dir():
            return []
        case_root = case_dir.resolve(strict=True)
        post_processing = case_dir / "postProcessing"
        force_root = post_processing / "forceCoeffs1"
        if (
            post_processing.is_symlink()
            or force_root.is_symlink()
            or not post_processing.is_dir()
            or not force_root.is_dir()
        ):
            return []
        resolved_force_root = force_root.resolve(strict=True)
        if (
            resolved_force_root.parent != post_processing.resolve(strict=True)
            or not resolved_force_root.is_relative_to(case_root)
        ):
            return []

        by_start: dict[float, list[Path]] = {}
        for segment in force_root.iterdir():
            try:
                start = float(segment.name)
            except (TypeError, ValueError, OverflowError):
                continue
            if not math.isfinite(start):
                continue
            by_start.setdefault(start, []).append(segment)

        def segment_file(segment: Path) -> Path | None:
            if segment.is_symlink() or not segment.is_dir():
                return None
            resolved_segment = segment.resolve(strict=True)
            if (
                resolved_segment.parent != resolved_force_root
                or not resolved_segment.is_relative_to(case_root)
            ):
                return None
            # Inspect names before selecting or validating a file. An unsafe
            # generation from either family cannot expose the other family's
            # older readable bytes as the current solve.
            families = {
                generation[0]
                for path in segment.iterdir()
                if (generation := force_coefficient_file_generation(path.name)) is not None
            }
            if len(families) != 1:
                return None
            return current_force_coefficient_file(segment, next(iter(families)))

        newest_start = max(by_start, default=None)
        files: list[tuple[float, Path]] = []
        for start, segments in by_start.items():
            # ``0`` and ``0.0`` can be old/new attempts with the same physical
            # origin. There is no trustworthy ownership rule between them.
            current = segment_file(segments[0]) if len(segments) == 1 else None
            if current is None:
                if start == newest_start:
                    return []
                continue
            files.append((start, current))

        return [
            path
            for _start, path in sorted(files, key=lambda item: (item[0], item[1].name))
        ]
    except (OSError, RuntimeError, ValueError):
        return []
