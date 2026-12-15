"""Dependency-free force coefficient filenames shared by engines and retention."""
from __future__ import annotations

import re
from pathlib import Path


OPENCFD_COEFFICIENT_FILENAME = "coefficient.dat"
FOUNDATION_COEFFICIENT_FILENAME = "forceCoeffs.dat"
FORCE_COEFFICIENT_FILENAMES: tuple[str, ...] = (OPENCFD_COEFFICIENT_FILENAME, FOUNDATION_COEFFICIENT_FILENAME)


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
