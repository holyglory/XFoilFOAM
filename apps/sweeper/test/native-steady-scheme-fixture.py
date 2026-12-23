"""Generate real native input bytes for governed DB fixtures; never run CFD."""
import hashlib
from pathlib import Path
import sys
import tempfile

root = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(root / "src"))
from airfoilfoam import pipeline
from airfoilfoam.airfoil import load_airfoil
from airfoilfoam.case.builder import CaseBuilder
from airfoilfoam.models import PolarRequest

request = PolarRequest.model_validate({
    "airfoil": {"name": "native-input-fixture", "points": [[1, 0], [.5, .08], [0, 0], [.5, -.04], [1, 0]]},
    "aoa": {"angles": [6]}, "speeds": [25], "chord_lengths": [.15],
    "mesh": {"mesher": "blockmesh-cgrid"},
    "solver": {"flow_solver_family": "simpleFoam", "momentum_scheme": "linearUpwind"},
})
foil = load_airfoil(request.airfoil.name, request.airfoil.coordinates, request.airfoil.points, request.airfoil.format)
mesher = pipeline.get_mesher(request.mesh.mesher)
builder = CaseBuilder(foil, mesher.patches(request.mesh), request.mesh, request.cases()[0],
    request.fluid, request.roughness, request.solver)
with tempfile.TemporaryDirectory(prefix="native-input-fixture-") as temporary:
    builder.write(Path(temporary))
    raw = (Path(temporary) / "system/fvSchemes").read_bytes()
if len(raw) != 1386 or hashlib.sha256(raw).hexdigest() != "134ada53a61513d991946f7e548e1de8c8bf82e8ec3a14bea0367d39737b145e":
    raise ValueError("native steady dictionary no longer matches the existing witnessed contract")
sys.stdout.buffer.write(raw)
