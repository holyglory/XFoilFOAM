"""Small ASCII polyMesh wall projections for engine integration tests."""
from hashlib import sha256
from pathlib import Path


def archived_wall(name):
    """Retain the saved vertex strings and cyclic faces, remapping only point indices."""
    source = (Path(__file__).parent / "fixtures" / "solver-wall" / f"{name}.txt").read_bytes()
    assert sha256(source).hexdigest() == {
        "clear": "8a85c0cd85eed3cdd0d1601bdb4368e8f21ac2cf0f3b298d8eeb9133ec4a7096",
        "crossed": "e5a16a8122ce4b1c4863bef78cd751dd1d7b9b963528bb7192bd550d1f7df0d8",
    }[name]
    coordinates, quads = source.decode("ascii").split("\n\n")
    points = dict(line.split(" ", 1) for line in coordinates.splitlines())
    index = {key: i for i, key in enumerate(points)}
    return list(points.values()), [[index[key] for key in q[2:-1].split()] for q in quads.splitlines()]


def wall_mesh(directory, *, points=None, faces=None, marker="", other=()):
    """Only the wall is used. Other patch rows locate it in the boundary list."""
    poly = directory / "constant/polyMesh"
    poly.mkdir(parents=True, exist_ok=True)
    if points is None:
        points = [f"({x} {y} {z})" for z in ("0", "0.01") for x, y in (("1", "0"), ("0", "0.1"), ("0", "-0.1"))]
    if faces is None:
        faces = [[0, 1, 4, 3], [1, 2, 5, 4], [2, 0, 3, 5]]
    patches = []
    start = 0
    for name, kind, n in [("airfoil", "wall", len(faces)), *other]:
        patches.append(f"{name} {{ type {kind}; nFaces {n}; startFace {start}; }}")
        start += n
    records = [f"{len(face)}({' '.join(map(str, face))})" for face in faces]
    records.extend(["3(0 1 2)"] * (start - len(faces)))
    for name, kind, rows in (("points", "vectorField", points), ("faces", "faceList", records),
                             ("boundary", "polyBoundaryMesh", patches)):
        (poly / name).write_text(
            f"/* {marker} */\nFoamFile\n{{\n version 2.0; format ascii; class {kind}; object {name};\n}}\n"
            f"{len(rows)}\n(\n" + "\n".join(rows) + "\n)\n"
        )
    return poly
