"""Generate a real, small archived source and replay the normal point-level receipt for the sweeper test."""
import base64
import hashlib
import io
import json
from pathlib import Path
import sys
import tarfile

import google_crc32c
import zstandard

from airfoilfoam.evidence_runtime import BrokeredRemoteEvidenceReclaim, reclaim_brokered_remote_evidence

volume, job, action = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
root = volume / "jobs" / job
case = root / "cases/foil"
post = case / "transient_a0"
evidence = case / "a0/evidence"

def write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)

def sha(data):
    return hashlib.sha256(data).hexdigest()

if action == "legacy-bind":
    signed = json.load(sys.stdin)
    for index, value in enumerate(signed):
        result = reclaim_brokered_remote_evidence(root, case / f"a{index}/evidence", BrokeredRemoteEvidenceReclaim(
            job_id=job, case_slug="foil", evidence_base=f"a{index}/evidence",
            receipt=value["receipt"], receipt_hmac=value["receiptHmac"]))
        assert result.state in {"complete", "no_local_bytes"}
    print(json.dumps({"bound": len(signed)}))
    sys.exit(0)

if action in {"legacy-create", "legacy-create-dual", "legacy-create-dual-unbundled",
              "legacy-create-dual-mismatch", "cancelled-partial-create", "fast-create"}:
    import struct
    import zlib
    count = int(sys.argv[4])
    partial = action == "cancelled-partial-create"
    dual = action.startswith("legacy-create-dual")
    unbundled = action == "legacy-create-dual-unbundled"
    mismatch = action == "legacy-create-dual-mismatch"
    fast = action == "fast-create"
    assert count == 3 if partial else count == 1 if fast else count in (2, 8)
    def png(color):
        def chunk(name, body):
            value = name + body
            return struct.pack(">I", len(body)) + value + struct.pack(">I", zlib.crc32(value))
        return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", 2, 2, 8, 2, 0, 0, 0)) +
                chunk(b"IDAT", zlib.compress((b"\x00" + bytes([color, 0, 0]) * 2) * 2)) + chunk(b"IEND", b""))
    for name in (".execute.lock", ".publication.lock"):
        write(root / name, b"")
    write(root / "request.json", json.dumps({"execution_id":job}).encode())
    fields = ("vorticity", "turbulent_viscosity", "turbulent_kinetic_energy", "velocity_x", "velocity_y",
              "pressure", "pressure_coefficient", "velocity_magnitude")
    attempts, remotes, originals, selected = [], [], [], []
    for index in range(count):
        evidence = case / f"a{index}/evidence"
        post_path = case / f"transient_a{index}"
        archived = ({"openfoam/postProcessing/forceCoeffs/0/coefficient.dat": b"# Time Cl Cd Cm\n0.01 0.43 0.018 -0.03\n",
                     f"openfoam/logs/transient_a{index}/log.pimpleFoam": b"Time = 0.02\nURANS stopped\n",
                     "openfoam/constant/polyMesh/points": b"retained shared mesh"}
                    if partial else
                    {"openfoam/system/controlDict": b"application simpleFoam;",
                     "openfoam/constant/polyMesh/points": b"retained shared mesh",
                     "openfoam/logs/foil/pressure-initialization.json": b'{"initialized":true}',
                     f"openfoam/pressure_initialization/foil/attempt-{index:032x}/original/0/T": b"original temperature"})
        if fast:
            key = "postProcessing/forceCoeffs/0/coefficient.dat"
            archived = {"openfoam/system/controlDict": b"application simpleFoam;",
                        "openfoam/constant/polyMesh/points": b"retained shared mesh",
                        "openfoam/" + key: b"# Time Cl Cd Cm\n200 0.43 0.018 -0.03\n"}
            write(case / key, archived["openfoam/" + key])
        for name, body in archived.items():
            write(evidence / name, body)
        write(case / "system/controlDict", archived.get("openfoam/system/controlDict", b"application pimpleFoam;"))
        write(case / "constant/polyMesh/points", archived["openfoam/constant/polyMesh/points"])
        if partial:
            write(post_path / "postProcessing/forceCoeffs/0/coefficient.dat", archived["openfoam/postProcessing/forceCoeffs/0/coefficient.dat"])
            write(post_path / "log.pimpleFoam", archived[f"openfoam/logs/transient_a{index}/log.pimpleFoam"])
        elif not fast:
            write(case / "pressure-initialization.json", archived["openfoam/logs/foil/pressure-initialization.json"])
            write(case / f"pressure_initialization/attempt-{index:032x}/original/0/T", b"original temperature")
        images = {}
        if not partial or index == 0:
            for number, field in enumerate(fields):
                body = png(index * 8 + number + 1)
                name = f"a{index}/images/{field}.png"
                write(case / name, body)
                images[field] = name
                originals.append({"path": f"cases/foil/{name}", "sha256":sha(body), "byteSize":len(body),
                                  "field":field,"index":index})
                if dual and index in {0, 1}:
                    scaled = f"scaled_media/default_v1_zoom2/v8/{field}.png"
                    rendition = png(index * 8 + number + 101) if unbundled or mismatch else body
                    write(evidence / scaled, rendition)
                    if not unbundled:
                        archived[scaled] = body
                    selected.append({"path": f"cases/foil/a{index}/evidence/{scaled}", "sha256":sha(rendition),
                                     "byteSize":len(rendition), "field":field, "index":index})
        manifest = {"schemaVersion":2,"methodKey":"openfoam.urans" if partial else "openfoam.rans",
                    "unsteady":partial,"aoaDeg":index,
                    "casePath":str(case),"postPath":str(post_path if partial else case),"bundleExcludes":["frames"],
                    "media":{"instantaneous":images,"mean":{},"video":{}},
                    "files":[{"path":name,"byteSize":len(body),"sha256":sha(body)} for name,body in archived.items()]}
        raw = json.dumps(manifest,sort_keys=True).encode()
        write(evidence / "evidence_manifest.json", raw)
        payload = io.BytesIO()
        with tarfile.open(fileobj=payload,mode="w") as tar:
            for name, body in {"evidence_manifest.json":raw,**archived}.items():
                info = tarfile.TarInfo(name)
                info.size = len(body)
                tar.addfile(info,io.BytesIO(body))
        tar_bytes = payload.getvalue()
        compressed = zstandard.ZstdCompressor(level=10).compress(tar_bytes)
        write(evidence / "engine_evidence.tar.zst", compressed)
        write(volume / f"{job}-a{index}.tar.zst", compressed)
        checksum = google_crc32c.Checksum(compressed)
        remotes.append({"bucket":"fixture-archive","objectKey":f"archives/{index}","generation":"18446744073709551614",
            "crc32c":base64.b64encode(checksum.digest()).decode(),"storedSha256":sha(compressed),"storedByteSize":len(compressed),
            "tarSha256":sha(tar_bytes),"tarByteSize":len(tar_bytes),"manifestSha256":sha(raw),"manifestByteSize":len(raw),
            "zstdLevel":10,"bundledFileCount":len(archived)})
        artifacts = [{"kind":"manifest","path":f"a{index}/evidence/evidence_manifest.json","sha256":sha(raw),"byte_size":len(raw)},
                     {"kind":"engine_bundle","path":f"a{index}/evidence/engine_evidence.tar.zst","sha256":sha(compressed),"byte_size":len(compressed)}]
        attempts.append({"case_slug":"foil","aoa_deg":index,"cl":0.43,"cd":0.018,"cm":-0.03,
            "method_key":"openfoam.urans" if partial else "openfoam.rans","unsteady":partial,
            "converged":not partial or index == 0,"error":None if not partial or index == 0 else "time budget exhausted",
            "images":images,"mean_images":{},"video":{},"evidence_artifacts":artifacts})
    state = "cancelled" if partial else "completed"
    write(root / "result.json",json.dumps({"job_id":job,"state":state,"polars":[{"chord":1,"speed":30,
        "reynolds":2000000,"mach":0.1,"points":attempts,"attempts":attempts}]}).encode())
    write(root / "status.json",json.dumps({"job_id":job,"state":state,"phase":state,"completed_cases":count,
        "total_cases":5 if partial else count,"active_pids":[],"active_solver":None,"active_case_slug":None,
        "cpu_tokens_held":0,"cpu_tokens_waiting":0}).encode())
    fence = volume / "submissions" / job
    write(fence / ".submission.lock",b"")
    for state in ("accepted","dispatching"):
        write(fence / f".submission-{state}.json",json.dumps({"version":1,"job_id":job,"state":state,
            "recorded_at":"2025-01-01T00:00:00Z","request_sha256":sha((root/"request.json").read_bytes())}).encode())
    print(json.dumps({"remotes":remotes,"originals":originals,"selected":selected}))
    sys.exit(0)

if action == "bind":
    signed = json.load(sys.stdin)
    result = reclaim_brokered_remote_evidence(root, evidence, BrokeredRemoteEvidenceReclaim(
        job_id=job, case_slug="foil", evidence_base="a0/evidence",
        receipt=signed["receipt"], receipt_hmac=signed["receiptHmac"]))
    assert result.state in {"complete","no_local_bytes"}
    assert not (evidence/"engine_evidence.tar.zst").exists()
    print(json.dumps({"state":result.state}))
else:
    assert action in {"good", "bad-member", "retiring", "excluded-frames"}
    write(root/".execute.lock", b"")
    write(root/"request.json", json.dumps({"execution_id":job}).encode())
    archived = {
        "openfoam/postProcessing/forceCoeffs/0/coefficient.dat": b"# Time Cl Cd Cm\n0.01 0.42 0.02 -0.03\n0.02 0.43 0.018 -0.03\n",
        "openfoam/logs/transient_a0/log.pimpleFoam": b"Time = 0.02\nsolver stopped with finite non-converged evidence\n",
    }
    frames = {f"frames/pressure/f{i:04d}.png": b"\x89PNG\r\n\x1a\n" + bytes([i])
              for i in range(3)} if action == "excluded-frames" else {}
    for name, data in frames.items():
        write(evidence/name, data)
    if action == "retiring":
        archived["openfoam/transient/urans_impulse_recovery.json"] = b'{"restarted":true}'
        archived["openfoam/transient/constant/polyMesh/faceZones"] = b"mesh faces"
        material_stdout = b"Time = 0.01\nattempt to use janafThermo out of temperature range 100 -> 2000; T = 92.4\n"
        archived["openfoam/transient/numerical_recovery/v14/event_001/pass_1_material_domain/log.pimpleFoam"] = material_stdout
        write(post / ("log.material-domain-" + sha(material_stdout)), material_stdout)
    for name,data in archived.items():
        write(evidence/name,data)
    write(post/"postProcessing/forceCoeffs/0/coefficient.dat", next(iter(archived.values())))
    write(post/"log.pimpleFoam", archived["openfoam/logs/transient_a0/log.pimpleFoam"])
    write(post/"0.5/U", b"unarchived original field")
    write(post/"1/U", b"latest velocity")
    write(post/"1/p", b"latest pressure")
    manifest = {"schemaVersion":2,"methodKey":"openfoam.urans","unsteady":True,"casePath":str(case),"postPath":str(post),
                "files":[{"path":n,"byteSize":len(b),"sha256":sha(b)} for n,b in {**archived,**frames}.items()],
                "bundleExcludes":["frames"],"media":{"instantaneous":{},"mean":{},"video":{}}}
    if action == "retiring":
        manifest["aoaDeg"] = 0
    raw = json.dumps(manifest,sort_keys=True).encode()
    write(evidence/"evidence_manifest.json",raw)
    payload = io.BytesIO()
    with tarfile.open(fileobj=payload,mode="w") as tar:
        for name,body in {"evidence_manifest.json":raw,**archived}.items():
            if action=="bad-member" and name.endswith("coefficient.dat"):
                body=b"x"*len(body)  # the signed outer bytes are authentic; the inner manifest is wrong
            info=tarfile.TarInfo(name)
            info.size=len(body)
            tar.addfile(info,io.BytesIO(body))
    tar_bytes=payload.getvalue()
    compressed=zstandard.ZstdCompressor(level=10).compress(tar_bytes)
    write(evidence/"engine_evidence.tar.zst",compressed)
    write(volume/(job+".tar.zst"),compressed)
    artifacts=[{"kind":"manifest","path":"a0/evidence/evidence_manifest.json","sha256":sha(raw),"byte_size":len(raw)},
               {"kind":"engine_bundle","path":"a0/evidence/engine_evidence.tar.zst","sha256":sha(compressed),"byte_size":len(compressed)}]
    artifacts.extend({"kind":"frame_image","path":"a0/evidence/"+name,"sha256":sha(data),"byte_size":len(data)}
                     for name, data in frames.items())
    write(root/"status.json",json.dumps({"job_id":job,"state":"cancelled","completed_cases":1}).encode())
    write(root/"result.json",json.dumps({"job_id":job,"state":"cancelled","polars":[{"attempts":[{"case_slug":"foil",
          "aoa_deg":0,"cl":0.43,"cd":0.018,"cm":-0.03,"converged":False,"images":{},"evidence_artifacts":artifacts}]}]}).encode())
    if action == "retiring":
        write(root/".publication.lock", b"")
        fence = volume / "submissions" / job
        write(fence/".submission.lock", b"")
        for state in ("accepted", "dispatching"):
            record = {"version":1,"job_id":job,"state":state,"recorded_at":"2025-01-01T00:00:00Z"}
            if state == "dispatching":
                record["request_sha256"] = sha((root/"request.json").read_bytes())
            write(fence/f".submission-{state}.json", json.dumps(record).encode())
        write(root/"status.json",json.dumps({"job_id":job,"state":"failed","phase":"failed","completed_cases":1,
              "total_cases":1,"active_pids":[],"active_solver":None,"active_case_slug":None,
              "cpu_tokens_held":0,"cpu_tokens_waiting":0}).encode())
        result = json.loads((root/"result.json").read_bytes())
        result["state"] = "failed"
        polar = result["polars"][0]
        polar["attempts"][0].update(method_key="openfoam.urans",unsteady=True,error="time budget exhausted")
        polar["points"] = polar["attempts"]
        write(root/"result.json",json.dumps(result).encode())
        write(post/"processor0/1/U", b"rank-local field")
        write(post/"processor0/constant/polyMesh/sets/nonOrthoFaces", b"decomposed set")
        write(case/"processor0/constant/polyMesh/faceZones", b"partitioned initial mesh")
        write(case/"processor0/constant/polyMesh/sets/nonOrthoFaces", b"initial set")
        write(post/"urans_impulse_recovery.json", b'{"restarted":true}')
        write(root/"meshes/c1/recipe-f00/constant/polyMesh/faceZones", b"mesh faces")
        write(post/"1/uniform/time", b"1")
        (post/"processor0/1/uniform").symlink_to("../../1/uniform", target_is_directory=True)
    print(json.dumps({"bucket":"fixture-bucket","objectKey":"solver-evidence/v1/"+sha(compressed)+".tar.zst",
                      "generation":"18446744073709551614","storedSha256":sha(compressed),"storedByteSize":len(compressed),
                      "tarSha256":sha(tar_bytes),"tarByteSize":len(tar_bytes),"manifestSha256":sha(raw),"manifestByteSize":len(raw),
                      "crc32c":base64.b64encode(google_crc32c.Checksum(compressed).digest()).decode(),"zstdLevel":10,
                      "bundledFileCount":len(archived)}))
