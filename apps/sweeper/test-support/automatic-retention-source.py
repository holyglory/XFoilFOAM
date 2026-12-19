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
        write(case/"a0"/name, data)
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
