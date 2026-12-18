"""Read-only stdin bridge to the actual native original-media verifier.

The scientific archive boundary is independently covered by the native retirement
suite. This peer exercises the TS-emitted custody packet against real local PNG
bytes, exact CRC/SHA, generation, timestamp and source checks, without removal.
"""
import json
from pathlib import Path
import sys

sys.path.insert(0, sys.argv[-2])
from airfoilfoam.worker_retirement import _originals

volume = Path(sys.argv[-1])
try:
    packet = json.loads(sys.stdin.buffer.read(4 * 1024**2 + 1))
    expected = json.loads((volume / "retirement-science.json").read_text())
    assert packet["action"] == "preview" and packet["job"] == expected["executionId"]
    source = expected
    relative = source["path"][len(f"jobs/{source['executionId']}/"):]
    signed = {"engineJobId": source["executionId"], "solverId": source["solverId"],
              "promiseId": source["promiseId"], "engineCaseSlug": source["caseSlug"],
              "aoaDeg": source["aoaDeg"], "remoteResultId": source["remoteResultId"],
              "remoteResultAttemptId": source["remoteAttemptId"], "progressiveEvidence": {
                  "sequence": source["sequence"], "reportContentSignature": source["reportSignature"],
                  "pointContentSignature": source["pointSignature"]}}
    for row in packet["originalMedia"]:
        assert row["receipt"]["source"]["sourceInstanceId"] == source["sourceInstanceId"]
        assert row["receipt"]["source"]["assignmentSignature"] == source["assignmentSignature"]
    _originals(volume / "jobs" / source["executionId"], packet["originalMedia"],
               {relative: (signed, source["mimeType"])},
               {relative: {"sha256": source["sha256"], "byteSize": source["byteSize"]}})
    with (volume / "retirement-packets.jsonl").open("a") as out:
        out.write(json.dumps(packet) + "\n")
    print(json.dumps({"result": {"version": 1, "job": packet["job"], "status": "planned",
                                "plan": expected["retirementPlan"], "files": 7, "allocatedBytes": 4096}}))
except Exception:
    print(json.dumps({"refused": "Original media proof refused"}))
