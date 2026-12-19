"""Stdin bridge to the actual native original-media verifier.

The scientific archive boundary is independently covered by the native retirement
suite. This peer exercises the TS-emitted custody packet against real local PNG
bytes, exact CRC/SHA, generation, timestamp and source checks. Apply removes only
these isolated media files; whole-tree deletion remains covered by the native suite.
"""
import json
from pathlib import Path
import sys

sys.path.insert(0, sys.argv[-2])
from airfoilfoam.worker_retirement import _media_authority, _detach_gate

volume = Path(sys.argv[-1])
try:
    packet = json.loads(sys.stdin.buffer.read(4 * 1024**2 + 1))
    gated = packet.get("protocol") == "fenced-detach-v1"
    if gated:
        packet = packet["packet"]
    expected = json.loads((volume / "retirement-science.json").read_text())
    sources = expected["sources"]
    source = sources[0]
    assert packet["action"] in ("preview", "apply", "recover") and packet["job"] == source["executionId"]
    declared, files = {}, {}
    for original in sources:
        relative = original["path"][len(f"jobs/{source['executionId']}/"):]
        signed = {"engineJobId": source["executionId"], "solverId": source["solverId"],
              "promiseId": source["promiseId"], "engineCaseSlug": source["caseSlug"],
              "aoaDeg": source["aoaDeg"], "remoteResultId": source["remoteResultId"],
              "remoteResultAttemptId": source["remoteAttemptId"], "progressiveEvidence": {
                  "sequence": source["sequence"], "reportContentSignature": source["reportSignature"],
                  "pointContentSignature": source["pointSignature"]}}
        declared[relative] = (signed, original["mimeType"])
        files[relative] = {"sha256": original["sha256"], "byteSize": original["byteSize"]}
    selected = expected.get("selectedSources", [])
    if selected:
        assert packet.get("kind") == "ordinary-native-selected-media-v1"
    for presentation in selected:
        relative = presentation["path"][len(f"jobs/{source['executionId']}/"):]
        files[relative] = {"sha256": presentation["sha256"], "byteSize": presentation["byteSize"]}
    for row in [*packet["originalMedia"], *packet.get("selectedMedia", [])]:
        assert row["receipt"]["source"]["sourceInstanceId"] == source["sourceInstanceId"]
        assert row["receipt"]["source"]["assignmentSignature"] == source["assignmentSignature"]
    _media_authority(volume / "jobs" / source["executionId"], packet["originalMedia"],
               packet.get("selectedMedia", []), declared, files, packet.get("selectedMediaInventory", ()))
    with (volume / "retirement-packets.jsonl").open("a") as out:
        out.write(json.dumps(packet) + "\n")
    if packet["action"] != "preview":
        assert gated
        assert packet["plan"] == expected["retirementPlan"]
        if (volume / "retirement-fail-apply").exists():
            raise RuntimeError("injected interruption before local removal")
        with _detach_gate(packet["plan"]) as confirm:
            assert all((volume / item["path"]).is_file() for item in [*sources, *selected])
            confirm()
        for original in [*sources, *selected]:
            (volume / original["path"]).unlink()
    print(json.dumps({"result": {"version": 1, "job": packet["job"], "status": "planned" if packet["action"] == "preview" else "removed",
                                "plan": expected["retirementPlan"], "files": 7, "allocatedBytes": 4096}}))
except Exception:
    print(json.dumps({"refused": "Original media proof refused"}))
