from dataclasses import asdict
import hashlib
import json

import pytest

from airfoilfoam.api.predictions import ProgressivePolarRequest, calculate_progressive_polar
from scripts.materials.measure_retained_polar import identity, measure_source, replay_source
from test_polar_history import history, reduction
from test_progressive_polar import observation, policy, prior


def fixture_source(tmp_path):
    request = ProgressivePolarRequest.model_validate({
        "epoch_id": "00000000-0000-0000-0000-000000000001", "lease_token": "00000000-0000-0000-0000-000000000002",
        "prior": asdict(prior()), "observations": [asdict(observation("reference"))],
        "histories": [asdict(history(-2, "left")), asdict(history(2, "right"))],
        "history_policy": asdict(reduction()), "policy": asdict(policy()),
    })
    manifest = request.model_dump(mode="json")
    evidence = []
    for source in manifest["histories"]:
        original = source["observation"]
        coordinate, coefficients = source.pop("coordinate"), source.pop("coefficients")
        source["sample_count"] = len(coordinate)
        payload = {"force_history": {"t": coordinate, "cl": [row[0] for row in coefficients],
                                     "cd": [row[1] for row in coefficients], "cm": [row[2] for row in coefficients]}}
        payload.update(dict(zip(("cl", "cd", "cm"), original["coefficients"])))
        source["artifact_sha256"] = identity(payload["force_history"])
        evidence.append({"attemptId": original["attempt_id"], "resultId": original["result_id"],
                         "jobId": "job-" + original["attempt_id"], "lineageId": original["lineage_id"], "alpha": original["alpha"],
                         "stage": 2, "classification": {"state": "rejected"}, "payload": payload, "signature": "b" * 64})
    original = manifest["observations"][0]
    evidence.append({"attemptId": original["attempt_id"], "resultId": original["result_id"],
                     "jobId": "job-reference", "lineageId": original["lineage_id"], "alpha": original["alpha"], "stage": 2,
                     "classification": {"state": "accepted"}, "payload": dict(zip(("cl", "cd", "cm"), original["coefficients"])),
                     "signature": "c" * 64})
    manifest["kind"] = "progressive-fit-replay-manifest-v1"
    source = {"kind": "retained-polar-holdout-source-v1", "physical": {"airfoilId": "synthetic-fixture", "geometry": [], "flow": {}},
              "model": {"id": "synthetic-fixture", "request": manifest, "response": calculate_progressive_polar(request)}, "evidence": evidence}
    path = tmp_path / "source.json"
    path.write_text(json.dumps(source))
    return path, source


def over_budget_steady_source(tmp_path):
    count = 2000
    offset = 1733
    histories = []
    evidence = []
    for index in range(17):
        raw = {
            "iterations": list(range(count)),
            "cl": [0.6 + 0.001 * ((sample + index) % 17) for sample in range(count)],
            "cd": [0.015 + 0.00001 * ((sample + index) % 11) for sample in range(count)],
            "cm": [-0.03 for _ in range(count)],
            "window": {"start_iter": offset, "end_iter": count - 1},
        }
        source_observation = observation(f"steady-{index}", alpha=0)
        observation_payload = asdict(source_observation)
        coefficients = list(map(list, zip(raw["cl"], raw["cd"], raw["cm"])))
        histories.append({
            "observation": observation_payload,
            "artifact_sha256": identity(raw),
            "coordinate_kind": "iteration",
            "informative_start": offset,
            "correlation_time": None,
            "correlation_evidence_id": None,
            "sample_count": count,
            "sample_offset": offset,
            "coordinate": raw["iterations"][offset:],
            "coefficients": coefficients[offset:],
        })
        payload = {"steady_history": raw, "cl": 0.6, "cd": 0.015, "cm": -0.03}
        evidence.append({
            "attemptId": source_observation.attempt_id,
            "resultId": source_observation.result_id,
            "jobId": f"job-steady-{index}",
            "lineageId": source_observation.lineage_id,
            "alpha": source_observation.alpha,
            "stage": 2,
            "classification": {"state": "rejected"},
            "payload": payload,
            "signature": identity(payload),
        })
    request = ProgressivePolarRequest.model_validate({
        "epoch_id": "00000000-0000-0000-0000-000000000001",
        "lease_token": "00000000-0000-0000-0000-000000000002",
        "prior": asdict(prior()),
        "observations": [],
        "histories": [
            {name: value for name, value in history.items()
             if name not in {"sample_count", "sample_offset"}}
            for history in histories
        ],
        "history_policy": asdict(reduction()),
        "policy": asdict(policy()),
    })
    manifest = request.model_dump(mode="json")
    manifest["histories"] = [
        {name: value for name, value in history.items()
         if name not in {"coordinate", "coefficients"}}
        for history in histories
    ]
    source = {
        "kind": "retained-polar-holdout-source-v1",
        "physical": {"airfoilId": "synthetic-over-budget", "geometry": [], "flow": {}},
        "model": {"id": "synthetic-over-budget", "request": {**manifest, "kind": "progressive-fit-replay-manifest-v1"},
                  "response": calculate_progressive_polar(request)},
        "evidence": evidence,
    }
    path = tmp_path / "over-budget-source.json"
    path.write_text(json.dumps(source))
    return path, source


def test_replays_exact_joint_histories_and_withholds_reference_before_measurement(tmp_path):
    path, _ = fixture_source(tmp_path)
    source = json.loads(path.read_text())
    assert all("sample_offset" not in history for history in source["model"]["request"]["histories"])
    report = measure_source(path, hashlib.sha256(path.read_bytes()).hexdigest())
    assert report["stored_fit_reproduced"] is True and report["history_count"] == 2
    assert report["calibration_status"] == "unvalidated" and report["validation_id"] is None
    variants = report["held_out"][0]["variants"]
    assert variants["prior_only"]["cases"][0]["evidence"]["contributors"] == []
    assert len(variants["remaining_evidence"]["cases"][0]["evidence"]["contributors"]) == 6
    assert all(row["attempt_id"] != "attempt-reference" for row in variants["remaining_evidence"]["cases"][0]["evidence"]["contributors"])


def test_replays_canonical_over_budget_steady_suffix_and_rejects_tampering(tmp_path):
    path, source = over_budget_steady_source(tmp_path)
    report = measure_source(path, hashlib.sha256(path.read_bytes()).hexdigest())
    assert report["stored_fit_reproduced"] is True and report["history_count"] == 17
    assert all(history["sample_offset"] == 1733 for history in source["model"]["request"]["histories"])

    source["model"]["request"]["histories"][0]["sample_offset"] = 1732
    path.write_text(json.dumps(source))
    with pytest.raises(ValueError, match="offset"):
        replay_source(path, hashlib.sha256(path.read_bytes()).hexdigest())

    path, source = over_budget_steady_source(tmp_path)
    source["evidence"][0]["payload"]["steady_history"]["cl"][-1] += 0.01
    path.write_text(json.dumps(source))
    with pytest.raises(ValueError, match="immutable source"):
        replay_source(path, hashlib.sha256(path.read_bytes()).hexdigest())

    path, source = over_budget_steady_source(tmp_path)
    source["evidence"][0]["payload"]["steady_history"]["window"]["start_iter"] = 1900
    path.write_text(json.dumps(source))
    with pytest.raises(ValueError, match="immutable source"):
        replay_source(path, hashlib.sha256(path.read_bytes()).hexdigest())


@pytest.mark.parametrize("change", ["checksum", "sample-count", "history", "point", "identity", "stage", "response"])
def test_changed_source_or_mapping_cannot_claim_a_real_replay(tmp_path, change):
    path, source = fixture_source(tmp_path)
    original = hashlib.sha256(path.read_bytes()).hexdigest()
    if change == "checksum":
        path.write_bytes(path.read_bytes() + b"\n")
    elif change == "sample-count":
        source["model"]["request"]["histories"][0]["sample_count"] += 1
    elif change == "history":
        source["evidence"][0]["payload"]["force_history"]["cl"][-1] += 1
    elif change == "point":
        source["evidence"][-1]["payload"]["cl"] += 1
    elif change == "identity":
        source["evidence"][0]["lineageId"] = "foreign"
    elif change == "stage":
        source["evidence"][0]["stage"] = 9
    else:
        source["model"]["response"]["estimate"]["curves"]["composite"]["coefficients"][0][0] += 1
    if change != "checksum":
        path.write_text(json.dumps(source))
        original = hashlib.sha256(path.read_bytes()).hexdigest()
    with pytest.raises(ValueError):
        replay_source(path, original)


def test_shared_job_evidence_is_withheld_and_missing_accepted_reference_stays_missing(tmp_path):
    path, source = fixture_source(tmp_path)
    for record in source["evidence"]:
        record["jobId"] = "job-reference"
    path.write_text(json.dumps(source))
    report = measure_source(path, hashlib.sha256(path.read_bytes()).hexdigest())
    assert report["held_out"][0]["variants"]["remaining_evidence"]["cases"][0]["evidence"]["contributors"] == []
    source["evidence"][-1]["classification"]["state"] = "rejected"
    path.write_text(json.dumps(source))
    report = measure_source(path, hashlib.sha256(path.read_bytes()).hexdigest())
    assert report["held_out"] == [] and report["stored_fit_reproduced"] is True
