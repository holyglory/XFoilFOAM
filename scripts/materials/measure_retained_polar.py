import argparse
from dataclasses import replace
import hashlib
import json
from pathlib import Path

import numpy as np

from airfoilfoam.api.predictions import ProgressivePolarRequest, calculate_progressive_polar
from airfoilfoam.postprocess.polar_validation import PolarReference, PolarValidationCase, evaluate_held_out_polars
from scripts.materials.validate_polar_uncertainty import reject_constant, unique_object, write_result

HISTORY_SAMPLE_LIMIT = 32768
MIN_RETAINED_HISTORY_SAMPLES = 4
HISTORY_OVERFLOW_ERROR = "Joint fit requires a larger bounded history reduction batch"


def identity(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def _full_history_samples(history, payload):
    physical = history["coordinate_kind"] == "physical_time"
    if history["coordinate_kind"] not in {"physical_time", "iteration"}:
        raise ValueError("Unknown retained history coordinate kind")
    raw = payload.get("force_history" if physical else "steady_history")
    if not isinstance(raw, dict):
        raise ValueError("Retained history has no exact stored coefficient samples")
    coordinate = raw.get("t" if physical else "iterations")
    channels = [raw.get(name) for name in ("cl", "cd", "cm")]
    if (not isinstance(coordinate, list) or len(coordinate) < MIN_RETAINED_HISTORY_SAMPLES
            or any(not isinstance(channel, list) or len(channel) != len(coordinate) for channel in channels)
            or any(isinstance(value, bool) or not isinstance(value, (int, float)) or not np.isfinite(value)
                   for value in [*coordinate, *(value for channel in channels for value in channel)])):
        raise ValueError("Retained history has no exact stored coefficient samples")
    if any(right <= left for left, right in zip(coordinate, coordinate[1:])):
        raise ValueError("Retained history coordinates are not ordered exact samples")
    if history["artifact_sha256"] != identity(raw):
        raise ValueError("Retained history differs from its full immutable source")
    window_start = None
    if not physical:
        window = raw.get("window")
        if (not isinstance(window, dict) or isinstance(window.get("start_iter"), bool)
                or not isinstance(window.get("start_iter"), (int, float))
                or isinstance(window.get("end_iter"), bool)
                or not isinstance(window.get("end_iter"), (int, float))):
            raise ValueError("Retained steady history window is invalid")
        window_start = window["start_iter"]
        window_end = window["end_iter"]
        if (not np.isfinite(window_start) or not np.isfinite(window_end)
                or window_end < window_start or window_start < coordinate[0]
                or window_end > coordinate[-1] or history["informative_start"] != window_start):
            raise ValueError("Retained steady history window differs from its immutable payload")
    coefficients = [list(row) for row in zip(*channels)]
    return raw, coordinate, coefficients, window_start


def _derive_wire_histories(histories, evidence):
    full = []
    for history in histories:
        record = evidence[history["observation"]["attempt_id"]]
        raw, coordinate, coefficients, window_start = _full_history_samples(history, record["payload"])
        if (isinstance(history.get("sample_count"), bool)
                or not isinstance(history.get("sample_count"), int)
                or history["sample_count"] != len(coordinate)):
            raise ValueError("Retained history differs from its declared sample grid")
        full.append((history, raw, coordinate, coefficients, window_start))
    total = sum(len(item[2]) for item in full)
    over_budget = total > HISTORY_SAMPLE_LIMIT
    wire = []
    for history, _raw, coordinate, coefficients, window_start in full:
        requested = history.get("sample_offset")
        if requested is not None and (isinstance(requested, bool) or not isinstance(requested, int) or requested < 0):
            raise ValueError("Invalid retained history sample offset")
        offset = 0
        if over_budget and history["coordinate_kind"] == "iteration":
            last_at_or_before_start = max(
                index for index, value in enumerate(coordinate) if value <= window_start
            )
            offset = min(last_at_or_before_start, len(coordinate) - MIN_RETAINED_HISTORY_SAMPLES)
        canonical_offset = offset if offset else None
        if requested != canonical_offset:
            raise ValueError("Retained history sample offset is not canonical")
        if not over_budget and requested is not None:
            raise ValueError("Retained history sample offset is not permitted under budget")
        if over_budget and history["coordinate_kind"] == "physical_time" and requested is not None:
            raise ValueError("Retained history sample offset applies only to steady history")
        expected_coordinate = coordinate[offset:]
        expected_coefficients = coefficients[offset:]
        if (("coordinate" in history and history["coordinate"] != expected_coordinate)
                or ("coefficients" in history and history["coefficients"] != expected_coefficients)):
            raise ValueError("Retained history wire samples are not canonical")
        row = {name: value for name, value in history.items()
               if name not in {"sample_count", "sample_offset", "coordinate", "coefficients"}}
        row["coordinate"] = expected_coordinate
        row["coefficients"] = expected_coefficients
        if canonical_offset is not None:
            row["sample_offset"] = canonical_offset
        wire.append((row, len(coordinate)))
    if sum(len(row[0]["coordinate"]) for row in wire) > HISTORY_SAMPLE_LIMIT:
        raise ValueError(HISTORY_OVERFLOW_ERROR)
    return wire


def replay_source(path, expected_sha256):
    path = Path(path)
    if path.stat().st_size > 16 * 1024 * 1024:
        raise ValueError("Retained source exceeds the bounded input size")
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise ValueError("Retained source differs from its pinned checksum")
    source = json.loads(raw, object_pairs_hook=unique_object, parse_constant=reject_constant)
    if source.get("kind") != "retained-polar-holdout-source-v1":
        raise ValueError("Unknown retained source export")
    manifest = source["model"]["request"]
    if manifest.get("kind") != "progressive-fit-replay-manifest-v1":
        raise ValueError("Expected an exact stored fit replay manifest")
    evidence = {row["attemptId"]: row for row in source["evidence"]}
    if len(evidence) != len(source["evidence"]):
        raise ValueError("Retained evidence repeats an attempt")
    histories = []
    for row, _sample_count in _derive_wire_histories(manifest["histories"], evidence):
        histories.append({name: value for name, value in row.items() if name != "sample_offset"})
    request = ProgressivePolarRequest.model_validate({**{name: value for name, value in manifest.items() if name != "kind"},
                                                     "histories": histories})
    for observation in [*request.observations, *(history.observation for history in request.histories)]:
        record = evidence[observation.attempt_id]
        if (record["stage"] not in (2, 3) or observation.result_id != record["resultId"] or observation.lineage_id != record["lineageId"]
                or observation.alpha != record["alpha"]
                or observation.method != ("openfoam_fast" if record["stage"] == 2 else "openfoam_precise")):
            raise ValueError("Retained source changes the exact observation identity")
        if observation.coefficients is not None and observation.coefficients != [record["payload"][name] for name in ("cl", "cd", "cm")]:
            raise ValueError("Retained point differs from its immutable coefficients")
    replayed = calculate_progressive_polar(request)
    stored = source["model"]["response"]
    if (replayed["request_signature"] != stored["request_signature"]
            or replayed["estimate"]["signature"] != stored["estimate"]["signature"]
            or identity(replayed["estimate"]["contributors"]) != identity(stored["estimate"]["contributors"])):
        raise ValueError("The retained source cannot reproduce its exact stored fit")
    for method, curve in stored["estimate"]["curves"].items():
        for channel in ("coefficients", "lower", "upper"):
            if not np.allclose(curve[channel], replayed["estimate"]["curves"][method][channel], rtol=1e-10, atol=1e-12):
                raise ValueError("Replayed coefficients or intervals differ from the stored curve")
    return source, request, replayed


def measure_source(path, expected_sha256):
    source, request, replayed = replay_source(path, expected_sha256)
    evidence = {row["attemptId"]: row for row in source["evidence"]}
    profile = identity({"airfoil": source["physical"]["airfoilId"], "geometry": source["physical"]["geometry"]})
    condition = identity({name: value for name, value in source["physical"].items() if name not in ("airfoilId", "geometry")})
    held_out = []
    for record in sorted(evidence.values(), key=lambda row: row["attemptId"]):
        if record["classification"]["state"] != "accepted":
            continue
        coefficients = [record["payload"][name] for name in ("cl", "cd", "cm")]
        reference = PolarReference(record["attemptId"], record["signature"], "accepted_cfd", request.prior.target_signature,
                                   request.prior.branch, [record["alpha"]], [coefficients], False,
                                   [record["attemptId"], record["resultId"], record["jobId"]], [record["lineageId"]])

        def separate(observation):
            original = evidence[observation.attempt_id]
            return original["jobId"] != record["jobId"] and original["lineageId"] != record["lineageId"]

        case = PolarValidationCase(record["attemptId"], profile, condition, request.prior,
                                   [row for row in request.observations if separate(row)], reference,
                                   [history for history in request.histories if separate(history.observation)], request.history_policy)
        variants = {}
        for name, variant in (("prior_only", replace(case, observations=[], histories=[], history_policy=None)), ("remaining_evidence", case)):
            variants[name] = evaluate_held_out_polars([variant], request.policy, fit_profiles=[], fit_conditions=[], split_axis="profile")
        held_out.append({"reference_attempt_id": record["attemptId"], "reference_alpha": record["alpha"], "variants": variants})
    return {"kind": "retained-polar-history-measurement-v1", "source_sha256": expected_sha256,
            "model_id": source["model"]["id"], "fit_signature": replayed["estimate"]["signature"],
            "stored_fit_reproduced": True, "history_count": len(request.histories),
            "history_kinds": sorted({history.coordinate_kind for history in request.histories}),
            "contributors": replayed["estimate"]["contributors"], "held_out": held_out,
            "calibration_status": "unvalidated", "validation_id": None, "production_policy_changed": False,
            "limitations": ["retrospective_diagnostic_not_untouched_policy_holdout", "accepted_CFD_is_not_experimental_truth",
                            "reference_numerical_and_measurement_error_unquantified", "shared_initialization_ancestry_not_proven_independent",
                            "sparse_current_fast_stage_not_fast_to_precise_or_profile_population_calibration"]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    result = measure_source(arguments.source, arguments.sha256)
    source_bytes = arguments.source.read_bytes()
    if hashlib.sha256(source_bytes).hexdigest() != arguments.sha256:
        raise ValueError("Retained source changed during measurement")
    arguments.output.parent.mkdir(parents=True, exist_ok=False)
    with (arguments.output.parent / "source.json").open("xb") as retained:
        retained.write(source_bytes)
    digest = write_result(arguments.output, result)
    print(json.dumps({"kind": result["kind"], "stored_fit_reproduced": result["stored_fit_reproduced"],
                      "history_count": result["history_count"], "held_out_references": len(result["held_out"]),
                      "output_sha256": digest, "calibration_status": result["calibration_status"]}))


if __name__ == "__main__":
    main()
