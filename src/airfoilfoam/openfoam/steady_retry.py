"""Keep a rejected steady pass out of a subsequent cold solve's workspace."""
from __future__ import annotations

import hashlib
import base64
import json
import os
from pathlib import Path
from pathlib import PurePosixPath
import re
import shutil
import stat
from uuid import uuid4

from ..evidence_runtime import create_local_evidence_archive
from ..evidence_store import EvidenceIntegrityError, verify_local_archive_manifest_members
from .runner import InfrastructureError


STEADY_RETRY_EVIDENCE_DIR = "steady_retry_evidence"
_OUTPUT_NAMES = {"system", "postProcessing", "VTK", "_seed_stage"}
_DIAGNOSTIC_NAMES = {
    "divergence_condemned.json", "march_budget.json", "march_stopped.json",
    "material-domain-diagnostic.json", "acoustic-startup.json", "pressure-initialization.json",
}
_PAYLOAD_NAMES = {
    "evidence_manifest.json": "failed-pass.manifest.json",
    "engine_evidence.tar.zst": "failed-pass.archive.tar.zst",
    "custody.json": "failed-pass.custody.json",
}


def _json_bytes(value) -> bytes:
    return (json.dumps(value, sort_keys=True) + "\n").encode("utf-8")


def _open_regular(path: Path):
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    if not stat.S_ISREG(os.fstat(descriptor).st_mode):
        os.close(descriptor)
        raise EvidenceIntegrityError(f"not a regular diagnostic file: {path}")
    return os.fdopen(descriptor, "rb")


def _read_regular(path: Path) -> bytes:
    with _open_regular(path) as source:
        return source.read()


def _bytes_record(value: bytes) -> dict:
    return {"byteSize": len(value), "sha256": hashlib.sha256(value).hexdigest()}


def _atomic_json(path: Path, value) -> None:
    stage = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    with stage.open("xb") as stream:
        stream.write(_json_bytes(value))
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(stage, path)
    descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _file_record(path: Path) -> dict:
    digest = hashlib.sha256()
    with _open_regular(path) as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
        size = os.fstat(source.fileno()).st_size
    return {"byteSize": size, "sha256": digest.hexdigest()}


def _walk(directory: Path):
    """List physical objects only; even directory links are never traversed."""
    if not stat.S_ISDIR(directory.lstat().st_mode):
        raise EvidenceIntegrityError(f"not a plain diagnostic directory: {directory}")
    for path in sorted(directory.iterdir()):
        mode = path.lstat().st_mode
        yield path, mode
        if stat.S_ISDIR(mode):
            yield from _walk(path)


def _inventory(directory: Path) -> dict:
    inventory = {"files": {}, "links": {}, "dirs": []}
    for path, mode in _walk(directory):
        relative = path.relative_to(directory).as_posix()
        if stat.S_ISLNK(mode):
            target = os.readlink(os.fsencode(path))
            inventory["links"][relative] = base64.b64encode(target).decode("ascii")
        elif stat.S_ISREG(mode):
            inventory["files"][relative] = _file_record(path)
        elif stat.S_ISDIR(mode):
            inventory["dirs"].append(relative)
        else:
            raise EvidenceIntegrityError(f"unsupported diagnostic object: {path}")
    inventory["dirs"].sort()
    return inventory


def _relative(value: str) -> Path:
    path = PurePosixPath(value)
    if path.is_absolute() or not path.parts or any(part in {".", ".."} for part in path.parts):
        raise EvidenceIntegrityError("invalid diagnostic custody path")
    return Path(*path.parts)


def _plain_parents(directory: Path, relative: Path) -> Path:
    current = directory
    for part in relative.parts[:-1]:
        current = current / part
        if not stat.S_ISDIR(current.lstat().st_mode):
            raise EvidenceIntegrityError("redirected diagnostic parent directory")
    return directory / relative


def _archive_identity(record) -> dict:
    return {
        "sha256": record.stored_sha256, "byteSize": record.stored_size,
        "tarSha256": record.tar_sha256, "tarByteSize": record.tar_size,
        "zstdLevel": record.zstd_level,
    }


def _verify_archive(path: Path, manifest: bytes, level: int):
    if not stat.S_ISREG(path.lstat().st_mode):
        raise EvidenceIntegrityError("diagnostic archive is not a regular file")
    return verify_local_archive_manifest_members(path, expected_manifest=manifest, level=level)[0]


def _expected_inventory(manifest_bytes: bytes, custody_bytes: bytes, layout_bytes: bytes) -> dict:
    manifest = json.loads(manifest_bytes)
    custody = json.loads(custody_bytes)
    files = {}
    for entry in manifest["files"]:
        name = _relative(entry["path"]).as_posix()
        if name in files:
            raise EvidenceIntegrityError("duplicate failed-pass manifest member")
        files[name] = {key: entry[key] for key in ("byteSize", "sha256")}
    if files.get("layout.json") != _bytes_record(layout_bytes):
        raise EvidenceIntegrityError("failed-pass layout differs from its manifest")
    if set(custody["files"]) != {"evidence_manifest.json", "engine_evidence.tar.zst"}:
        raise EvidenceIntegrityError("incomplete failed-pass custody inventory")
    if custody["files"]["evidence_manifest.json"] != _bytes_record(manifest_bytes):
        raise EvidenceIntegrityError("failed-pass manifest changed after sealing")
    if any(custody.get(key) != value for key, value in manifest["failedPass"].items()):
        raise EvidenceIntegrityError("failed-pass custody identity changed")
    files.update(custody["files"])
    files["custody.json"] = _bytes_record(custody_bytes)
    layout = json.loads(layout_bytes)
    if custody.get("layoutBase64") != base64.b64encode(layout_bytes).decode("ascii"):
        raise EvidenceIntegrityError("failed-pass link topology changed")
    links = {item["heldPath"]: item["targetBase64"] for item in layout["links"]}
    dirs = set(layout["directories"])
    if links:
        dirs.add("link_objects")
    for name in (*files, *links, *dirs):
        _relative(name)
    if custody.get("sourceDisposition") == "archive-only":
        files = {name: record for name, record in files.items() if name in {*_PAYLOAD_NAMES, "layout.json"}}
        links, dirs = {}, set()
    return {"files": files, "links": links, "dirs": sorted(dirs)}


def _match_inventory(actual: dict, expected: dict, *, partial: bool = False) -> None:
    for kind in ("files", "links"):
        if (not partial and set(actual[kind]) != set(expected[kind])) or any(
            expected[kind].get(name) != record for name, record in actual[kind].items()
        ):
            raise EvidenceIntegrityError("failed-pass loose bytes differ from the complete manifest")
    if (not partial and actual["dirs"] != expected["dirs"]) or not set(actual["dirs"]) <= set(expected["dirs"]):
        raise EvidenceIntegrityError("failed-pass loose directories differ from the complete manifest")


def _snapshot_proof(evidence: Path, level: int) -> tuple[dict, bytes]:
    manifest = _read_regular(evidence / "evidence_manifest.json")
    custody = _read_regular(evidence / "custody.json")
    layout = _read_regular(evidence / "layout.json")
    expected = _expected_inventory(manifest, custody, layout)
    record = _verify_archive(evidence / "engine_evidence.tar.zst", manifest, level)
    if expected["files"]["engine_evidence.tar.zst"] != {
        "sha256": record.stored_sha256, "byteSize": record.stored_size,
    }:
        raise EvidenceIntegrityError("failed-pass archive changed after sealing")
    _match_inventory(_inventory(evidence), expected)
    return expected, layout


def _is_solver_state(path: Path) -> bool:
    if path.name in _OUTPUT_NAMES | _DIAGNOSTIC_NAMES:
        return True
    if path.name.startswith("log"):
        # Earlier angles already own these logs; do not relocate their receipts.
        return re.fullmatch(r"log\.a\d+", path.name) is None
    if stat.S_ISDIR(path.lstat().st_mode) or path.is_symlink():
        if re.fullmatch(r"processors?\d+(?:_\d+-\d+)?", path.name):
            return True
        try:
            float(path.name)
            return True
        except ValueError:
            pass
    return False


def require_steady_retry_custody(directory: Path) -> None:
    """An interrupted preservation must block subsequent workspace reuse too."""
    root = Path(directory) / STEADY_RETRY_EVIDENCE_DIR
    if not root.exists() and not root.is_symlink():
        return
    recover_steady_retry_transfers(Path(directory))
    if not root.exists():
        return
    for evidence in root.iterdir():
        if not stat.S_ISDIR(evidence.lstat().st_mode) or re.fullmatch(r"[0-9a-f]{32}", evidence.name) is None:
            raise InfrastructureError("steady workspace reuse refused: unexpected failed-pass custody object")
        try:
            custody = json.loads(_read_regular(evidence / "custody.json"))
            if (custody["kind"] != "failed-steady-pass" or custody["accepted"] is not False
                    or not custody["files"]):
                raise ValueError("invalid failed-pass receipt")
        except (OSError, ValueError, KeyError, TypeError, EvidenceIntegrityError) as error:
            raise InfrastructureError(
                f"steady workspace reuse refused: failed-pass custody is incomplete in {evidence}"
            ) from error


def preserve_failed_steady_pass(directory, result, *, spec, settings, retry_trigger=None) -> Path:
    """Move mutable output, then authenticate its archive before any cold retry.

    The resolved shared mesh stays in place. All numeric times (including zero),
    decomposed fields, function output, logs and executed dictionaries belong to
    this diagnostic pass. Failure leaves those bytes retained and forbids retry;
    a partial preservation is never treated as complete evidence.
    """
    directory = Path(directory)
    require_steady_retry_custody(directory)
    evidence = directory / STEADY_RETRY_EVIDENCE_DIR / uuid4().hex
    raw = evidence / "openfoam"
    raw.mkdir(parents=True, exist_ok=False)
    try:
        sources = [path for path in directory.iterdir() if _is_solver_state(path)]
        constant = directory / "constant"
        if constant.is_symlink():
            raise EvidenceIntegrityError("cannot preserve a linked constant directory without following it")
        if constant.is_dir():
            sources.extend(path for path in constant.iterdir() if path.name != "polyMesh")
        for source in sorted(sources):
            destination = raw / source.relative_to(directory)
            destination.parent.mkdir(parents=True, exist_ok=True)
            os.replace(source, destination)

        # Preserve link objects and their exact text, never their referents.
        # Storage archives accept regular members only, so links have a lossless
        # metadata representation; physical originals stay until outer custody.
        layout = {"links": [], "directories": ["openfoam"]}
        for path, mode in list(_walk(raw)):
            relative = path.relative_to(evidence).as_posix()
            if stat.S_ISLNK(mode):
                held = evidence / "link_objects" / str(len(layout["links"]))
                held.parent.mkdir(exist_ok=True)
                target = os.readlink(os.fsencode(path))
                os.replace(path, held)
                layout["links"].append({
                    "path": relative, "heldPath": held.relative_to(evidence).as_posix(),
                    "targetBase64": base64.b64encode(target).decode("ascii"),
                })
            elif stat.S_ISDIR(mode):
                layout["directories"].append(relative)
            elif stat.S_ISREG(mode) and path.lstat().st_nlink > 1:
                detached = path.with_name(f".{path.name}.{uuid4().hex}")
                with _open_regular(path) as source, detached.open("xb") as destination:
                    shutil.copyfileobj(source, destination)
                os.chmod(detached, stat.S_IMODE(mode))
                os.replace(detached, path)
            elif not stat.S_ISREG(mode):
                raise EvidenceIntegrityError("unsupported failed-pass object")
        layout["directories"].sort()
        (evidence / "layout.json").write_bytes(_json_bytes(layout))

        (evidence / "log.solver").write_bytes(result.stdout.encode("utf-8"))
        trigger = retry_trigger if retry_trigger is not None else result
        failure = {
            "schemaVersion": 1, "kind": "failed-steady-pass", "accepted": False,
            "spec": spec.model_dump(mode="json"),
            "command": result.command, "returnCode": result.returncode, "timedOut": result.timed_out,
            "retryTriggerReturnCode": trigger.returncode, "retryTriggerTimedOut": trigger.timed_out,
        }
        (evidence / "failure.json").write_bytes(_json_bytes(failure))
        inventory = _inventory(evidence)
        entries = [
            {"path": name, "role": "quality_evidence", **record}
            for name, record in sorted(inventory["files"].items())
        ]
        manifest_path = evidence / "evidence_manifest.json"
        manifest_path.write_bytes(_json_bytes({
            "schemaVersion": 2, "failedPass": failure, "files": entries, "bundleExcludes": ["link_objects"],
        }))
        publication = create_local_evidence_archive(evidence, settings, exclude_names=("link_objects",))
        verified = _verify_archive(publication.archive_path, _read_regular(manifest_path), settings.evidence_zstd_level)
        if verified != publication.archive:
            raise InfrastructureError("steady retry archive changed during custody verification")
        # Published last: only this receipt permits the caller to rebuild.
        custody = {
            **failure,
            "layoutBase64": base64.b64encode(_json_bytes(layout)).decode("ascii"),
            "files": {
                path.name: _file_record(path)
                for path in (manifest_path, publication.archive_path)
            },
        }
        _atomic_json(evidence / "custody.json", custody)
        _snapshot_proof(evidence, settings.evidence_zstd_level)
        return evidence
    except Exception as error:
        raise InfrastructureError(
            f"steady cold retry refused: failed-pass custody is incomplete in {evidence}: {error}"
        ) from error


def restage_published_steady_retry_evidence(directory: Path, evidence_dir: Path, level: int) -> None:
    """Keep already-published diagnostics when finalization itself is retried.

    Only compressed, authenticated payloads are staged again; no failed case
    is extracted or copied. The old outer archive stays intact until this
    independent custody is complete.
    """
    payload_root = evidence_dir / "openfoam" / STEADY_RETRY_EVIDENCE_DIR
    if not payload_root.exists() and not payload_root.is_symlink():
        return
    if not stat.S_ISDIR(payload_root.lstat().st_mode):
        raise EvidenceIntegrityError("redirected diagnostic payload directory")
    for payload in sorted(payload_root.iterdir()):
        if not stat.S_ISDIR(payload.lstat().st_mode) or re.fullmatch(r"[0-9a-f]{32}", payload.name) is None:
            raise EvidenceIntegrityError("unexpected diagnostic payload directory")
        retained = directory / STEADY_RETRY_EVIDENCE_DIR / payload.name
        if retained.exists():
            # An earlier failed packaging pass still has complete loose custody.
            inventory, _ = _snapshot_proof(retained, level)
            for path, mode in _walk(payload):
                names = {diagnostic: original for original, diagnostic in _PAYLOAD_NAMES.items()}
                if not stat.S_ISREG(mode) or path.parent != payload or path.name not in names:
                    raise EvidenceIntegrityError("unexpected bytes in a diagnostic copy")
                if _file_record(path) != inventory["files"][names[path.name]]:
                    raise EvidenceIntegrityError("diagnostic copy differs from retained custody")
            continue
        manifest_bytes = _read_regular(evidence_dir / "evidence_manifest.json")
        outer = _verify_archive(evidence_dir / "engine_evidence.tar.zst", manifest_bytes, level)
        custody_bytes = _read_regular(payload / _PAYLOAD_NAMES["custody.json"])
        custody = json.loads(custody_bytes)
        transfer = {"id": payload.name, "layoutBase64": custody["layoutBase64"], "payloads": {
            name: {"path": (payload / diagnostic).relative_to(evidence_dir).as_posix(),
                   **_file_record(payload / diagnostic)} for name, diagnostic in _PAYLOAD_NAMES.items()
        }}
        receipt = {"evidenceBase": evidence_dir.relative_to(directory).as_posix(),
                   "archive": _archive_identity(outer), "manifest": _bytes_record(manifest_bytes),
                   "transfers": [transfer]}
        _transfer_proofs(directory, receipt)
        retained.mkdir(parents=True, exist_ok=False)
        for name, diagnostic in _PAYLOAD_NAMES.items():
            if name == "custody.json":
                continue
            with _open_regular(payload / diagnostic) as source, (retained / name).open("xb") as output:
                shutil.copyfileobj(source, output)
        (retained / "layout.json").write_bytes(base64.b64decode(custody["layoutBase64"], validate=True))
        custody["sourceDisposition"] = "archive-only"
        _atomic_json(retained / "custody.json", custody)
        _snapshot_proof(retained, level)


def stage_steady_retry_evidence(directory: Path, evidence_dir: Path, spec, level: int) -> tuple[list, list]:
    """Copy only authenticated diagnostic payloads into the true evidence tree."""
    entries, transfers = [], []
    root = directory / STEADY_RETRY_EVIDENCE_DIR
    if not root.exists():
        return entries, transfers
    require_steady_retry_custody(directory)
    for retained in sorted(root.iterdir()) if root.exists() else []:
        if not stat.S_ISDIR(retained.lstat().st_mode):
            raise EvidenceIntegrityError("unexpected failed-pass staging object")
        custody = json.loads(_read_regular(retained / "custody.json"))
        if custody["spec"] != spec.model_dump(mode="json"):
            continue
        inventory, layout = _snapshot_proof(retained, level)
        target = evidence_dir / "openfoam" / STEADY_RETRY_EVIDENCE_DIR / retained.name
        target.mkdir(parents=True, exist_ok=False)
        payloads = {}
        for name, diagnostic_name in _PAYLOAD_NAMES.items():
            destination = target / diagnostic_name
            with _open_regular(retained / name) as source, destination.open("xb") as output:
                shutil.copyfileobj(source, output)
            record = _file_record(destination)
            if record != inventory["files"][name]:
                raise EvidenceIntegrityError("failed-pass payload changed during transfer")
            relative = destination.relative_to(evidence_dir).as_posix()
            entries.append({"path": relative, "role": "quality_evidence", **record})
            payloads[name] = {"path": relative, **record}
        transfers.append({"id": retained.name, "payloads": payloads,
                          "layoutBase64": base64.b64encode(layout).decode("ascii")})
    return entries, transfers


def _transfer_proofs(directory: Path, receipt: dict) -> list:
    base = directory / _relative(receipt["evidenceBase"])
    # Check every parent too: reading through a redirected evidence directory
    # must never authorize removal of the loose source.
    current = directory
    for part in _relative(receipt["evidenceBase"]).parts:
        current = current / part
        if not stat.S_ISDIR(current.lstat().st_mode):
            raise EvidenceIntegrityError("redirected outer evidence directory")
    manifest = _read_regular(base / "evidence_manifest.json")
    if _bytes_record(manifest) != receipt["manifest"]:
        raise EvidenceIntegrityError("outer retry custody manifest changed")
    record = _verify_archive(base / "engine_evidence.tar.zst", manifest, receipt["archive"]["zstdLevel"])
    if _archive_identity(record) != receipt["archive"]:
        raise EvidenceIntegrityError("outer retry custody archive changed")
    members = {item["path"]: {key: item[key] for key in ("byteSize", "sha256")}
               for item in json.loads(manifest)["files"]}
    proofs = []
    for transfer in receipt["transfers"]:
        if re.fullmatch(r"[0-9a-f]{32}", transfer["id"]) is None or set(transfer["payloads"]) != set(_PAYLOAD_NAMES):
            raise EvidenceIntegrityError("invalid failed-pass transfer identity")
        paths = {}
        for name, binding in transfer["payloads"].items():
            relative = _relative(binding["path"])
            expected = {key: binding[key] for key in ("byteSize", "sha256")}
            if relative != Path("openfoam") / STEADY_RETRY_EVIDENCE_DIR / transfer["id"] / _PAYLOAD_NAMES[name]:
                raise EvidenceIntegrityError("invalid failed-pass outer binding")
            path = _plain_parents(base, relative)
            if members.get(relative.as_posix()) != expected or _file_record(path) != expected:
                raise EvidenceIntegrityError("outer archive does not own every failed-pass payload")
            paths[name] = path
        inner_manifest = _read_regular(paths["evidence_manifest.json"])
        custody = _read_regular(paths["custody.json"])
        layout = base64.b64decode(transfer["layoutBase64"], validate=True)
        expected = _expected_inventory(inner_manifest, custody, layout)
        inner = _verify_archive(paths["engine_evidence.tar.zst"], inner_manifest, receipt["archive"]["zstdLevel"])
        if expected["files"]["engine_evidence.tar.zst"] != {"sha256": inner.stored_sha256, "byteSize": inner.stored_size}:
            raise EvidenceIntegrityError("outer payload differs from the sealed failed pass")
        proofs.append((directory / STEADY_RETRY_EVIDENCE_DIR / transfer["id"], expected))
    return proofs


def _remove_proven_snapshots(proofs: list, *, partial: bool) -> None:
    # Entire set is checked before the first unlink. After interruption only
    # already-authenticated missing members are tolerated, never extra bytes.
    inventories = []
    for source, expected in proofs:
        if not source.exists() and not source.is_symlink():
            if not partial:
                raise EvidenceIntegrityError("failed-pass source disappeared before transfer")
            continue
        actual = _inventory(source)
        _match_inventory(actual, expected, partial=partial)
        inventories.append((source, actual))
    for source, actual in inventories:
        for name in sorted((*actual["files"], *actual["links"])):
            (source / _relative(name)).unlink()
        for name in sorted(actual["dirs"], key=lambda value: (len(PurePosixPath(value).parts), value), reverse=True):
            (source / _relative(name)).rmdir()
        source.rmdir()


def recover_steady_retry_transfers(directory: Path) -> None:
    root = directory / STEADY_RETRY_EVIDENCE_DIR
    if not root.exists() and not root.is_symlink():
        return
    if not stat.S_ISDIR(root.lstat().st_mode):
        raise EvidenceIntegrityError("redirected failed-pass custody root")
    for journal in sorted(root.glob("transfer-*.json")):
        receipt = json.loads(_read_regular(journal))
        proofs = _transfer_proofs(directory, receipt)
        _remove_proven_snapshots(proofs, partial=True)
        journal.unlink()
    if not any(root.iterdir()):
        root.rmdir()


def complete_steady_retry_transfer(directory: Path, evidence_dir: Path, publication, manifest: bytes, transfers: list) -> None:
    """Hand custody to the authenticated outer archive before removing staging."""
    if not transfers:
        return
    receipt = {"schemaVersion": 1, "evidenceBase": evidence_dir.relative_to(directory).as_posix(),
               "archive": _archive_identity(publication.archive), "manifest": _bytes_record(manifest),
               "transfers": transfers}
    proofs = _transfer_proofs(directory, receipt)
    # Publish deletion authority only after complete loose manifests and both
    # archive layers authenticate; a crash before this point removes nothing.
    for source, expected in proofs:
        _match_inventory(_inventory(source), expected)
    journal = directory / STEADY_RETRY_EVIDENCE_DIR / f"transfer-{uuid4().hex}.json"
    _atomic_json(journal, receipt)
    _remove_proven_snapshots(proofs, partial=False)
    journal.unlink()
    root = directory / STEADY_RETRY_EVIDENCE_DIR
    if not any(root.iterdir()):
        root.rmdir()
