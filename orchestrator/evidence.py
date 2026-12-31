"""Export retained benchmark evidence without running benchmark components."""

import csv
from hashlib import sha256
from io import StringIO
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from zipfile import ZIP_DEFLATED, ZipFile

from orchestrator.session import manifest_path


BULK = {".git", ".gradle", "__pycache__", "build", "cache", "snapshots", "wal", "docker-layers"}
FORMATS = {".json", ".jsonl", ".csv", ".yaml", ".yml", ".properties", ".txt", ".log", ".out",
           ".err", ".parquet", ".svg", ".md"}
REPLICA_DATA = {"target-activity.json", "wpaxos-frontier.json", "wpaxos-catchup"}
MARKERS = {"READY", "ready", "started", "start-epoch-ms", "counter-schedule"}
STRUCTURED_LOGS = {
    "node-progress.json": (b" raft_progress ", b" paxos_progress ", b" wpaxos_progress "),
    "geo-transfers.json": (b" raft_transfer ",),
    "wpaxos-ownership.json": (b" wpaxos_ownership ",),
    "wpaxos-phase2.json": (b" wpaxos_phase2 ",),
}


def evidence_files(root, attempt_dirs=None):
    for directory, dirs, names in os.walk(root):
        directory = Path(directory)
        if (attempt_dirs is not None and directory.name.startswith("attempt-")
                and directory.parent.parent.name == "runs"):
            attempt_dirs.add(directory.relative_to(root))
        dirs[:] = sorted(name for name in dirs if name not in BULK and not (directory / name).is_symlink())
        if directory.name == "data":
            dirs[:] = [name for name in dirs if name in REPLICA_DATA]
            names = [name for name in names if name in REPLICA_DATA]
        for name in sorted(names):
            path = directory / name
            if (not path.is_symlink() and path.is_file()
                    and (path.suffix in FORMATS or name in MARKERS or name == "shape.sh"
                         or name.endswith((".jsonl.zst", ".jsonl.gz")))):
                yield path


def read_json(path, default):
    try:
        value = json.loads(path.read_text())
    except (FileNotFoundError, UnicodeError, json.JSONDecodeError):
        return default
    return value if isinstance(value, type(default)) else default


def read_object(path):
    return read_json(path, {})


def scoped_paths(paths, attempt_dirs, runs, calibrations):
    missing = []
    run_ids, calibration_ids = set(runs), set(calibrations)
    run_dirs = {p.parent for p in attempt_dirs}
    calibration_dirs = {part for path in paths for part in path.parents if part.parent.name == "calibration"}
    for kind, requested, directories in (("run", run_ids, run_dirs), ("calibration", calibration_ids, calibration_dirs)):
        unknown = requested - {p.name for p in directories}
        if unknown:
            raise ValueError(f"Unknown {kind} ID(s): {', '.join(sorted(unknown))}")

    pending = list(calibration_ids)
    while pending:
        identity = pending.pop()
        for directory in sorted(p for p in calibration_dirs if p.name == identity):
            rows_path = paths.get(directory / "measurements.json")
            if rows_path is not None:
                for row in read_json(rows_path, []):
                    if row.get("runId"):
                        run_ids.add(row["runId"])
                    if row.get("attempt"):
                        run_ids.add(Path(row["attempt"]).parent.name)
                    source = (row.get("reuse") or {}).get("originalIdentity")
                    if source and source not in calibration_ids:
                        calibration_ids.add(source)
                        pending.append(source)
            approval = read_object(paths[directory / "reuse.json"]) if directory / "reuse.json" in paths else {}
            source = approval.get("originalIdentity")
            if source and source not in calibration_ids:
                calibration_ids.add(source)
                pending.append(source)
            run_ids.update(Path(attempt).parent.name for attempt in approval.get("evidenceAttempts", []))

    if calibration_ids:
        for config, source in paths.items():
            if (config.name == "config.json" and config.parent.parent in run_dirs
                    and read_object(source).get("config", {}).get("calibration", {}).get("identity") in calibration_ids):
                run_ids.add(config.parent.parent.name)
    for kind, requested, directories in (("run", run_ids, run_dirs), ("calibration", calibration_ids, calibration_dirs)):
        missing.extend((kind, key, "Referenced evidence directory unavailable")
                       for key in sorted(requested - {p.name for p in directories}))

    selected = {p for p in run_dirs if p.name in run_ids} | {p for p in calibration_dirs if p.name in calibration_ids}
    chosen = {path for path in paths if selected.intersection(path.parents)}
    for path, source in paths.items():
        if path.suffix == ".json" and not any(
                p.name in {"runs", "calibration", "network-audits"} for p in path.parents):
            plan = read_object(source)
            if plan.get("kind") == "experiment-plan" and (run_ids.intersection(plan.get("runs", {}))
                    or any(calibration_ids.intersection(
                        set(group.get("rateSelection", {}).get("capacities", {}))
                        | group.get("rateSelection", {}).get("capacityBounds", {}).keys())
                           for group in plan.get("groups", []))):
                chosen.add(path)
    return chosen, missing, {p for p in attempt_dirs if p.parent.name in run_ids}


def csv_bytes(header, rows):
    stream = StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerow(header)
    writer.writerows(rows)
    return stream.getvalue().encode()


def session_paths(results, paths, attempt_dirs, identifiers, include_reused):
    chosen, requested, reused, missing = set(), set(), set(), []
    for identifier in dict.fromkeys(identifiers):
        manifest = manifest_path(results, identifier).relative_to(results)
        if manifest not in paths:
            raise ValueError(f"Unknown session ID: {identifier}")
        data = json.loads(paths[manifest].read_text())
        chosen.add(manifest)
        requested.update(Path(path) for path in data["attempts"])
        reused.update(Path(path) for path in data["reused"])
        calibrations = data["calibrations"]
        source_ids = {row["approval"] for row in data["reused"].values() if row.get("approval")}
        source_ids.update(row["reuse"]["originalIdentity"] for row in calibrations.values() if row.get("reuse"))
        source_ids.update(row["approval"]["originalIdentity"] for row in calibrations.values() if row.get("approval"))
        for key in calibrations.keys() | source_ids:
            folder = Path("calibration") / key
            record = calibrations.get(key, {})
            required = ["identity.json", "policy.json"]
            if record.get("tooling"):
                required.append(record["tooling"])
            for name in required:
                artifact = folder / name
                if artifact in paths:
                    chosen.add(artifact)
                else:
                    missing.append(("calibration", key, name))
            documents = ("capacity.json", "measurements.json", "reuse.json") if key in calibrations else ("capacity.json",)
            chosen.update(folder / name for name in documents if folder / name in paths)
        config = Path(data["config"])
        if config.is_relative_to(results) and config.relative_to(results) in paths:
            chosen.add(config.relative_to(results))
    if include_reused:
        requested.update(reused)
    for attempt in sorted((requested | reused) - attempt_dirs):
        missing.append(("attempt", str(attempt), "Referenced evidence directory unavailable"))
    requested.intersection_update(attempt_dirs)
    chosen.update(path for path in paths if requested.intersection(path.parents))
    return chosen, requested, reused & attempt_dirs, missing


def export(results, output, runs=(), calibrations=(), full_logs=False, *, sessions=(), include_reused=False):
    results = results.resolve()
    output = output.absolute()
    if not results.is_dir():
        raise ValueError(f"Results directory does not exist: {results}")

    # Keep archive paths relative to the supplied evidence root. Only follow the
    # conventional network-audits link used for sharing qualification across campaigns.
    attempt_dirs = set()
    paths = {path.relative_to(results): path for path in evidence_files(results, attempt_dirs)}
    audits = {}
    for folder in {results, *(results / p.parent for p in paths if p.parent != Path("."))}:
        network = folder / "network-audits"
        if network.is_symlink() and network.is_dir():
            for audit in network.resolve().glob("*/audit.json"):
                if not audit.parent.is_symlink() and not audit.is_symlink():
                    paths.update({network.relative_to(results) / audit.parent.name / path.relative_to(audit.parent): path
                                  for path in evidence_files(audit.parent)})
    for relative, path in paths.items():
        if relative.name == "audit.json" and "network-audits" in relative.parts:
            audits.setdefault(relative.parent.name, []).append(relative.parent)

    missing = []
    all_attempt_dirs = attempt_dirs
    reused = set()
    if runs or calibrations:
        chosen, missing, attempt_dirs = scoped_paths(paths, attempt_dirs, runs, calibrations)
    elif sessions:
        chosen, attempt_dirs = set(), set()
    else:
        chosen = set(paths)
    if sessions:
        additions, selected, reused, unavailable = session_paths(results, paths, all_attempt_dirs, sessions, include_reused)
        chosen.update(additions)
        attempt_dirs.update(selected)
        missing.extend(unavailable)
    for folder in sorted({p for path in chosen for p in path.parents if p.parent.name == "calibration"}):
        expected = ("reuse.json",) if folder / "reuse.json" in paths and folder / "capacity.json" not in paths else (
            "identity.json", "policy.json", "measurements.json", "capacity.json")
        for name in expected:
            if folder / name not in paths:
                missing.append(("calibration", str(folder), name))

    inventory = []
    attempt_logs = {}
    audit_dirs = set()
    attempts = sorted(attempt_dirs)
    for attempt in attempts:
        config = read_object(results / attempt / "config.json")
        effective = config.get("config", {})
        status_data = read_object(results / attempt / "status.json")
        status = status_data.get("status", "")
        env = read_object(results / attempt / "env.json")
        qualification = env.get("networkQualification") or {}
        audit = qualification.get("path")
        audit_matches = audits.get(Path(audit).parent.name, []) if audit else []
        if audit_matches:
            # Prefer the same campaign's path when roots share one qualification.
            local = attempt.parents[2] / "network-audits" / Path(audit).parent.name
            selected_audit = local if local in audit_matches else min(audit_matches)
            audit_dirs.add(selected_audit)
            if qualification.get("sha256") and sha256(paths[selected_audit / "audit.json"].read_bytes()).hexdigest() != qualification["sha256"]:
                missing.append(("attempt", str(attempt), f"WAN qualification digest differs: {audit}"))
        elif audit:
            missing.append(("attempt", str(attempt), f"Referenced WAN qualification unavailable: {audit}"))
        markers = tuple(marker for filename, values in STRUCTURED_LOGS.items()
                        if attempt / filename in paths for marker in values)
        filtered = (not full_logs and status == "COMPLETED" and status_data.get("correctness") != "FAIL"
                    and markers and attempt / "compose.log" in paths)
        if filtered:
            attempt_logs[attempt / "compose.log"] = markers
        fault = effective.get("fault") or {}
        image = config.get("image", effective.get("image", ""))
        inventory.append((str(attempt), attempt.parent.name, attempt.name,
                          effective.get("protocol", ""), effective.get("topology", ""),
                          json.dumps(effective.get("workload", {}), sort_keys=True), fault.get("kind", "none"),
                          status or "UNKNOWN", json.dumps(image, sort_keys=True),
                          effective.get("calibration", {}).get("identity", ""),
                          "filtered structured lines" if filtered else "as retained"))
        expected = ["config.json", "env.json", "status.json", "timings.json", "summary.json",
                    "timeseries.json", "node-progress.json", "compose.log"]
        if fault.get("kind") not in (None, "none"):
            expected.append("fault.json")
        if effective.get("checkHistory", True):
            expected.extend(("correctness.json", "history.jsonl.zst"))
        if effective.get("protocol") == "wpaxos":
            expected.append("wpaxos-ownership.json")
            if "phaseTwo" in config.get("wpaxos", {}):
                expected.append("wpaxos-phase2.json")
        if effective.get("protocol") == "raft-geolm":
            expected.append("geo-transfers.json")
        for name in expected:
            if attempt / name not in paths:
                missing.append(("attempt", str(attempt), name))
        regions = {member["region"] for member in config.get("members", []) if "region" in member}
        clients = sorted(p for p in (results / attempt).glob("client-*") if p.is_dir())
        for index in range(len(clients), len(regions)):
            missing.append(("attempt", str(attempt), f"Client evidence directory {index + 1} of {len(regions)}"))
        for client in clients:
            for name in ("client.json", "config.yaml", "operations.csv", "attempts.csv", "traffic.csv"):
                if not any(path.is_file() for path in client.rglob(name)):
                    missing.append(("attempt", str(attempt), f"{client.name}/{name}"))

    if audit_dirs:
        chosen.update(p for p in paths if audit_dirs.intersection(p.parents))
    if not full_logs:
        # Passing audits already contain the per-link statistical results.
        passing_audits = {directory for equivalents in audits.values() for directory in equivalents
                          if read_object(paths[directory / "audit.json"]).get("status") == "PASS"}
        chosen = {p for p in chosen
                  if not (p.name.startswith("ping-") and p.suffix == ".log" and p.parent in passing_audits)}
    if not chosen and not attempts:
        raise ValueError(f"No retained evidence found: {results}")

    generated = {
        "_export/attempt-inventory.csv": csv_bytes(
            ("path", "run_id", "attempt", "protocol", "topology", "workload", "fault", "status",
             "image", "calibration_identity", "compose_log"), inventory),
        "_export/missing-artifacts.csv": csv_bytes(("scope", "path_or_identity", "artifact"), sorted(set(missing))),
    }
    if sessions:
        generated["_export/excluded-historical-attempts.csv"] = csv_bytes(
            ("path", "reason"), ((str(attempt), "historical reuse reference") for attempt in sorted(reused - attempt_dirs)))
    # Publish atomically without replacing an earlier export.
    with NamedTemporaryFile(dir=output.parent) as temp:
        with ZipFile(temp, "w", ZIP_DEFLATED, compresslevel=3) as archive:
            checksums = []
            for name, content in generated.items():
                archive.writestr(name, content)
                checksums.append((name, sha256(content).hexdigest()))
            for path in sorted(chosen):
                name = path.as_posix()
                digest = sha256()
                with paths[path].open("rb") as source, archive.open(name, "w", force_zip64=True) as entry:
                    if path in attempt_logs:
                        blocks = (line for line in source if not any(marker in line for marker in attempt_logs[path]))
                    else:
                        blocks = iter(lambda: source.read(1024 * 1024), b"")
                    for block in blocks:
                        digest.update(block)
                        entry.write(block)
                checksums.append((name, digest.hexdigest()))
            archive.writestr("_export/SHA256SUMS", "".join(f"{digest}  {name}\n" for name, digest in sorted(checksums)))
        output.hardlink_to(temp.name)
    return len(attempts)
