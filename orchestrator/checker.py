"""Validate and archive benchmark histories, then check them with Porcupine."""
import csv
from collections import defaultdict
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
from tempfile import NamedTemporaryFile
from uuid import uuid4


CHECKER = Path(__file__).resolve().parents[1] / "checker/build/porcupine-checker"
DEFAULT_SECONDS = 10
DEFAULT_MAX_OPERATIONS = 4096


def properties(path):
    return dict(line.split("=", 1) for line in path.read_text().splitlines() if "=" in line and not line.startswith("#"))


def read_history(directory):
    paths = sorted(directory.glob("client-*/results/region-*-client-*/operations.csv"))
    clients = list(directory.glob("client-*/client.json"))
    if not paths or len(paths) != len(clients):
        raise ValueError("Missing or duplicate regional client artifacts")
    for path in paths:
        root = path.parent
        metadata = properties(root / "run.properties")
        config = json.loads((root / "config.yaml").read_text())
        region = config["region"]
        client = f"{config['runId']}:{region}:{config['incarnation']}"
        epoch = int(metadata["startMonotonicNanos"])
        attempts = defaultdict(list)
        with (root / "attempts.csv").open(newline="") as stream:
            for row in csv.DictReader(stream):
                attempts[int(row["sequence"])].append(row)
        seen = set()
        with path.open(newline="") as stream:
            for row in csv.DictReader(stream):
                sequence = int(row["sequence"])
                events = attempts.pop(sequence, [])
                started = {int(a["attempt"]): a for a in events if a["status"] == "STARTED"}
                completed = [a for a in events if a["status"] != "STARTED"]
                completions = {int(a["attempt"]): a for a in completed}
                count = int(row["attempts"])
                if (sequence in seen or count != len(events) - len(completed)
                        or started.keys() != set(range(1, count + 1))
                        or len(completions) != len(completed) or not completions.keys() <= started.keys()
                        or any(a["sent_ns"] != started[i]["sent_ns"]
                               or int(a["completed_ns"]) < int(a["sent_ns"]) for i, a in completions.items())):
                    raise ValueError(f"Incomplete or duplicated evidence for {client}/{sequence}")
                seen.add(sequence)
                first = int(row["first_send_ns"]) if row["first_send_ns"] else None
                if (first is None) != (not started) or (started and first != int(started[1]["sent_ns"])):
                    raise ValueError(f"Incorrect first send time for {client}/{sequence}")
                success = [a for a in completed if a["status"] == "OK"]
                if len(success) > 1 or (success and len(completed) != count):
                    raise ValueError(f"Inconsistent successful attempt evidence for {client}/{sequence}")
                end = int(row["terminal_ns"])
                output = row["output_value_id"]
                outcome = row["outcome"]
                if outcome == "SUCCESS":
                    if (len(success) != 1 or success[0]["late"] != "false"
                            or int(success[0]["completed_ns"]) != end
                            or success[0]["output_value_id"] != output):
                        raise ValueError(f"Missing successful attempt for {client}/{sequence}")
                elif success and (outcome != "INDETERMINATE" or success[0]["late"] != "true"):
                    raise ValueError(f"Unexpected successful attempt for {client}/{sequence}")
                if outcome == "DEFINITE_FAILURE" and (
                        not completed or len(completed) != count
                        or any(a["status"] not in ("ABORTED", "RESOURCE_EXHAUSTED", "INVALID_ARGUMENT")
                               or a["late"] != "false" or int(a["completed_ns"]) > end for a in completed)):
                    raise ValueError(f"Definite failure lacks definitive attempt responses for {client}/{sequence}")
                if success:
                    # A received late result is still an observed response for correctness.
                    end, output = int(success[0]["completed_ns"]), success[0]["output_value_id"]
                elif outcome == "DEFINITE_FAILURE":
                    end = max(int(a["completed_ns"]) for a in completed)
                if first is not None and end < first:
                    raise ValueError(f"Response precedes invocation for {client}/{sequence}")
                if outcome not in ("SUCCESS", "INDETERMINATE", "DEFINITE_FAILURE", "CLIENT_CAPACITY",
                                   "EXPIRED_BEFORE_SEND"):
                    raise ValueError(f"Unknown client outcome: {outcome}")
                yield {"client": client, "region": region, "sequence": sequence, "key": row["key"],
                       "operation": row["operation"], "inputValueId": row["input_value_id"] or None,
                       "outputValueId": output or None, "outcome": outcome,
                       "invocationNs": None if first is None else epoch + first,
                       "responseNs": epoch + end if success or outcome == "DEFINITE_FAILURE" else None,
                       "localTerminalNs": epoch + int(row["terminal_ns"]), "attempts": events,
                       "epochMonotonicNs": epoch, "scheduledNs": int(row["scheduled_ns"])}
        if attempts or seen != set(range(len(seen))):
            raise ValueError(f"Incomplete sequence for {client}")


def check_records(records, *, seconds=DEFAULT_SECONDS, max_operations=DEFAULT_MAX_OPERATIONS):
    fields = ("client", "sequence", "key", "operation", "outcome", "inputValueId", "outputValueId",
              "invocationNs", "responseNs")
    if not CHECKER.is_file():
        raise RuntimeError("Checker binary missing. Build it with (cd checker && go build -o build/porcupine-checker .)")
    process = subprocess.run([CHECKER, "-timeout", f"{seconds}s", "-max-operations-per-key", str(max_operations)],
                             input=json.dumps([{field: row[field] for field in fields} for row in records]),
                             text=True, capture_output=True, timeout=seconds + 5)
    if process.returncode:
        raise RuntimeError(f"Checker process exited {process.returncode}: {process.stderr.strip()}")
    result = json.loads(process.stdout)
    if result.get("status") not in ("PASS", "FAIL", "UNKNOWN") or not result.get("engineVersion"):
        raise ValueError("Invalid Porcupine result")
    return {"engine": "porcupine", **result}


def checked_clock(directory, records):
    environment = json.loads((directory / "env.json").read_text())
    evidence = environment.get("clockBracketsNs", [])
    if len(evidence) < 2 or not all(samples and all(lo <= nano <= hi for lo, nano, hi in samples)
                                    for samples in evidence):
        return False
    # Verify the JVMs' common launch epoch, including when only the archive remains.
    if any(abs(row["epochMonotonicNs"] - environment["startMonoNs"]) > 5_000_000 for row in records):
        return False
    for path in directory.glob("client-*/results/region-*-client-*/run.properties"):
        client = properties(path)
        if int(client["startEpochMillis"]) != environment["startEpochMillis"]:
            return False
    return True


def read_archive(archive):
    process = subprocess.run(["zstd", "-q", "-d", "-c", "--", archive], text=True,
                             capture_output=True, check=True, timeout=30)
    return [json.loads(line) for line in process.stdout.splitlines()]


def archived_history(directory, archive):
    if archive.exists():
        return read_archive(archive)
    records = list(read_history(directory))
    with NamedTemporaryFile(dir=directory, suffix=".tmp", delete=False) as target:
        temporary = Path(target.name)
        try:
            subprocess.run(["zstd", "-q", "-c"], stdout=target, check=True, timeout=30,
                           input="".join(json.dumps(row, separators=(",", ":")) + "\n" for row in records).encode())
            try:
                archive.hardlink_to(temporary)
            except FileExistsError:
                return read_archive(archive)
        finally:
            temporary.unlink(missing_ok=True)
    return records


def record_verdict(directory, destination, result, *, recheck):
    if recheck:
        rechecks = directory / "correctness-rechecks"
        rechecks.mkdir(exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        destination = rechecks / f"{stamp}-{uuid4().hex}.json"
    with NamedTemporaryFile(dir=destination.parent, mode="w", suffix=".tmp", delete=False) as target:
        temporary = Path(target.name)
        try:
            json.dump(result, target, indent=2)
            target.write("\n")
            target.flush()
            destination.hardlink_to(temporary)
        finally:
            temporary.unlink(missing_ok=True)
    return {**result, "evidence": str(destination.relative_to(directory))}


def check_run(directory, *, enabled=True, recheck=False, seconds=DEFAULT_SECONDS,
              max_operations=DEFAULT_MAX_OPERATIONS):
    destination = directory / "correctness.json"
    if destination.exists() and not recheck:
        return json.loads(destination.read_text())
    result = {"status": "NOT_CHECKED"}
    if enabled:
        archive = directory / "history.jsonl.zst"
        evidence = {"engine": "porcupine", "checkedAtUtc": datetime.now(timezone.utc).isoformat(),
                    "limits": {"seconds": seconds, "maxOperationsPerKey": max_operations}}
        try:
            path = directory / "config.json"
            config = json.loads(path.read_text()) if path.is_file() else {}
            keys = config.get("config", {}).get("workload", {}).get("keys",
                       (config.get("wpaxos") or {}).get("keys", 100_000))
            evidence["keys"] = keys
            records = archived_history(directory, archive)
            digest = hashlib.sha256()
            with archive.open("rb") as history:
                for block in iter(lambda: history.read(1024 * 1024), b""):
                    digest.update(block)
            evidence["historySha256"] = digest.hexdigest()
            if not checked_clock(directory, records):
                raise ValueError("missing verified host clock mapping")
            if type(keys) is not int or not 1 <= keys <= 100_000 or any(
                    not row["key"].startswith("key-")
                    or not row["key"][4:].isascii() or not row["key"][4:].isdecimal()
                    or int(row["key"][4:]) >= keys for row in records):
                raise ValueError("History contains a key outside the configured keyspace")
            result = check_records(records, seconds=seconds, max_operations=max_operations)
        except (OSError, ValueError, TypeError, KeyError, RuntimeError, subprocess.SubprocessError) as failure:
            result = {"status": "UNKNOWN", "reason": str(failure)}
        result = {**evidence, **result}
    return record_verdict(directory, destination, result, recheck=recheck)
