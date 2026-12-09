"""Exact bounded linearizability checks for independent benchmark registers."""
import csv
from collections import defaultdict
from dataclasses import dataclass
import json
from pathlib import Path
import subprocess
import time


@dataclass(frozen=True)
class Operation:
    client: str
    sequence: int
    key: str
    start: int
    end: int | None
    write: bool
    value: str

    @property
    def identity(self):
        return f"{self.client}/{self.sequence}"


class SearchLimit(Exception):
    pass


def search_register(initial, operations, *, deadline_ns, max_states, max_operations):
    observed = {op.value for op in operations if not op.write and op.end is not None}
    # Unreturned reads can be dropped. A pending write is required only if an observed read
    # returned its unique value. Dropping every other pending write preserves all observations.
    ops = sorted((op for op in operations if op.end is not None or (op.write and op.value in observed)),
                 key=lambda op: (op.end is None, op.end, op.start))
    if len(ops) > max_operations:
        raise SearchLimit("per-register operation limit")
    if not ops:
        return True

    # An unplaced operation can be first iff it starts no later than the earliest unplaced return.
    # This encodes the interval real-time order, including pending writes with no return.
    starts = sorted(range(len(ops)), key=lambda index: ops[index].start)
    eligible = []
    cursor = mask = 0
    for op in ops:
        while cursor < len(starts) and (op.end is None or ops[starts[cursor]].start <= op.end):
            mask |= 1 << starts[cursor]
            cursor += 1
        eligible.append(mask)

    state = ((1 << len(ops)) - 1, initial)
    seen = {state}
    stack = [(state[0], state[1], eligible[0] & state[0])]
    while stack:
        if time.monotonic_ns() >= deadline_ns or len(seen) > max_states:
            raise SearchLimit("search time or state limit")
        remaining, value, choices = stack.pop()
        if not choices:
            continue
        take = choices & -choices
        if choices != take:
            stack.append((remaining, value, choices ^ take))
        op = ops[take.bit_length() - 1]
        if not op.write and value != op.value:
            continue
        rest = remaining ^ take
        if not rest:
            return True
        following = (rest, op.value if op.write else value)
        if following not in seen:
            seen.add(following)
            bound = (rest & -rest).bit_length() - 1
            stack.append((rest, following[1], eligible[bound] & rest))
    return False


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
                started = [a for a in events if a["status"] == "STARTED"]
                completed = [a for a in events if a["status"] != "STARTED"]
                count = int(row["attempts"])
                if (sequence in seen or len(started) != count
                        or {int(a["attempt"]) for a in started} != set(range(1, count + 1))
                        or len({a["attempt"] for a in completed}) != len(completed)
                        or any(a["attempt"] not in {s["attempt"] for s in started} for a in completed)):
                    raise ValueError(f"Incomplete or duplicated evidence for {client}/{sequence}")
                seen.add(sequence)
                first = int(row["first_send_ns"]) if row["first_send_ns"] else None
                if (first is None) != (not started) or (started and first != int(started[0]["sent_ns"])):
                    raise ValueError(f"Incorrect first send time for {client}/{sequence}")
                success = [a for a in completed if a["status"] == "OK"]
                if len(success) > 1:
                    raise ValueError(f"Multiple successful attempts for {client}/{sequence}")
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
                if success:
                    # A received late result is still an observed response for correctness.
                    end, output = int(success[0]["completed_ns"]), success[0]["output_value_id"]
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


def check_records(records, *, seconds=10, max_states=100_000, max_operations=4096):
    deadline = time.monotonic_ns() + int(seconds * 1e9)
    by_key = defaultdict(list)
    identities = set()
    writes = set()
    count = 0
    for row in records:
        if row["responseNs"] is None and (row["outcome"] != "INDETERMINATE" or row["operation"] != "PUT"):
            continue
        if row["outcome"] in ("DEFINITE_FAILURE", "CLIENT_CAPACITY", "EXPIRED_BEFORE_SEND"):
            continue
        write = row["operation"] == "PUT"
        value = row["inputValueId"] if write else row["outputValueId"]
        identity = (row["client"], row["sequence"])
        if (row["operation"] not in ("PUT", "GET") or row["invocationNs"] is None
                or not value or identity in identities or not row["key"].startswith("key-")):
            raise ValueError(f"Invalid operation evidence for {identity}")
        if write and (not value.startswith("write:") or value in writes):
            raise ValueError(f"Invalid or reused write value ID for {identity}")
        if write:
            writes.add(value)
        identities.add(identity)
        by_key[row["key"]].append(Operation(*identity, row["key"], row["invocationNs"], row["responseNs"],
                                           write, value))
        count += row["responseNs"] is not None
    if count == 0:
        return {"status": "UNKNOWN", "reason": "no observed successful operations"}
    limited = []
    for key, ops in by_key.items():
        try:
            if not search_register("genesis:" + key.removeprefix("key-"), ops, deadline_ns=deadline,
                                   max_states=max_states, max_operations=max_operations):
                return {"status": "FAIL", "key": key, "operations": [op.identity for op in ops]}
        except SearchLimit as failure:
            limited.append({"key": key, "reason": str(failure)})
    if limited:
        return {"status": "UNKNOWN", "limitsReached": limited}
    return {"status": "PASS", "successfulOperations": count, "keys": len(by_key)}


def checked_clock(directory):
    environment = json.loads((directory / "env.json").read_text())
    evidence = environment.get("clockBracketsNs", [])
    if len(evidence) < 2 or not all(samples and all(lo <= nano <= hi for lo, nano, hi in samples)
                                    for samples in evidence):
        return False
    # The observed JVMs also have to agree with the shared launch epoch. This is a startup
    # sanity check on the wall-time mapping, not a tolerance applied to operation ordering.
    for path in directory.glob("client-*/results/region-*-client-*/run.properties"):
        client = properties(path)
        if (int(client["startEpochMillis"]) != environment["startEpochMillis"]
                or abs(int(client["startMonotonicNanos"]) - environment["startMonoNs"]) > 5_000_000):
            return False
    return True


def check_run(directory, *, enabled=True, seconds=10, max_states=100_000, max_operations=4096):
    destination = directory / "correctness.json"
    if destination.exists():
        previous = json.loads(destination.read_text())
        if previous["status"] != "NOT_CHECKED" or not enabled:
            return previous
    result = {"status": "NOT_CHECKED"}
    if enabled:
        try:
            records = list(read_history(directory))
            archive = directory / "history.jsonl.zst"
            if not archive.exists():
                temporary = archive.with_suffix(".tmp")
                with temporary.open("wb") as target:
                    with subprocess.Popen(["zstd", "-q", "-c"], stdin=subprocess.PIPE, stdout=target) as process:
                        for row in records:
                            process.stdin.write((json.dumps(row, separators=(",", ":")) + "\n").encode())
                        process.stdin.close()
                        if process.wait(timeout=30):
                            raise RuntimeError("Could not compress correctness history")
                temporary.replace(archive)
            limits = {"seconds": seconds, "maxStatesPerKey": max_states, "maxOperationsPerKey": max_operations}
            result = (check_records(records, seconds=seconds, max_states=max_states, max_operations=max_operations)
                      if checked_clock(directory) else {"status": "UNKNOWN", "reason": "missing verified host clock mapping"})
            result["limits"] = limits
        except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as failure:
            result = {"status": "UNKNOWN", "reason": str(failure)}
    temporary = destination.with_suffix(".tmp")
    temporary.write_text(json.dumps(result, indent=2) + "\n")
    temporary.replace(destination)
    return result
