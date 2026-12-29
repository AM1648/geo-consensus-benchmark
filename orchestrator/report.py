"""Summarize arrival-cohort outcomes and completion throughput from raw Raft client evidence."""
from collections import Counter, defaultdict
import csv
import json
import math
from pathlib import Path


SECOND = 1_000_000_000


def percentile(values, fraction):
    if not values:
        return None
    return sorted(values)[math.ceil(len(values) * fraction) - 1]


def latency(values):
    return {f"p{int(p * 100)}Ns": percentile(values, p) for p in (.50, .95, .99)}


def summarize(directory):
    effective = json.loads((directory / "config.json").read_text())
    timeline = effective["timelineSeconds"]
    start, stop = (round(timeline[key] * SECOND) for key in ("warmup", "measureEnd"))
    window = (stop - start) / SECOND
    config = effective.get("config", {})
    configured = config.get("workload", {})
    concurrency = config.get("calibration", {}).get("concurrency", config.get("closedLoopConcurrency", 0))
    nominal = None if concurrency else configured.get("globalRate")
    regions = {member["region"] for member in effective.get("members", [])}
    cohorts = defaultdict(list)
    seconds = defaultdict(lambda: {"offered": 0, "successesFromCohort": 0,
                                  "completions": 0, "retries": 0, "failures": Counter(),
                                  "latencyHistogramUs": Counter()})
    completions = defaultdict(list)
    fault_path = directory / "fault.json"
    fault = json.loads(fault_path.read_text()) if fault_path.is_file() else {}
    target = fault.get("target") or {}
    affected = set(target.get("affectedKeys", []))
    if affected:
        completions[("affectedWpaxosKeys", "all")] = []
    client_regions = set()
    for client in sorted(directory.glob("client-*/results/region-*-client-*")):
        region = json.loads((client / "config.yaml").read_text())["region"]
        client_regions.add(region)
        with (client / "operations.csv").open(newline="") as stream:
            for row in csv.DictReader(stream):
                scheduled = int(row["scheduled_ns"])
                done = int(row["terminal_ns"])
                success = row["outcome"] == "SUCCESS"
                ns = int(row["latency_ns"]) if success else None
                attempts = int(row["attempts"])
                category = row["operation"]
                views = [("all", "all"), (region, "all"), (region, category), ("all", category)]
                if row.get("key") in affected:
                    views.append(("affectedWpaxosKeys", "all"))
                for r, op in views:
                    bucket = seconds[(r, op, scheduled // SECOND)]
                    bucket["offered"] += 1
                    bucket["retries"] += max(0, attempts - 1)
                    if success:
                        bucket["successesFromCohort"] += 1
                        bucket["latencyHistogramUs"][(ns + 999) // 1000] += 1
                        seconds[(r, op, done // SECOND)]["completions"] += 1
                    else:
                        bucket["failures"][row["outcome"]] += 1
                    if start <= scheduled < stop:
                        cohorts[(r, op)].append((row, ns))
                    if success:
                        completions[(r, op)].append((done, ns))
    if not cohorts:
        cohorts[("all", "all")] = []
    measurement = []
    for (region, op), rows in sorted(cohorts.items()):
        successful = [ns for _, ns in rows if ns is not None]
        attempts = [int(row["attempts"]) for row, _ in rows]
        completed = sum(start <= t < stop for t, _ in completions[(region, op)])
        outcomes = Counter(row["outcome"] for row, _ in rows)
        terminal_statuses = Counter(row.get("status", "UNKNOWN") for row, _ in rows)
        issued = sum(bool(row.get("first_send_ns", row["attempts"] != "0")) for row, _ in rows)
        pending = sum(bool(row.get("first_send_ns")) and int(row["first_send_ns"]) < stop
                      <= int(row["terminal_ns"]) for row, _ in rows)
        timeouts = sum(row["outcome"] != "EXPIRED_BEFORE_SEND" and row.get("status") == "DEADLINE_EXCEEDED"
                       for row, _ in rows)
        rejections = sum(terminal_statuses[code] for code in ("ABORTED", "RESOURCE_EXHAUSTED", "INVALID_ARGUMENT"))
        regional_nominal = (nominal if region == "all" else nominal / len(regions or client_regions)
                            if nominal is not None and (regions or client_regions) else None)
        measurement.append({"region": region, "operation": op, "offered": len(rows),
                            "offeredPerSecond": len(rows) / window, "successes": len(successful),
                            "nominalOfferedPerSecond": regional_nominal if op == "all" and region != "affectedWpaxosKeys" else None,
                            "scheduledArrivals": len(rows), "scheduledPerSecond": len(rows) / window,
                            "issuedRequests": issued, "issuedPerSecond": issued / window,
                            "successRate": len(successful) / len(rows) if rows else None,
                            "protocolTimeouts": timeouts, "protocolRejections": rejections,
                            "timeoutRate": timeouts / len(rows) if rows else None,
                            "rejectionRate": rejections / len(rows) if rows else None,
                            "pendingIssuedAtMeasurementEnd": pending,
                            "unresolved": outcomes["INDETERMINATE"],
                            "terminalStatuses": terminal_statuses,
                            "arrivalGoodputPerSecond": len(successful) / window,
                            "completionThroughputPerSecond": completed / window,
                            "outcomes": outcomes, "retryAttempts": sum(max(0, n-1) for n in attempts),
                            "schedulerP99LagNs": percentile([int(row["scheduler_lag_ns"]) for row, _ in rows], .99),
                            "latency": latency(successful)})
    regional = [row for row in measurement if row["operation"] == "all" and row["region"] in client_regions]
    worst_lag = max((row["schedulerP99LagNs"] for row in regional
                     if row["schedulerP99LagNs"] is not None), default=None)
    totals = next(row for row in measurement if row["operation"] == row["region"] == "all")
    generator = {"worstRegionalSchedulerP99LagNs": worst_lag,
                 "capacityRejections": totals["outcomes"]["CLIENT_CAPACITY"],
                 "expiredBeforeSend": totals["outcomes"]["EXPIRED_BEFORE_SEND"],
                 "missingRegions": sorted(regions - client_regions)}
    generator["schedulingHealthy"] = (not generator["missingRegions"] and generator["expiredBeforeSend"] == 0
                                      and worst_lag is not None and worst_lag <= 5_000_000)
    generator["healthy"] = generator["schedulingHealthy"] and generator["capacityRejections"] == 0
    resources = resource_summary(directory, start, stop)
    result = {"schemaVersion": 4, "generator": generator, "resources": resources,
              "serviceObservation": ("GENERATOR_SCHEDULING_LIMIT" if not generator["schedulingHealthy"]
                                     else "CLIENT_OUTSTANDING_LIMIT" if generator["capacityRejections"]
                                     else "SUCCESS_SHORTFALL" if (totals["successRate"] or 0) < .99
                                     else "NO_SUCCESS_SHORTFALL"), "protocol": effective.get("protocol", "raft"),
              "measurementSeconds": window, "cohorts": measurement,
              "leadership": leadership(directory, effective, start, stop),
              "recovery": recovery(timeline, completions, directory),
              **({"faultTarget": target} if target else {}),
              "traffic": traffic(directory, start, stop, next(row["successes"] for row in measurement
                                                               if row["region"] == row["operation"] == "all"))}
    result["workload"] = {"valueBytes": 1024, "keys": (effective.get("wpaxos") or {}).get("keys", 100_000),
                          "zipfExponent": .99, **configured}
    if concurrency:
        result["workload"].update(closedLoopConcurrency=concurrency,
                                  closedLoopRampSeconds=config.get("closedLoopRampSeconds", 0))
    if result["protocol"] == "wpaxos":
        counters = result["traffic"]["sampledNodeCounters"]
        total = counters.get("ownershipRequests", 0)
        environment = json.loads((directory / "env.json").read_text())
        initial = environment.get("initialOwnership", {})
        starts = [row["initializationStartMono"] for row in initial.values() if row.get("initializationEndMono")]
        ends = [row["initializationEndMono"] for row in initial.values() if row.get("initializationEndMono")]
        path = directory / "wpaxos-ownership.json"
        events = json.loads(path.read_text()) if path.exists() else None
        epoch = environment["startMonoNs"]
        result["wpaxos"] = {
            "initialOwnershipElapsedNs": max(ends) - min(starts)
            if ends and len(ends) == len(effective.get("members", [])) else None,
            "initialOwnersByNode": {node: row["keysOwned"] for node, row in initial.items() if "keysOwned" in row},
            "readyBeforeWorkload": {node: row["keysOwned"]
                                    for node, row in environment.get("wpaxosReady", {}).items()},
            "sampledLocalOwnershipProposalFraction": counters.get("localOwnershipRequests", 0) / total if total else None,
            "sampledOwnerProposalAdmissions": total,
            "ownershipEvents": {
                name: dict(Counter(f"{event['reason']}_{event['event']}" for event in events
                                   if low <= event["mono"] - epoch < high))
                for name, low, high in (("warmup", 0, start), ("measurement", start, stop))
            } if events is not None else None,
        }
    buckets = [{"region": r, "operation": op, "second": second, **row}
               for (r, op, second), row in sorted(seconds.items())]
    return result, buckets


def resource_summary(directory, start, stop):
    env = json.loads((directory / "env.json").read_text())
    epoch = env["startMonoNs"]
    grouped = defaultdict(list)
    for row in json.loads((directory / "node-progress.json").read_text()):
        if start <= row["mono"] - epoch <= stop:
            grouped[(row["node"], row.get("incarnation", 0))].append(row)
    replicas = []
    for (node, incarnation), rows in sorted(grouped.items()):
        observed = sorted(rows, key=lambda row: row["mono"])
        usage = [row for row in observed if row.get("cpuUsageMicros", -1) >= 0]
        throttling = [row for row in observed if row.get("cpuThrottledMicros", -1) >= 0]

        def delta(samples, field):
            return samples[-1][field] - samples[0][field] if len(samples) > 1 else None

        replicas.append({"node": node, "incarnation": incarnation,
                         "cpuMicros": delta(usage, "cpuUsageMicros"),
                         "cpuCoveredNs": usage[-1]["mono"] - usage[0]["mono"] if len(usage) > 1 else 0,
                         "throttledMicros": delta(throttling, "cpuThrottledMicros"),
                         "memoryPeakBytesThroughSample": max((row["cgroupMemoryPeakBytes"] for row in observed
                                                              if row.get("cgroupMemoryPeakBytes", -1) >= 0),
                                                             default=None),
                         "sampledJvmHeapPeakBytes": max((row["heapUsedBytes"] for row in observed
                                                         if "heapUsedBytes" in row), default=None)})
    samples = env.get("workloadHostSamples", {})
    host = None
    if "start" in samples and "end" in samples:
        first, last = samples["start"], samples["end"]
        host = {"startMonoNs": first["monoNs"], "endMonoNs": last["monoNs"],
                "usedMemoryBytesAtStart": first.get("usedMemoryBytes"),
                "usedMemoryBytesAtEnd": last.get("usedMemoryBytes"), "cpuNonIdleFraction": None,
                "pressureMicros": {metric: total - first["pressureTotalMicros"][metric]
                                   for metric, total in last.get("pressureTotalMicros", {}).items()
                                   if metric in first.get("pressureTotalMicros", {})}}
        if "cpuTicks" in first and "cpuTicks" in last:
            ticks = [end - begin for begin, end in zip(first["cpuTicks"], last["cpuTicks"])]
            total = sum(ticks)
            if total > 0:
                host["cpuNonIdleFraction"] = 1 - (ticks[3] + ticks[4]) / total
                host["cpuIoWaitFraction"] = ticks[4] / total
    return {"scope": "host spans workload and drain; replica counters are measurement samples",
            "host": host, "replicaIncarnations": replicas}


def traffic(directory, start, stop, successes):
    client_bytes = client_messages = 0
    for client in directory.glob("client-*/results/region-*-client-*"):
        with (client / "traffic.csv").open(newline="") as stream:
            for event in csv.DictReader(stream):
                if start <= int(event["observed_ns"]) < stop and event["kind"] == "REQUEST":
                    client_bytes += int(event["framed_bytes"])
                    client_messages += 1
    epoch = json.loads((directory / "env.json").read_text())["startMonoNs"]
    rows = json.loads((directory / "node-progress.json").read_text())
    groups = defaultdict(list)
    for row in rows:
        groups[(row["node"], row.get("incarnation", 0))].append(row)
    result = Counter()
    coverage = []
    fields = ("wanBytes", "intraBytes", "clientBytes", "wanMessages", "intraMessages", "clientMessages",
              "unsent", "walSyncs", "walSyncNanos", "walBytes", "proposalCommitCount",
              "proposalCommitNanos", "commitExecutionCount", "commitExecutionNanos", "phaseOneCount",
              "phaseOneNanos", "phaseTwoCount", "phaseTwoNanos", "ownershipMoves",
              "ownershipAcquired", "adaptiveOwnershipAcquired", "localOwnershipRequests", "ownershipRequests",
              "phaseOneStarted", "historyPositions", "historyFetches")
    for (node, incarnation), samples in sorted(groups.items()):
        covered = sorted((s for s in samples if start <= s["mono"] - epoch <= stop),
                         key=lambda s: s["mono"])
        if not covered:
            continue
        first, last = covered[0], covered[-1]
        origin = first.get("counterStartMono")
        used_origin = origin is not None and start <= origin - epoch <= first["mono"] - epoch
        if used_origin:
            first = {"mono": origin}
        if first["mono"] >= last["mono"]:
            continue
        actual_fields = [field for field in fields if field in last
                         and (field in first or used_origin)]
        if any(last[field] < first.get(field, 0) for field in actual_fields):
            continue
        deltas = {field: last[field] - first.get(field, 0) for field in actual_fields}
        coverage.append({"node": node, "incarnation": incarnation, "startNs": first["mono"] - epoch,
                         "endNs": last["mono"] - epoch, "counters": deltas})
        result.update(deltas)
    config_path = directory / "config.json"
    members = json.loads(config_path.read_text()).get("members", []) if config_path.exists() else []
    nodes = sorted({m["id"] for m in members} | {node for node, _ in groups})
    gaps = []
    for node in nodes:
        cursor = start
        for interval in sorted((p for p in coverage if p["node"] == node), key=lambda p: p["startNs"]):
            if interval["startNs"] > cursor:
                gaps.append({"node": node, "startNs": cursor, "endNs": interval["startNs"]})
            cursor = max(cursor, interval["endNs"])
        if cursor < stop:
            gaps.append({"node": node, "startNs": cursor, "endNs": stop})
    return {"clientRequestBytes": client_bytes, "clientRequests": client_messages,
            "sampledNodeCounters": dict(result), "sampleCoverage": coverage, "uncovered": gaps,
            "nodeCountersExact": False,
            "sampledPeerBytesPerSuccess": ((result["wanBytes"] + result["intraBytes"]) / successes
                                            if successes and coverage else None)}


def leadership(directory, effective, start, stop):
    env = json.loads((directory / "env.json").read_text())
    epoch = env["startMonoNs"]
    rows = json.loads((directory / "node-progress.json").read_text())
    result = {"requested": effective.get("requestedInitialLeader"),
              "verifiedBeforeWorkload": env.get("leaderBeforeWorkload", {}).get("node")}
    transfers = directory / "geo-transfers.json"
    if transfers.exists():
        result["transfers"] = [dict(event, observedNs=event["mono"] - epoch)
                               for event in json.loads(transfers.read_text())]
    for label, low, high in (("warmup", 0, start), ("measurement", start, stop)):
        latest = {}
        transitions = []
        leaders = set()
        self_reported = set()
        for row in sorted(rows, key=lambda row: row["mono"]):
            when = row["mono"] - epoch
            if not low <= when < high:
                continue
            node, leader, term = row["node"], row["leader"], row["term"]
            state = (term, row.get("ballotOwner", -1), leader, row.get("incarnation"))
            if state != latest.get(node):
                transitions.append({"node": node, "term": term, "leader": leader,
                                    "observedNs": when, "incarnation": row.get("incarnation"),
                                    **({"ballotOwner": row["ballotOwner"]} if row.get("ballotOwner", -1) >= 0 else {})})
                latest[node] = state
            if leader >= 0:
                leaders.add(leader)
            if leader == node:
                self_reported.add(node)
        last_sample = {row["node"]: row for row in sorted(rows, key=lambda row: row["mono"])
                       if low <= row["mono"] - epoch < high}
        final = [node for node, row in last_sample.items()
                 if row["leader"] == node and epoch + high - row["mono"] < 3 * SECOND]
        result[label] = {"leaders": sorted(leaders), "selfReportedLeaders": sorted(self_reported),
                         "observedNodes": sorted(latest), "finalObserved": final[0] if len(final) == 1 else None,
                         "observations": transitions}
    return result


def recovery(timeline, completions, directory):
    path = directory / "fault.json"
    if not path.exists():
        return None
    fault = json.loads(path.read_text())
    inject_second = timeline.get("inject")
    reference_start = timeline.get("referenceStart", 20 if inject_second == 40 else None)
    if reference_start is None:
        return {"status": "NOT_APPLICABLE", "reason": "smoke timeline",
                "catchUpMonoNs": fault.get("catchUp")}
    epoch = json.loads((directory / "env.json").read_text())["startMonoNs"]
    rows = {}
    for (region, kind), values in completions.items():
        if kind != "all":
            continue
        reference = [ns for t, ns in values if reference_start * SECOND <= t < inject_second * SECOND]
        if not reference:
            rows[region] = {"status": "UNDEFINED_BASELINE"}
            continue
        minimum = .90 * len(reference) / (inject_second - reference_start)
        maximum = 1.10 * percentile(reference, .95)
        end_second = int(timeline["measureEnd"])
        healthy = {}
        for second in range(inject_second, end_second + 1):
            sample = [ns for t, ns in values if (second - 10) * SECOND <= t < second * SECOND]
            healthy[second] = bool(sample) and len(sample) / 10 >= minimum and percentile(sample, .95) <= maximum

        def confirmed(start, through=end_second):
            onset = None
            for second in range(start, through + 1):
                if not healthy[second]:
                    onset = None
                    continue
                onset = second if onset is None else onset
                if second - onset >= 10:
                    return {"status": "CONFIRMED", "onsetSeconds": onset, "confirmedSeconds": second}
            return {"status": "CENSORED", "throughSeconds": through}

        inject, heal = fault.get("injectedMonoNs", fault["injectMonoNs"]), fault["healMonoNs"]
        first_second = max(inject_second, -((epoch - inject) // SECOND))
        heal_second = max(first_second, -((epoch - heal) // SECOND))
        injection = confirmed(first_second)
        last_before_heal = min(end_second, (heal - epoch - 1) // SECOND)
        before_heal = confirmed(first_second, last_before_heal)
        before_heal["throughMonoNs"] = heal
        if before_heal["status"] == "CONFIRMED":
            before_heal["elapsedNs"] = epoch + before_heal["confirmedSeconds"] * SECOND - inject
        # Healing can expose a new outage after an earlier recovery. Measure recovery from
        # the first unhealthy boundary after healing, ignoring the initial healthy interval.
        outage = next((s for s in range(heal_second, end_second + 1) if not healthy[s]), None)
        healing = confirmed(heal_second if outage is None else outage + 1)
        if injection["status"] == "CONFIRMED":
            injection["elapsedNs"] = epoch + injection["confirmedSeconds"] * SECOND - inject
        if healing["status"] == "CONFIRMED":
            already_recovered = (outage is None and injection["status"] == "CONFIRMED"
                                 and epoch + injection["confirmedSeconds"] * SECOND <= heal)
            healing["elapsedNs"] = 0 if already_recovered else epoch + healing["confirmedSeconds"] * SECOND - heal
        rows[region] = {**injection, "sinceInjectionNs": injection.get("elapsedNs"),
                        "sinceHealNs": healing.get("elapsedNs"), "beforeHeal": before_heal, "postHeal": healing}
    affected = rows.pop("affectedWpaxosKeys", None)
    catch_up = fault.get("catchUp")
    return {"regions": rows, "catchUpMonoNs": catch_up,
            "catchUpFromRestartNs": None if catch_up is None else {
                node: None if observed is None else observed - fault["healMonoNs"]
                for node, observed in catch_up.items()},
            **({"affectedWpaxosKeys": affected} if affected is not None else {})}


def write_report(directory):
    result, buckets = summarize(directory)
    for name, value in (("summary.json", result), ("timeseries.json", buckets)):
        target = directory / name
        temporary = target.with_suffix(".tmp")
        temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
        temporary.replace(target)
    return result


def write_parquet(directory):
    """Export mergeable 1-second buckets and per-run arrival cohorts with explicit types."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    summary, buckets = summarize(directory)
    schema_metadata = {b"schema_version": b"1", b"latency_histogram_unit": b"microseconds",
                       b"run_id": directory.parent.name.encode(),
                       b"attempt_id": directory.name.encode()}
    i64 = pa.int64()
    counts = pa.map_(pa.string(), i64)
    series = pa.schema([("region", pa.string()), ("operation", pa.string()), ("second", i64),
                        ("offered", i64), ("successesFromCohort", i64), ("completions", i64),
                        ("retries", i64), ("failures", counts),
                        ("latencyHistogramUs", pa.map_(i64, i64))], metadata=schema_metadata)
    cohorts = pa.schema([("region", pa.string()), ("operation", pa.string()), ("offered", i64),
                         ("offeredPerSecond", pa.float64()), ("successes", i64),
                         ("arrivalGoodputPerSecond", pa.float64()),
                         ("completionThroughputPerSecond", pa.float64()), ("outcomes", counts),
                         ("retryAttempts", i64), ("schedulerP99LagNs", i64),
                         ("latency", pa.struct([("p50Ns", i64), ("p95Ns", i64), ("p99Ns", i64)]))],
                        metadata=schema_metadata)
    for name, rows, schema in (("metrics.parquet", buckets, series),
                               ("cohorts.parquet", summary["cohorts"], cohorts)):
        target = directory / name
        temporary = target.with_suffix(".tmp")
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), temporary, compression="zstd")
        temporary.replace(target)
