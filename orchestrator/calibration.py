"""Run the specified closed-loop sweep and validate an open-loop offered rate."""
import csv
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import statistics


CONCURRENCY = (8, 16, 32, 64, 128, 256, 512, 1024)


def backlog_growth(attempt, timeline):
    begin, end = timeline["warmup"], timeline["measureEnd"]
    grid = list(range(math.ceil(begin), math.ceil(end)))
    if len(grid) < 2:
        return 0
    events = []
    for path in attempt.glob("client-*/results/region-*-client-*/operations.csv"):
        with path.open(newline="") as stream:
            for row in csv.DictReader(stream):
                if row["first_send_ns"]:
                    events.append((int(row["first_send_ns"]), 1))
                    events.append((int(row["terminal_ns"]), -1))
    events.sort()
    count = cursor = 0
    samples = []
    for second in grid:
        while cursor < len(events) and events[cursor][0] <= second * 1_000_000_000:
            count += events[cursor][1]
            cursor += 1
        samples.append(count)
    return statistics.linear_regression(grid, samples).slope


def criteria(summary, offered_rate, growth, growth_limit):
    population = next(row for row in summary["cohorts"] if row["operation"] == row["region"] == "all")
    details = {"successRate": population["successes"] / population["offered"] if population["offered"] else None,
               "arrivalGoodputPerSecond": population["arrivalGoodputPerSecond"],
               "clientCapacityRejects": population["outcomes"].get("CLIENT_CAPACITY", 0),
               "schedulerP99LagNs": population["schedulerP99LagNs"], "outstandingSlopePerSecond": growth}
    details["pass"] = (details["successRate"] is not None and details["successRate"] >= .99 and details["arrivalGoodputPerSecond"] >= .99 * offered_rate
                       and details["clientCapacityRejects"] == 0 and details["schedulerP99LagNs"] <= 5_000_000
                       and growth <= growth_limit)
    return details


def sweep(measure):
    below = 0
    last = None
    samples = []
    for concurrency in CONCURRENCY:
        rate = measure(concurrency)
        samples.append({"concurrencyPerRegion": concurrency, "completionThroughputPerSecond": rate})
        small_gain = last is not None and (rate < last * 1.05 or rate == last == 0)
        below = below + 1 if small_gain else 0
        if below == 2:
            break
        last = rate
    best = max(samples, key=lambda row: row["completionThroughputPerSecond"])
    return best["concurrencyPerRegion"], below == 2, samples


def validate_rates(start, policy, measure):
    best = None
    fails = []
    observations = []
    rate = min(policy["maximumRate"], math.floor(start))
    for _ in range(policy["maxOpenTrials"]):
        if rate < policy["minimumRate"]:
            break
        passed = measure(rate)
        observations.append({"offeredRate": rate, "pass": passed})
        if passed:
            best = rate
            higher = min(policy["maximumRate"], max(rate + 1, math.ceil(rate * policy["growthFactor"])))
            if higher == rate or any(failed <= higher for failed in fails):
                break
            rate = higher
        else:
            fails.append(rate)
            if best is not None:
                break
            rate = min(rate - 1, math.floor(.9 * rate))
    upper = min((rate for rate in fails if best is None or rate > best), default=None)
    return best, upper, observations


def comparable_leadership(evidence, requested, members):
    if evidence.get("verifiedBeforeWorkload") != requested:
        return False
    for label in ("warmup", "measurement"):
        phase = evidence.get(label, {})
        if (phase.get("leaders") != [requested] or phase.get("selfReportedLeaders") != [requested]
                or set(phase.get("observedNodes", [])) != members
                or any(row["leader"] != requested for row in phase.get("observations", [])
                       if row["node"] == requested)):
            return False
    return True


def calibration_leadership(evidence, protocol, requested, members):
    if protocol == "wpaxos":
        return all(set(evidence.get(phase, {}).get("observedNodes", [])) == members
                   for phase in ("warmup", "measurement"))
    if protocol == "raft-geolm":
        # Native optimization is part of the treatment. Preserve the observed trace.
        return (evidence.get("verifiedBeforeWorkload") == requested
                and all(set(evidence.get(phase, {}).get("observedNodes", [])) == members
                        for phase in ("warmup", "measurement")))
    return comparable_leadership(evidence, requested, members)


def calibrate(config_path, policy_path, results, run, plan_type, json_write):
    base = plan_type(config_path)
    policy = json.loads(policy_path.read_text())
    required = {"minimumRate", "maximumRate", "maxOpenTrials", "growthFactor", "maxBacklogGrowthPerSecond"}
    maximum_attempts = policy.get("maxInfrastructureAttempts", 1)
    if (set(policy) - {"maxInfrastructureAttempts"} != required
            or type(maximum_attempts) is not int or maximum_attempts < 1
            or not 1 <= policy["minimumRate"] <= policy["maximumRate"]
            or type(policy["maxOpenTrials"]) is not int or policy["maxOpenTrials"] < 1
            or not math.isfinite(policy["growthFactor"]) or policy["growthFactor"] <= 1
            or not math.isfinite(policy["maxBacklogGrowthPerSecond"]) or policy["maxBacklogGrowthPerSecond"] < 0):
        raise ValueError(f"Supply a valid pilot policy with {sorted(required)} and an optional positive "
                         "maxInfrastructureAttempts")
    if base.kind != "none" or base.smoke:
        raise ValueError("Calibration requires a qualified production topology without an injected fault")
    if base.config["clientLimits"]["outstanding"] < CONCURRENCY[-1]:
        raise ValueError("Use one fixed client outstanding cap covering the complete closed-loop sweep")
    root = results.resolve() / "calibration"
    root.mkdir(parents=True, exist_ok=True)
    artifact = root / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    artifact.mkdir()
    json_write(artifact / "policy.json", dict(policy, maxInfrastructureAttempts=maximum_attempts))
    rows = []

    def step(stage, concurrency=None, rate=None):
        config = dict(base.config, networkManifest=str(base.network_path), checkHistory=False,
                      initialLeader=base.preferred, requireInitialLeader=base.protocol != "wpaxos")
        config["calibration"] = {"phase": stage, "stepIndex": len(rows)}
        if concurrency:
            config["calibration"]["concurrency"] = concurrency
        if rate:
            config["workload"] = dict(config["workload"], globalRate=rate)
        path = artifact / f"step-{len(rows):02d}.json"
        json_write(path, config)
        plan = plan_type(path)
        attempt = run(plan, results, maximum_attempts)
        summary = json.loads((attempt / "summary.json").read_text())
        stats = next(row for row in summary["cohorts"] if row["operation"] == row["region"] == "all")
        entry = {"stage": stage, "attempt": str(attempt), "concurrencyPerRegion": concurrency,
                 "offeredRate": rate, "measurement": stats}
        entry["leadership"] = summary.get("leadership", {})
        entry["comparable"] = calibration_leadership(entry["leadership"], base.protocol, base.preferred,
                                                     {m["id"] for m in base.members})
        rows.append(entry)
        if not entry["comparable"]:
            json_write(artifact / "measurements.json", rows)
            raise RuntimeError(f"Leadership observations prevent controlled comparison: {attempt}")
        if rate:
            entry["validation"] = criteria(summary, rate, backlog_growth(attempt, plan.timeline),
                                           policy["maxBacklogGrowthPerSecond"])
        json_write(artifact / "measurements.json", rows)
        return entry

    try:
        concurrency, plateau, sampled = sweep(
            lambda c: step("closed-loop-sweep", c)["measurement"]["completionThroughputPerSecond"])
        confirmation = step("closed-loop-confirmation", concurrency)
        initial = confirmation["measurement"]["completionThroughputPerSecond"]
        best, upper, observed = validate_rates(initial, policy,
                                              lambda rate: step("open-loop-validation", rate=rate)["validation"]["pass"])
        json_write(artifact / "capacity.json", {"status": "VALIDATED" if best is not None else "BLOCKED",
                   "sustainableOfferedRate": best, "failedUpperBound": upper, "observedPlateau": plateau,
                   "closedLoopIsLowerBound": not plateau, "sweep": sampled, "openValidation": observed})
    except RuntimeError as failure:
        json_write(artifact / "capacity.json", {"status": "BLOCKED", "reason": str(failure),
                   "sustainableOfferedRate": None})
        raise
    return artifact
