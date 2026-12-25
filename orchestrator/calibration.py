"""Run the specified closed-loop sweep and validate an open-loop offered rate."""
import csv
import fcntl
import json
import math
import os
from pathlib import Path
import statistics

from orchestrator.bench import (InfrastructureFailure, Plan, attempt_status, config_digest,
                               host_evidence, identify, json_write, run_saved, sha)


CONCURRENCY = (8, 16, 32, 64, 128, 256, 512, 1024)
SUSTAINABLE = "SUSTAINABLE"
UNSUSTAINABLE = "UNSUSTAINABLE"
INCONCLUSIVE_GENERATOR = "INCONCLUSIVE_GENERATOR"
INCONCLUSIVE_EVIDENCE = "INCONCLUSIVE_EVIDENCE"
INVALID_INFRASTRUCTURE = "INVALID_INFRASTRUCTURE"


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
    scheduled = population.get("scheduledArrivals", population["offered"])
    generator = summary.get("generator", {})
    lag = generator.get("worstRegionalSchedulerP99LagNs", population["schedulerP99LagNs"])
    details = {"nominalOfferedPerSecond": offered_rate, "scheduledArrivals": scheduled,
               "scheduledPerSecond": population.get("scheduledPerSecond"),
               "issuedRequests": population.get("issuedRequests"), "successes": population["successes"],
               "successRate": population["successes"] / scheduled if scheduled else None,
               "arrivalGoodputPerSecond": population["arrivalGoodputPerSecond"],
               "protocolTimeouts": population.get("protocolTimeouts"),
               "protocolRejections": population.get("protocolRejections"),
               "unresolved": population.get("unresolved"),
               "pendingIssuedAtMeasurementEnd": population.get("pendingIssuedAtMeasurementEnd"),
               "clientCapacityRejects": population["outcomes"].get("CLIENT_CAPACITY", 0),
               "expiredBeforeSend": population["outcomes"].get("EXPIRED_BEFORE_SEND", 0),
               "schedulerP99LagNs": lag, "missingRegions": generator.get("missingRegions", []),
               "outstandingSlopePerSecond": growth}
    details["generatorHealthy"] = (not details["expiredBeforeSend"] and not details["missingRegions"]
                                   and lag is not None and lag <= 5_000_000)
    if not scheduled:
        classification, reason = INCONCLUSIVE_EVIDENCE, "EMPTY_ARRIVAL_COHORT"
    elif not details["generatorHealthy"]:
        classification, reason = INCONCLUSIVE_GENERATOR, "GENERATOR_SCHEDULING_LIMIT"
    elif details["clientCapacityRejects"]:
        classification, reason = UNSUSTAINABLE, "CLIENT_OUTSTANDING_LIMIT"
    elif details["successRate"] < .99:
        classification, reason = UNSUSTAINABLE, "SERVICE_SUCCESS_SHORTFALL"
    elif growth > growth_limit:
        classification, reason = UNSUSTAINABLE, "OUTSTANDING_GROWTH"
    else:
        classification, reason = SUSTAINABLE, None
    return dict(details, classification=classification, failureMode=reason)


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
    generator_fallback_used = False
    rate = min(policy["maximumRate"], math.floor(start))
    for _ in range(policy["maxOpenTrials"]):
        if rate < policy["minimumRate"]:
            break
        validation = measure(rate)
        observations.append(dict(validation, offeredRate=rate))
        classification = validation["classification"]
        if classification == SUSTAINABLE:
            best = rate
            higher = min(policy["maximumRate"], max(rate + 1, math.ceil(rate * policy["growthFactor"])))
            if generator_fallback_used or higher == rate or any(failed <= higher for failed in fails):
                break
            rate = higher
        elif classification == UNSUSTAINABLE:
            fails.append(rate)
            if best is not None:
                break
            rate = min(rate - 1, math.floor(.9 * rate))
        elif classification == INCONCLUSIVE_GENERATOR and best is None and not generator_fallback_used:
            generator_fallback_used = True
            rate = min(rate - 1, math.floor(.9 * rate))
        else:
            break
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


METHODOLOGY_NOTE = (
    "Validation uses successes among actual scheduled arrivals and independent generator-health checks. "
    "Review search increments, repetitions and backlog threshold after the diagnostic pilot."
)


def load_policy(policy_path):
    policy = json.loads(policy_path.read_text())
    required = {"minimumRate", "maximumRate", "maxOpenTrials", "growthFactor", "maxBacklogGrowthPerSecond"}
    maximum = policy.get("maxInfrastructureAttempts", 1)
    if (set(policy) - {"maxInfrastructureAttempts"} != required
            or type(maximum) is not int or maximum < 1
            or not 1 <= policy["minimumRate"] <= policy["maximumRate"]
            or type(policy["maxOpenTrials"]) is not int or policy["maxOpenTrials"] < 1
            or not math.isfinite(policy["growthFactor"]) or policy["growthFactor"] <= 1
            or not math.isfinite(policy["maxBacklogGrowthPerSecond"]) or policy["maxBacklogGrowthPerSecond"] < 0):
        raise ValueError(f"Supply a valid pilot policy with {sorted(required)} and an optional positive "
                         "maxInfrastructureAttempts")
    return dict(policy, maxInfrastructureAttempts=maximum)


def calibration_host(base, results):
    results.mkdir(parents=True, exist_ok=True)
    evidence = host_evidence(base, results)
    if evidence["physicalQualificationBlockers"]:
        raise RuntimeError("; ".join(evidence["physicalQualificationBlockers"]))
    directory = Path(__file__).parent
    cpu = json.loads(evidence["resources"]["lscpu"])["lscpu"]
    hardware = [field for field in cpu if field["field"] != "CPU(s) scaling MHz:"]
    governors = {path.parent.name: path.read_text().strip() for path in
                 Path("/sys/devices/system/cpu/cpufreq").glob("policy*/scaling_governor")}
    return {"bootId": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
            "host": {key: evidence[key] for key in ("kernel", "docker", "compose", "hostTc",
                                                   "filesystem", "devices", "virtualization")},
            "resources": {key: evidence["resources"][key] for key in ("cpus", "memoryMiB")},
            "cpuHardware": hardware, "cpuAffinity": sorted(os.sched_getaffinity(0)), "cpuGovernors": governors,
            "tooling": {name: sha(directory / name) for name in
                        ("calibration.py", "bench.py", "network.py", "report.py")}}


def calibration_identity(base, policy, environment):
    _, effective = identify(base)
    return {"schemaVersion": 3, "base": effective, "policy": policy, "environment": environment}


def retained_trial(attempt, expected):
    config = attempt / "config.json"
    members = {member["region"] for member in expected["members"]}
    logs = list(attempt.glob("client-*/results/*/operations.csv"))
    if (not config.is_file() or config_digest(json.loads(config.read_text())) != config_digest(expected)
            or len(logs) != len(members) or not (attempt / "summary.json").is_file()):
        raise ValueError(f"Missing or incompatible retained calibration evidence: {attempt}")
    return json.loads((attempt / "summary.json").read_text())


def calibrate(base, policy, results, stop_file=None, environment=None):
    if base.kind != "none" or base.smoke:
        raise ValueError("Calibration requires a qualified production topology without an injected fault")
    if base.config["clientLimits"]["outstanding"] < CONCURRENCY[-1]:
        raise ValueError("Use one fixed client outstanding cap covering the complete closed-loop sweep")
    # Normalize relative network paths before deriving the identity and materializing steps.
    base = Plan.from_config(dict(base.config, networkManifest=str(base.network_path)))
    environment = calibration_host(base, results) if environment is None else environment
    identity = calibration_identity(base, policy, environment)
    key = config_digest(identity)
    artifact = results.resolve() / "calibration" / key
    artifact.mkdir(parents=True, exist_ok=True)
    with (artifact / ".lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as failure:
            raise RuntimeError(f"Calibration is already running: {artifact}") from failure
        return run_calibration(base, results, policy, identity, key, artifact, stop_file)


def run_calibration(base, results, policy, identity, key, artifact, stop_file):
    json_write(artifact / "identity.json", identity)
    json_write(artifact / "policy.json", policy)
    rows = []

    class Stopped(Exception):
        pass

    def step(stage, concurrency=None, rate=None):
        config = dict(base.config, checkHistory=False, initialLeader=base.preferred,
                      requireInitialLeader=base.protocol != "wpaxos")
        config["calibration"] = {"phase": stage, "stepIndex": len(rows), "identity": key}
        if concurrency:
            config["calibration"]["concurrency"] = concurrency
        if rate:
            config["workload"] = dict(config["workload"], globalRate=rate)
        path = artifact / f"step-{len(rows):02d}.json"
        json_write(path, config)
        plan = Plan(path)
        # Bind every trial to the image inspected for the calibration identity.
        expected = plan.effective(identity["base"]["image"])
        entry = {"stage": stage, "concurrencyPerRegion": concurrency, "offeredRate": rate}
        try:
            attempt = run_saved(plan, results, policy["maxInfrastructureAttempts"], expected, stop_file=stop_file)
        except InfrastructureFailure as failure:
            run_id = config_digest(expected)[:20]
            state = attempt_status(results, run_id, expected, policy["maxInfrastructureAttempts"])
            entry.update(runId=run_id, attempts=state["attempts"],
                         validation={"classification": INVALID_INFRASTRUCTURE, "failureMode": str(failure)})
            rows.append(entry)
            json_write(artifact / "measurements.json", rows)
            if not rate:
                raise
            return entry
        if attempt is None:
            raise Stopped()
        summary = retained_trial(attempt, expected)
        stats = next(row for row in summary["cohorts"] if row["operation"] == row["region"] == "all")
        entry.update(attempt=str(attempt), measurement=stats, resources=summary.get("resources"))
        entry["leadership"] = summary.get("leadership", {})
        entry["comparable"] = calibration_leadership(entry["leadership"], base.protocol, base.preferred,
                                                     {m["id"] for m in base.members})
        rows.append(entry)
        if rate and entry["comparable"]:
            entry["validation"] = criteria(summary, rate, backlog_growth(attempt, plan.timeline),
                                           policy["maxBacklogGrowthPerSecond"])
        json_write(artifact / "measurements.json", rows)
        if not entry["comparable"]:
            raise RuntimeError(f"Leadership observations prevent controlled comparison: {attempt}")
        return entry

    result = {"calibrationIdentity": key, "methodologyNote": METHODOLOGY_NOTE,
              "sustainableOfferedRate": None}
    try:
        concurrency, plateau, sampled = sweep(
            lambda c: step("closed-loop-sweep", c)["measurement"]["completionThroughputPerSecond"])
        confirmation = step("closed-loop-confirmation", concurrency)
        initial = confirmation["measurement"]["completionThroughputPerSecond"]
        best, upper, observed = validate_rates(
            initial, policy, lambda rate: step("open-loop-validation", rate=rate)["validation"])
        invalid = any(row["classification"] == INVALID_INFRASTRUCTURE for row in observed)
        result.update(status="VALIDATED" if best is not None and not invalid else "BLOCKED",
                      sustainableOfferedRate=best, failedUpperBound=upper, observedPlateau=plateau,
                      closedLoopIsLowerBound=not plateau,
                      capacityIsLowerBound=best is not None and upper is None,
                      configuredRateCeiling=policy["maximumRate"],
                      rateCeilingReached=best == policy["maximumRate"],
                      failedUpperBoundReason=next((row["validation"].get("failureMode") for row in rows
                                                   if upper is not None and row["offeredRate"] == upper
                                                   and row.get("validation", {}).get("classification")
                                                   == UNSUSTAINABLE), None),
                      sweep=sampled, openValidation=observed)
    except Stopped:
        result.update(status="PAUSED")
    except InfrastructureFailure as failure:
        result.update(status="BLOCKED", reason=str(failure))
    except KeyboardInterrupt:
        result.update(status="INTERRUPTED")
        raise
    except Exception as failure:
        result.update(status="BLOCKED", reason=str(failure))
        raise
    finally:
        if result.get("status"):
            json_write(artifact / "capacity.json", result)
    return artifact
