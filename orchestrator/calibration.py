"""Run the specified closed-loop sweep and validate an open-loop offered rate."""
import csv
import fcntl
import json
import math
import os
from pathlib import Path
import random
import re
import statistics

from orchestrator import session
from orchestrator.bench import (CALIBRATION_MEASUREMENT_SECONDS, CALIBRATION_SWEEP_SECONDS, CLOSED_LOOP_RAMP, CLOSED_LOOP_WARMUP,
                               OPEN_LOOP_RAMP, PERFORMANCE_WARMUP,
                               InfrastructureFailure, Plan, QualificationRequired, announce, attempt_status, config_digest,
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
    lower = False

    def sample(concurrency):
        measurement = measure(concurrency)
        rate = measurement["completionThroughputPerSecond"]
        samples.append({"concurrencyPerRegion": concurrency, "completionThroughputPerSecond": rate,
                        "classification": measurement.get("classification", SUSTAINABLE)})
        return rate, measurement.get("classification") == UNSUSTAINABLE

    for concurrency in CONCURRENCY:
        rate, unsustainable = sample(concurrency)
        if concurrency == CONCURRENCY[0] and unsustainable:
            lower = True
            break
        small_gain = last is not None and (rate < last * 1.05 or rate == last == 0)
        below = below + 1 if small_gain else 0
        if below == 2:
            lower = len(samples) == 3
            break
        last = rate
    if lower:
        for concurrency in (1, 2, 4):
            sample(concurrency)
    return below == 2, samples


def closed_estimate(measure, progress):
    plateau, samples = sweep(lambda c: measure("closed-loop-sweep", c))
    limit = CONCURRENCY[-1] + 1
    while True:
        healthy = [row for row in samples if row["classification"] == SUSTAINABLE
                   and row["completionThroughputPerSecond"] > 0 and row["concurrencyPerRegion"] < limit]
        if not healthy:
            remaining = ({1, 2, 4} - {row["concurrencyPerRegion"] for row in samples})
            if not (lower := sorted(c for c in remaining if c < limit)):
                return None, plateau, samples
            for concurrency in lower:
                row = measure("closed-loop-sweep", concurrency)
                samples.append({"concurrencyPerRegion": concurrency, "classification": row["classification"],
                                "completionThroughputPerSecond": row["completionThroughputPerSecond"]})
            continue
        sample = max(healthy, key=lambda row: (row["completionThroughputPerSecond"], -row["concurrencyPerRegion"]))
        concurrency = sample["concurrencyPerRegion"]
        progress(f"Confirm sustainable closed-loop estimate at concurrency {concurrency}/region")
        result = measure("closed-loop-confirmation", concurrency)
        if result["classification"] == SUSTAINABLE and result["completionThroughputPerSecond"] > 0:
            return result["completionThroughputPerSecond"], plateau, samples
        limit = concurrency
        progress("Closed-loop confirmation did not sustain the workload; checking lower concurrency")


def adaptive_search(start, policy, measure, confirm, progress=lambda _: None):
    minimum, maximum = policy["minimumRate"], policy["maximumRate"]
    next_rate = min(maximum, max(minimum, math.floor(start / 2)))
    reason = "half of the healthy closed-loop estimate"
    search, confirmations = {}, {}
    passing, failing, inconclusive = set(), set(), set()
    validated = None
    blocked = None
    while True:
        best = max(passing, default=None)
        upper = min(failing, default=None)
        progress(f"Search bounds: passing={best}, service-failing={upper}, "
                 f"generator-limited={min(inconclusive, default=None)}")
        if next_rate is not None and len(search) < policy["maxOpenTrials"]:
            rate = next_rate
            progress(f"Select {rate} ops/s: {reason}")
            observed = search[rate] = dict(measure(rate), offeredRate=rate)
            classification = observed["classification"]
            if classification == SUSTAINABLE:
                passing.add(rate)
            elif classification == UNSUSTAINABLE:
                failing.add(rate)
            elif classification == INCONCLUSIVE_GENERATOR:
                inconclusive.add(rate)
            else:
                blocked = f"Search at {rate} ops/s: {classification}"
                break
        elif best is not None and len(confirmations) < 3:
            progress(f"Independently confirm {best} ops/s with the fixed confirmation seed")
            observed = confirmations[best] = dict(confirm(best), offeredRate=best)
            classification = observed["classification"]
            if classification == SUSTAINABLE:
                validated = best
                break
            if classification != UNSUSTAINABLE:
                blocked = f"Independent confirmation at {best} ops/s: {classification}"
                break
            progress(f"Reject {best} ops/s after independent confirmation: {observed.get('failureMode')}")
            passing.remove(best)
            failing.add(best)
            if len(confirmations) == 3:
                blocked = "Three independent confirmations exhausted"
                break
        else:
            blocked = "No sustainable rate found within search limits"
            break

        best = max(passing, default=None)
        ceiling = min(failing | inconclusive, default=None)
        if best is None:
            # Descend below all failed/inconclusive probes. A rejected confirmation
            # is a service failure at that rate even if its search seed passed.
            next_rate = max(minimum, ceiling // 2)
            reason = "halve after an unsustainable or generator-limited result"
        elif ceiling is None:
            next_rate = min(maximum, max(best + 1, math.ceil(best * policy["growthFactor"])))
            reason = "expand from the passing rate"
        elif (ceiling - best) * 10 > best and ceiling - best > 1:
            next_rate = (best + ceiling) // 2
            reason = "refine between the passing rate and the next limiting observation"
        else:
            next_rate = None
        if next_rate in search:
            next_rate = None

    best = max((rate for rate, row in search.items() if row["classification"] == SUSTAINABLE), default=None)
    bound = min((rate for rate in failing if validated is None or rate > validated), default=None)
    return validated, bound, best, list(search.values()), list(confirmations.values()), blocked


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
    "Adaptive rate search requires independent confirmation with a fixed separate workload seed."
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
            "tooling": {name: sha(directory / name) for name in ("network.py", "report.py")}}


def confirmation_seed(base):
    proposed = random.Random(base.seed).randrange(2**62)
    seed = base.config.get("calibrationConfirmationSeed", proposed + (proposed == base.seed))
    if type(seed) is not int or not -(2**63) <= seed < 2**63 or seed == base.seed:
        raise ValueError("Calibration confirmation requires an independent Java long workload seed")
    return seed


def calibration_identity(base, policy, environment):
    if "diagnosticRetryPolicy" in base.config:
        raise ValueError("Diagnostic retries cannot be used for calibration")
    _, effective = identify(base)
    return {"schemaVersion": 4, "searchStrategy": "adaptive-v1", "executionContract": "calibration-v2",
            "acceptanceContract": "scheduled-arrivals-v1", "base": effective, "policy": policy,
            "environment": environment, "confirmationWorkloadSeed": confirmation_seed(base),
            "timing": {"warmup": CLOSED_LOOP_WARMUP, "closedLoopRamp": CLOSED_LOOP_RAMP, "sweep": CALIBRATION_SWEEP_SECONDS,
                       "confirmation": CALIBRATION_MEASUREMENT_SECONDS,
                       "openLoopWarmup": PERFORMANCE_WARMUP, "openLoopRamp": OPEN_LOOP_RAMP}}


def retained_trial(attempt, expected):
    config = attempt / "config.json"
    members = {member["region"] for member in expected["members"]}
    logs = list(attempt.glob("client-*/results/*/operations.csv"))
    if (not config.is_file() or config_digest(json.loads(config.read_text())) != config_digest(expected)
            or len(logs) != len(members) or not (attempt / "summary.json").is_file()):
        raise ValueError(f"Missing or incompatible retained calibration evidence: {attempt}")
    return json.loads((attempt / "summary.json").read_text())


def load_reuse(path):
    if path is None:
        return {}
    decisions = json.loads(path.read_text())
    if not isinstance(decisions, list):
        raise ValueError("Reuse approvals must be a JSON list")
    result = {}
    for decision in decisions:
        if not isinstance(decision, dict):
            raise ValueError("Each calibration reuse approval must be a JSON object")
        current = decision.get("currentIdentity")
        original = decision.get("originalIdentity")
        mode = decision.get("mode")
        changes = decision.get("changes")
        attempts = decision.get("attempts", [])
        reason = decision.get("reason")
        if (not all(isinstance(key, str) and re.fullmatch(r"[a-f0-9]{64}", key)
                    for key in (current, original)) or current == original or current in result
                or mode not in ("capacity", "trials") or not isinstance(reason, str) or not reason.strip()
                or not isinstance(changes, list) or not changes
                or not all(isinstance(change, str) for change in changes)
                or not set(changes) <= {"execution", "measurement", "acceptance", "search"}
                or not isinstance(attempts, list) or (mode == "trials") != bool(attempts)
                or any(not isinstance(name, str) or not re.fullmatch(r"[a-f0-9]{20}/attempt-[0-9]+", name)
                       for name in attempts) or len(set(attempts)) != len(attempts)):
            raise ValueError(f"Invalid or duplicate calibration reuse approval: {current}")
        result[current] = decision
    return result


def trial_conditions(effective, approval=None):
    config = {k: v for k, v in effective["config"].items() if k not in ("image", "networkManifest")}
    if "calibration" in config:
        config["calibration"] = {k: v for k, v in config["calibration"].items()
                                 if k not in ("identity", "stepIndex")}
    conditions = dict({k: v for k, v in effective.items() if k != "image"}, config=config)
    if (approval and "execution" in approval["changes"]
            and conditions.get("preflightProfile") == "representative-peer-rtt-v2"):
        conditions["preflightProfile"] = "representative-connectivity-v1"
    return conditions


def approved_source(results, identity, approval):
    source = results.resolve() / "calibration" / approval["originalIdentity"]
    original = json.loads((source / "identity.json").read_text())
    if (config_digest(original) != approval["originalIdentity"]
            or config_digest(identity) != approval["currentIdentity"]):
        raise ValueError("Calibration reuse identity digest does not match")
    if any(original.get(k) != identity.get(k) for k in ("schemaVersion", "confirmationWorkloadSeed")):
        raise ValueError("Calibration reuse requires matching schema and confirmation seed")
    changes = set(approval["changes"])
    old_timing, new_timing = (item["timing"] for item in (original, identity))
    if approval["mode"] == "trials":
        old_timing, new_timing = ({k: v for k, v in timing.items() if k not in ("openLoopWarmup", "openLoopRamp")}
                                  for timing in (old_timing, new_timing))
    if old_timing != new_timing:
        raise ValueError("Calibration reuse requires matching timing for the approved scope")
    old_base, new_base = (trial_conditions(item["base"], approval) for item in (original, identity))
    old_ramp, new_ramp = (item["config"]["workload"].get("rampUpSeconds", 0) for item in (old_base, new_base))
    if old_ramp != new_ramp and approval["mode"] == "trials":
        # A base plan may use the ramp warm-up default. Actual trials still
        # have to match both timing and ramp in their effective settings.
        for item in (old_base, new_base):
            item["config"]["workload"] = {k: v for k, v in item["config"]["workload"].items()
                                           if k != "rampUpSeconds"}
            del item["timelineSeconds"]
    if old_base != new_base:
        raise ValueError("Calibration reuse requires matching workload, protocol and execution settings")
    old_host, new_host = original["environment"], identity["environment"]
    fixed = {"resources", "cpuHardware", "cpuAffinity", "cpuGovernors"}
    if any(old_host.get(k) != new_host.get(k) for k in fixed):
        raise ValueError("Calibration reuse requires matching host resources")
    if (original["base"]["image"] != identity["base"]["image"]
            or any(old_host.get(k) != new_host.get(k) for k in old_host.keys() | new_host.keys()
                   if k != "tooling")) and "execution" not in changes:
        raise ValueError("Image or host changes require explicit execution approval")
    old_tools, new_tools = old_host.get("tooling"), new_host.get("tooling")
    if isinstance(old_tools, dict) and isinstance(new_tools, dict):
        if old_tools.get("network.py") != new_tools.get("network.py"):
            raise ValueError("Calibration reuse requires the same shaping implementation")
        if old_tools.get("report.py") != new_tools.get("report.py") and "measurement" not in changes:
            raise ValueError("Reporting changes require explicit measurement approval")
    for field, legacy, category in (("executionContract", "calibration-v1", "execution"),
                                    ("acceptanceContract", "scheduled-arrivals-v1", "acceptance")):
        if original.get(field, legacy) != identity.get(field) and category not in changes:
            raise ValueError(f"{field} change requires explicit {category} approval")
    if original.get("searchStrategy") != identity.get("searchStrategy") and "search" not in changes:
        raise ValueError("Search strategy change requires explicit search approval")
    for field in original["policy"].keys() | identity["policy"].keys():
        category = "acceptance" if field == "maxBacklogGrowthPerSecond" else "search"
        if original["policy"].get(field) != identity["policy"].get(field) and category not in changes:
            raise ValueError(f"Policy change requires explicit {category} approval: {field}")
    return source, original


def retained_step(results, attempt, key, policy, stage):
    effective = json.loads((attempt / "config.json").read_text())
    run_id = config_digest(effective)[:20]
    state = attempt_status(results, run_id, effective, policy["maxInfrastructureAttempts"])
    step = effective["config"].get("calibration", {})
    if (step.get("identity") != key or step.get("phase") != stage
            or state["state"] != "COMPLETED" or Path(state["completed"]["attempt"]) != attempt):
        raise ValueError(f"Missing or incompatible retained calibration evidence: {attempt}")
    return effective


def measure_trial(attempt, effective, policy, reprocess=False):
    summary = retained_trial(attempt, effective)
    if reprocess:
        from orchestrator.report import summarize
        try:
            summary, _ = summarize(attempt)
        except (OSError, ValueError, KeyError) as failure:
            raise ValueError(f"Cannot reprocess retained calibration evidence: {attempt}") from failure
    stats = next(row for row in summary["cohorts"] if row["operation"] == row["region"] == "all")
    stage = effective["config"]["calibration"]["phase"]
    rate = effective["config"]["workload"]["globalRate"] if stage.startswith("open-loop-") else None
    evidence = summary.get("leadership", {})
    return {"measurement": stats, "resources": summary.get("resources"), "leadership": evidence,
            "comparable": calibration_leadership(evidence, effective.get("protocol", "raft"),
                                                effective["requestedInitialLeader"],
                                                {m["id"] for m in effective["members"]}),
            "validation": criteria(summary, rate, backlog_growth(attempt, effective["timelineSeconds"]) if rate else 0,
                                   policy["maxBacklogGrowthPerSecond"])}


def check_reused_trial(results, attempt, approval, identity, original, expected):
    effective = retained_step(results, attempt, approval["originalIdentity"], original["policy"],
                              expected["config"]["calibration"]["phase"])
    if (trial_conditions(effective, approval) != trial_conditions(expected, approval)
            or effective["image"] != original["base"]["image"] or not (attempt / "env.json").is_file()):
        raise ValueError(f"Approved trial differs in execution settings or is missing environment evidence: {attempt}")
    expected_regions = {member["region"] for member in effective["members"]}
    observed_regions = set()
    for journal in attempt.glob("client-*/results/region-*-client-*/operations.csv"):
        config = journal.with_name("config.yaml")
        with journal.open(newline="") as stream:
            header = csv.DictReader(stream).fieldnames or []
        if config.is_file() and {"first_send_ns", "terminal_ns"} <= set(header):
            observed_regions.add(json.loads(config.read_text())["region"])
    if observed_regions != expected_regions:
        raise ValueError(f"Missing raw operation journals for approved trial: {attempt}")
    result = measure_trial(attempt, effective, identity["policy"],
                           bool({"measurement", "acceptance"} & set(approval["changes"])))
    if not result["comparable"]:
        raise ValueError(f"Approved trial lacks comparable leadership evidence: {attempt}")
    return result


def trial_plan(base, identity, index, stage, concurrency, rate):
    config = dict(base.config, checkHistory=False, initialLeader=base.preferred,
                  requireInitialLeader=base.protocol != "wpaxos",
                  calibration={"phase": stage, "stepIndex": index, "identity": config_digest(identity)})
    # The base is a performance plan. The stage supplies its own timing.
    config.pop("performanceWarmupSeconds", None)
    if concurrency:
        config["calibration"]["concurrency"] = concurrency
        config["workload"] = {k: v for k, v in config["workload"].items() if k != "rampUpSeconds"}
    if rate:
        config["workload"] = dict(config["workload"], globalRate=rate)
    if stage == "open-loop-confirmation":
        config["workload"]["seed"] = identity["confirmationWorkloadSeed"]
        config["environmentSeed"] = base.environment_seed
    return Plan.from_config(config)


def calibrate(base, policy, results, stop_file=None, environment=None, reuse=None):
    if base.kind != "none" or base.smoke:
        raise ValueError("Calibration requires a qualified production topology without an injected fault")
    if base.config["clientLimits"]["outstanding"] < CONCURRENCY[-1]:
        raise ValueError("Use one fixed client outstanding cap covering the complete closed-loop sweep")
    # Normalize relative network paths before deriving the identity and materializing steps.
    base = Plan.from_config(dict(base.config, networkManifest=str(base.network_path)))
    environment = calibration_host(base, results) if environment is None else environment
    identity = calibration_identity(base, policy, environment)
    key = config_digest(identity)
    session.record_calibration(key, status="RUNNING")
    artifact = results.resolve() / "calibration" / key
    artifact.mkdir(parents=True, exist_ok=True)
    with (artifact / ".lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as failure:
            raise RuntimeError(f"Calibration is already running: {artifact}") from failure
        tooling = {name: sha(Path(__file__).parent / name) for name in ("bench.py", "calibration.py", "campaign.py",
                                                                       "network.py", "report.py")}
        provenance = artifact / f"tooling-{config_digest(tooling)[:16]}.json"
        if not provenance.is_file():
            json_write(provenance, tooling)
        session.record_calibration(key, tooling=provenance.name)
        approval = (reuse or {}).get(key)
        if approval:
            session.record_calibration(key, approval=approval)
            announce(f"  approved {approval['mode']} reuse from {approval['originalIdentity']}: {approval['reason']}")
        if approval and approval["mode"] == "capacity" and not (artifact / "capacity.json").exists():
            from orchestrator.campaign import calibration_capacity
            record = calibration_capacity(base, results, identity, approval)
            json_write(artifact / "identity.json", identity)
            json_write(artifact / "policy.json", policy)
            json_write(artifact / "reuse.json", record["reuse"])
            for attempt in record["reuse"]["evidenceAttempts"]:
                session.record_reuse(attempt)
            session.record_calibration(key, status="VALIDATED", sustainableOfferedRate=record["passing"],
                                       failedUpperBound=record["failedUpperBound"], reuse=record["reuse"])
            announce(f"  VALIDATED {record['passing']} ops/s | reused capacity {record['reuse']['originalIdentity']}")
            return artifact
        return run_calibration(base, results, policy, identity, key, artifact, stop_file,
                               approval if approval and approval["mode"] == "trials" else None)


def run_calibration(base, results, policy, identity, key, artifact, stop_file, approval=None):
    json_write(artifact / "identity.json", identity)
    json_write(artifact / "policy.json", policy)
    rows = []

    candidates = {}
    if approval:
        _, original = approved_source(results, identity, approval)
        for name in approval["attempts"]:
            attempt = results.resolve() / "runs" / name
            config = json.loads((attempt / "config.json").read_text())
            stage = config["config"]["calibration"]["phase"]
            retained_step(results, attempt, approval["originalIdentity"], original["policy"], stage)
            if (stage.startswith("open-loop-")
                    and config["timelineSeconds"]["warmup"] != identity["timing"]["openLoopWarmup"]):
                announce(f"  incompatible open-loop evidence {name}: warm-up changed")
                continue
            selector = config_digest(trial_conditions(config, approval))
            if selector in candidates:
                raise ValueError("More than one approved attempt matches the same trial")
            candidates[selector] = attempt

    class Stopped(Exception):
        pass

    def finish_trial(entry, origin):
        rows.append(entry)
        json_write(artifact / "measurements.json", rows)
        validation = entry["validation"]
        trial = {k: entry[k] for k in ("stage", "concurrencyPerRegion", "offeredRate", "workloadSeed",
                                      "environmentSeed", "runId", "attempt", "measurement")
                 if k in entry}
        session.record_calibration(key, trial=dict(trial, validation=validation))
        stats = entry.get("measurement")
        observed = ""
        if stats is not None:
            p95 = stats.get("latency", {}).get("p95Ns")
            success = validation["successRate"]
            observed = (f" | {stats['completionThroughputPerSecond']:.1f} ops/s"
                        + (f", {success:.2%} success" if success is not None else ", success n/a")
                        + (f", p95 {p95 / 1e6:.1f} ms" if p95 is not None else ", p95 n/a"))
        reason = validation.get("failureMode")
        if "generatorHealthy" in validation:
            observed += ", generator healthy" if validation["generatorHealthy"] else ", generator unhealthy"
        if entry.get("attempt"):
            observed += f" | {Path(entry['attempt']).parent.name}/{Path(entry['attempt']).name}"
        announce(f"  {origin} | {validation['classification']}{observed}" + (f" | {reason}" if reason else ""))
        return entry

    def step(stage, concurrency=None, rate=None):
        setting = f"{rate} ops/s" if rate is not None else f"{concurrency} concurrent/region"
        announce(f"Trial {len(rows) + 1} | {stage} | {setting}")
        plan = trial_plan(base, identity, len(rows), stage, concurrency, rate)
        json_write(artifact / f"step-{len(rows):02d}.json", plan.config)
        expected = plan.effective(identity["base"]["image"])
        entry = {"stage": stage, "concurrencyPerRegion": concurrency, "offeredRate": rate,
                 "workloadSeed": plan.seed, "environmentSeed": plan.environment_seed}
        attempt = candidates.get(config_digest(trial_conditions(expected, approval))) if candidates else None
        run_id = config_digest(expected)[:20]
        previous = attempt_status(results, run_id, expected, policy["maxInfrastructureAttempts"])
        try:
            # Honor existing exact evidence, including failed attempts, before considering reuse.
            if attempt is not None and not (results.resolve() / "runs" / config_digest(expected)[:20]).exists():
                if stop_file and stop_file.exists():
                    raise Stopped()
                entry.update(check_reused_trial(results, attempt, approval, identity, original, expected))
                entry.update(attempt=str(attempt), reuse=approval)
                session.record_reuse(attempt, {"validation": entry["validation"], "approval": approval["originalIdentity"]})
                return finish_trial(entry, f"reused approved evidence {attempt.parent.name}/{attempt.name}")
            announce("  reuse exact completed trial" if previous["state"] == "COMPLETED" else
                     f"  run {run_id} | {previous['state']} | no equivalent approved completed evidence")
            attempt = run_saved(plan, results, policy["maxInfrastructureAttempts"], expected, stop_file=stop_file)
        except (InfrastructureFailure, QualificationRequired) as failure:
            state = attempt_status(results, run_id, expected, policy["maxInfrastructureAttempts"])
            classification = "QUALIFICATION_REQUIRED" if isinstance(failure, QualificationRequired) else INVALID_INFRASTRUCTURE
            entry.update(runId=run_id, attempts=state["attempts"],
                         validation={"classification": classification, "failureMode": str(failure)})
            finish_trial(entry, "paused for qualification" if isinstance(failure, QualificationRequired) else
                         "infrastructure budget exhausted")
            if not rate or isinstance(failure, QualificationRequired):
                raise
            return entry
        if attempt is None:
            announce("  skipped: stop file present")
            raise Stopped()
        entry.update(attempt=str(attempt), **measure_trial(attempt, expected, policy))
        finish_trial(entry, "reused exact evidence" if previous["state"] == "COMPLETED" else "new evidence")
        if not entry["comparable"]:
            raise RuntimeError(f"Leadership observations prevent controlled comparison: {attempt}")
        return entry

    def closed(stage, concurrency):
        row = step(stage, concurrency)
        return dict(row["measurement"], classification=row["validation"]["classification"])

    result = {"calibrationIdentity": key, "methodologyNote": METHODOLOGY_NOTE,
              "sustainableOfferedRate": None}
    try:
        initial, plateau, sampled = closed_estimate(closed, announce)
        result.update(status="BLOCKED", observedPlateau=plateau, closedLoopIsLowerBound=not plateau,
                      closedLoopStartingThroughput=initial, sweep=sampled)
        if initial is None:
            result["reason"] = "No confirmed healthy and sustainable closed-loop estimate"
        else:
            best, upper, highest, observed, confirmations, blocked = adaptive_search(
                initial, policy, lambda rate: step("open-loop-validation", rate=rate)["validation"],
                lambda rate: step("open-loop-confirmation", rate=rate)["validation"], announce)
            result.update(status="VALIDATED" if best is not None else "BLOCKED",
                          sustainableOfferedRate=best, highestPassingSearchRate=highest,
                          failedUpperBound=upper, capacityIsLowerBound=best is not None and upper is None,
                          configuredRateCeiling=policy["maximumRate"],
                          rateCeilingReached=best == policy["maximumRate"],
                          failedUpperBoundReason=next((row["validation"].get("failureMode") for row in rows
                                                       if upper is not None and row["offeredRate"] == upper
                                                       and row["validation"]["classification"] == UNSUSTAINABLE), None),
                          openValidation=observed,
                          openConfirmations=[dict(row, workloadSeed=identity["confirmationWorkloadSeed"])
                                             for row in confirmations])
            if confirmations:
                result["openConfirmation"] = result["openConfirmations"][-1]
            if blocked:
                result["reason"] = blocked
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
            session.record_calibration(key, **{k: result[k] for k in
                                       ("status", "reason", "sustainableOfferedRate", "failedUpperBound",
                                        "highestPassingSearchRate", "capacityIsLowerBound") if k in result})
            if result["status"] in ("PAUSED", "BLOCKED"):
                session.mark(result["status"])
            rate = result["sustainableOfferedRate"]
            detail = f"{rate} ops/s" if rate is not None else result.get("reason", "resumable")
            announce(f"Calibration {result['status']} | {detail}" +
                     (" (lower bound)" if result.get("capacityIsLowerBound") else ""))
    return artifact
