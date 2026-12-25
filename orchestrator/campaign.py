"""Generate and execute independently selectable batches of paired experiments."""
from collections import Counter
import json
import math
from pathlib import Path
import random
import re
from tempfile import NamedTemporaryFile

from orchestrator.bench import NETWORK, PROTOCOLS, Plan, attempt_status, config_digest, image_identity, run_saved
from orchestrator.calibration import (METHODOLOGY_NOTE, calibrate, calibration_host,
                                      calibration_identity, retained_trial)


WORKLOAD = {"readPercent", "distribution", "locality", "globalRate", "keys", "zipfExponent"}
KIND = "experiment-plan"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique_ids(rows, description):
    require(isinstance(rows, list) and rows, f"{description} must be a nonempty list")
    ids = [row["id"] for row in rows]
    require(all(isinstance(name, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name)
                for name in ids) and len(ids) == len(set(ids)), f"{description} needs unique IDs")


def read_spec(path):
    spec = json.loads(path.read_text())
    require(spec.get("purpose") in ("pilot", "primary"), "Specify purpose pilot or primary")
    require(type(spec.get("orderSeed")) is int, "Specify an integer orderSeed")
    for field in ("batchSize", "maxInfrastructureAttempts"):
        require(type(spec.get(field)) is int and spec[field] > 0, f"{field} must be a positive integer")
    unique_ids(spec["groups"], "Comparison groups")
    for group in spec["groups"]:
        protocols = group.get("protocols", list(PROTOCOLS))
        require(isinstance(protocols, list) and protocols and set(protocols) <= set(PROTOCOLS)
                and len(protocols) == len(set(protocols)), f"{group['id']} needs distinct supported protocols")
        unique_ids(group["cells"], f"{group['id']} cells")
        repetitions = group.get("repetitions", spec.get("repetitions"))
        unique_ids(repetitions, f"{group['id']} repetitions")
        seeds = [rep["seed"] for rep in repetitions]
        require(all(type(seed) is int and -(2**63) <= seed < 2**63 - 25 for seed in seeds)
                and len(seeds) == len(set(seeds)), "Paired repetitions need distinct Java long seeds")
        if "rateFraction" in group:
            fraction = group["rateFraction"]
            require(type(fraction) in (float, int) and 0 < fraction <= 1, "rateFraction must be in (0, 1]")
            require(not any("globalRate" in cell for cell in group["cells"]),
                    "Specify rateFraction or explicit rates for a comparison group")
        for cell in group["cells"]:
            require(cell.keys() <= WORKLOAD | {"id", "topology", "fault"},
                    f"{group['id']}/{cell['id']} contains an unknown cell attribute")
            fault = cell.get("fault")
            if isinstance(fault, list):
                require(len(fault) == len(repetitions), "Fault schedules need one entry per repetition")
    return spec


def group_base(path, spec, group):
    reference = (path.parent / group.get("baseConfig", spec.get("baseConfig", ""))).resolve()
    require(reference.is_file(), f"{group['id']} needs a baseConfig file")
    config = json.loads(reference.read_text())
    if "networkManifest" in config:
        config["networkManifest"] = str((reference.parent / config["networkManifest"]).resolve())
    else:
        config["networkManifest"] = str(NETWORK)
    require("calibration" not in config, "Use a regular benchmark base configuration")
    return config


def configured(base, cell, protocol, seed):
    config = dict(base, protocol=protocol)
    config["topology"] = cell.get("topology", config["topology"])
    config["workload"] = dict(base["workload"], **{key: cell[key] for key in WORKLOAD if key in cell}, seed=seed)
    work = config["workload"]
    require(type(work["readPercent"]) is int and 0 <= work["readPercent"] <= 100, "Invalid readPercent")
    require(work["distribution"] in ("ZIPF", "UNIFORM") and work["locality"] in ("GLOBAL", "LOCAL_80", "LOCAL_95"),
            "Unsupported distribution or locality")
    require(type(work["globalRate"]) in (int, float) and math.isfinite(work["globalRate"])
            and work["globalRate"] > 0, "Invalid globalRate")
    if protocol == "wpaxos":
        config.pop("initialLeader", None)
        config["requireInitialLeader"] = False
    else:
        config.pop("smokeKeys", None)
    return config


def calibration_cells(path, spec, group):
    seed = group.get("calibrationSeed", spec.get("calibrationSeed"))
    require(type(seed) is int and -(2**63) <= seed < 2**63 - 25,
            "Set an explicit calibrationSeed, separate from the experiment repetitions")
    base = group_base(path, spec, group)
    for cell in group["cells"]:
        workload_cell = {key: value for key, value in cell.items() if key != "globalRate"}
        for protocol in group.get("protocols", PROTOCOLS):
            config = configured(base, workload_cell, protocol, seed)
            config["fault"] = {"kind": "none"}
            yield Plan.from_config(config)


def calibrate_groups(path, names, policy, results, stop_file):
    spec = read_spec(path)
    groups = {group["id"]: group for group in spec["groups"]}
    require(set(names) <= groups.keys(), "Unknown calibration comparison group")
    visited = set()
    environment = None
    for name in dict.fromkeys(names):
        for plan in calibration_cells(path, spec, groups[name]):
            if stop_file is not None and stop_file.exists():
                return
            key = config_digest(plan.config)
            if key in visited:
                continue
            visited.add(key)
            if environment is None:
                environment = calibration_host(plan, results)
            print(f"{name}: {plan.protocol} {plan.config['topology']} {plan.config['workload']}", flush=True)
            print(calibrate(plan, policy, results, stop_file, environment), flush=True)


def group_rate(path, spec, group, policy, results, environment):
    require(policy is not None, "A rateFraction requires the calibration --policy")
    records = {}
    for plan in calibration_cells(path, spec, group):
        identity = calibration_identity(plan, policy, environment)
        key = config_digest(identity)
        artifact = results.resolve() / "calibration" / key
        if key in records:
            continue
        if not (artifact / "capacity.json").is_file():
            raise ValueError(f"No validated capacity for {plan.protocol} {plan.config['workload']}: {artifact}")
        capacity = json.loads((artifact / "capacity.json").read_text())
        require(capacity.get("status") == "VALIDATED" and capacity.get("calibrationIdentity") == key
                and config_digest(json.loads((artifact / "identity.json").read_text())) == key,
                f"Capacity identity or verdict is invalid: {artifact}")
        evidence = json.loads((artifact / "measurements.json").read_text())
        require(evidence, f"Missing calibration steps: {artifact}")
        for row in evidence:
            attempt = Path(row["attempt"])
            effective = json.loads((attempt / "config.json").read_text())
            state = attempt_status(results, config_digest(effective)[:20], effective,
                                   policy["maxInfrastructureAttempts"])
            require(effective["config"]["calibration"]["identity"] == key
                    and state["state"] == "COMPLETED" and state["completed"]["attempt"] == str(attempt),
                    f"Missing or incompatible retained calibration evidence: {attempt}")
            retained_trial(attempt, effective)
        rate = capacity["sustainableOfferedRate"]
        require(type(rate) in (int, float) and math.isfinite(rate) and rate > 0 and
                rate == max((row["offeredRate"] for row in evidence if row.get("validation", {}).get("pass")),
                            default=None), f"Invalid sustainable rate: {artifact}")
        records[key] = rate
    rate = math.floor(group["rateFraction"] * min(records.values()))
    require(rate > 0, "The listed capacities do not support a positive group rate")
    return rate, {"fraction": group["rateFraction"], "offeredRate": rate, "capacities": records}


def experiment(base, cell, group, protocol, rep, index, order_seed, primary):
    config = configured(base, cell, protocol, rep["seed"])
    fault = cell.get("fault", base.get("fault", {"kind": "none"}))
    if isinstance(fault, list):
        fault = fault[index]
    if fault["kind"] == "targeted":
        fault = {"kind": "owner-crash" if protocol == "wpaxos" else "leader-crash"}
    config["fault"] = fault
    if protocol == "wpaxos":
        return Plan.from_config(config)
    # Pair centralized protocols across both cells and repetitions. Rotate regions first.
    config.pop("initialLeader", None)
    if primary:
        config["requireInitialLeader"] = True
    plan = Plan.from_config(config)
    rng = random.Random(f"{order_seed}:{config['topology']}")
    region = plan.regions[(rng.randrange(len(plan.regions)) + index) % len(plan.regions)]
    eligible = [member["id"] for member in plan.members if member["region"] == region]
    rng = random.Random(f"{group.get('leaderSeed', order_seed)}:{rep['seed']}:{region}")
    config["initialLeader"] = rep.get("initialLeader", rng.choice(eligible))
    return Plan.from_config(config)


def generate(path, results, policy=None, inspect=image_identity):
    spec = read_spec(path)
    images = {}
    unique = {}
    groups = []
    blocks = []
    environment = None
    for source in spec["groups"]:
        base = group_base(path, spec, source)
        group = {"id": source["id"], "cells": []}
        groups.append(group)
        rate = None
        if "rateFraction" in source:
            require(policy is not None, "A rateFraction requires the calibration --policy")
            if environment is None:
                environment = calibration_host(next(calibration_cells(path, spec, source)), results)
            rate, group["rateSelection"] = group_rate(path, spec, source, policy, results, environment)
        protocols = source.get("protocols", PROTOCOLS)
        for cell in source["cells"]:
            output = {"id": cell["id"], "repetitions": []}
            group["cells"].append(output)
            chosen = dict(cell, globalRate=rate) if rate is not None else cell
            for index, rep in enumerate(source.get("repetitions", spec.get("repetitions"))):
                pair = {"id": rep["id"], "seed": rep["seed"], "runs": {}}
                output["repetitions"].append(pair)
                for protocol in protocols:
                    plan = experiment(base, chosen, source, protocol, rep, index, spec["orderSeed"],
                                      spec["purpose"] == "primary")
                    if spec["purpose"] == "primary":
                        require(not plan.smoke and plan.config.get("checkHistory", True) is True,
                                "Primary entries require a production topology and history checking")
                    if plan.image not in images:
                        images[plan.image] = inspect(plan.image)
                    effective = plan.effective(images[plan.image])
                    run_id = config_digest(effective)[:20]
                    require(run_id not in unique or config_digest(unique[run_id]) == config_digest(effective),
                            f"Run identity collision: {run_id}")
                    unique[run_id] = effective
                    pair["runs"][protocol] = run_id
                blocks.append(sorted(pair["runs"].values()))
    rng = random.Random(spec["orderSeed"])
    rng.shuffle(blocks)
    batches = []
    assigned = set()
    batch = []
    for block in blocks:
        rng.shuffle(block)
        new = [run_id for run_id in block if run_id not in assigned]
        if batch and new and len(batch) + len(new) > spec["batchSize"]:
            batches.append(batch)
            batch = []
        batch.extend(new)
        assigned.update(new)
    if batch:
        batches.append(batch)
    plan = {"kind": KIND, "schemaVersion": 1, "purpose": spec["purpose"], "orderSeed": spec["orderSeed"],
            "maxInfrastructureAttempts": spec["maxInfrastructureAttempts"], "groups": groups,
            "runs": unique, "batches": {f"batch-{i:03d}": runs for i, runs in enumerate(batches, 1)},
            **({"calibrationNote": METHODOLOGY_NOTE} if environment else {})}
    if plan["purpose"] == "primary":
        # A matching pilot or a different approved campaign cannot supply primary observations.
        namespace_primary(plan)
    return plan


def namespace_primary(plan):
    campaign = config_digest(plan)
    ids = {}
    runs = {}
    for previous, original in plan["runs"].items():
        effective = dict(original, config=dict(original["config"], primaryCampaign=campaign))
        run_id = config_digest(effective)[:20]
        require(run_id not in runs, f"Run identity collision: {run_id}")
        runs[run_id] = effective
        ids[previous] = run_id
    plan["runs"] = runs
    for group in plan["groups"]:
        for cell in group["cells"]:
            for rep in cell["repetitions"]:
                rep["runs"] = {protocol: ids[run_id] for protocol, run_id in rep["runs"].items()}
    plan["batches"] = {batch: [ids[run_id] for run_id in entries] for batch, entries in plan["batches"].items()}



def read_plan(path):
    plan = json.loads(path.read_text())
    require(plan.get("kind") == KIND and plan.get("schemaVersion") == 1, "Unsupported experiment plan")
    digest = plan.get("sha256")
    if digest is not None:
        require(digest == config_digest({key: value for key, value in plan.items() if key != "sha256"}),
                "Frozen plan hash does not match")
    runs = plan["runs"]
    maximum = plan["maxInfrastructureAttempts"]
    require(plan["purpose"] in ("pilot", "primary") and type(maximum) is int and maximum > 0,
            "Invalid plan purpose or attempt budget")
    assignment = [run_id for batch in plan["batches"].values() for run_id in batch]
    paired = {run_id for group in plan["groups"] for cell in group["cells"]
              for rep in cell["repetitions"] for run_id in rep["runs"].values()}
    require(bool(runs) and len(assignment) == len(runs) and set(assignment) == paired == set(runs),
            "Each paired run must belong to exactly one execution batch")
    require(all(run_id == config_digest(effective)[:20] for run_id, effective in runs.items()),
            "Effective run identity does not match")
    if plan["purpose"] == "primary":
        configs = [effective["config"] for effective in runs.values()]
        campaigns = {config.get("primaryCampaign", "") for config in configs}
        require(len(campaigns) == 1 and re.fullmatch(r"[a-f0-9]{64}", next(iter(campaigns)))
                and all(config["topology"] != "SMOKE" and config.get("checkHistory", True) is True
                        and "calibration" not in config for config in configs),
                "Primary entries must share a campaign identity and require checked production runs")
    return plan


def freeze(path, inspect=image_identity):
    plan = read_plan(path)
    require("sha256" not in plan, "Plan is already frozen")
    images = {}
    for effective in plan["runs"].values():
        run_plan = Plan.from_config(effective["config"])
        if run_plan.image not in images:
            images[run_plan.image] = inspect(run_plan.image)
        require(config_digest(effective) == config_digest(run_plan.effective(images[run_plan.image])),
                "An image, network or rendered configuration changed since generation")
    return dict(plan, sha256=config_digest(plan))


def write_new(path, document):
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(document, stream, indent=2, allow_nan=False)
            stream.write("\n")
            stream.flush()
            path.hardlink_to(temporary)
        finally:
            temporary.unlink(missing_ok=True)


def batch_ids(plan, batch):
    if batch is None:
        return list(plan["batches"])
    require(batch in plan["batches"], f"Unknown batch: {batch}")
    return [batch]


def status(plan, results, batch=None):
    rows = []
    for batch_id in batch_ids(plan, batch):
        for run_id in plan["batches"][batch_id]:
            effective = plan["runs"][run_id]
            run = {"id": run_id, "batch": batch_id, "protocol": effective.get("protocol", "raft"),
                   "topology": effective["config"]["topology"], "workload": effective["config"]["workload"],
                   "fault": effective["config"].get("fault")}
            rows.append(run | attempt_status(results, run_id, effective, plan["maxInfrastructureAttempts"],
                                             require_pass=plan["purpose"] == "primary"))
    return rows


def list_batches(plan, results):
    rows = status(plan, results)
    counters = {batch: Counter() for batch in plan["batches"]}
    for row in rows:
        counters[row["batch"]][row["state"]] += 1
    return [{"id": batch, "runs": len(ids), "counts": dict(counters[batch])}
            for batch, ids in plan["batches"].items()]


def execute(plan, results, batch, stop_file, skip_blocked=False):
    require(plan["purpose"] != "primary" or "sha256" in plan, "Freeze the approved primary plan before running")
    names = batch_ids(plan, batch)
    require(len(names) == 1, "Select a batch with --batch")
    for run_id in plan["batches"][names[0]]:
        if stop_file is not None and stop_file.exists():
            print(f"Stopped between runs: {stop_file}", flush=True)
            return
        effective = plan["runs"][run_id]
        require_pass = plan["purpose"] == "primary"
        existing = attempt_status(results, run_id, effective, plan["maxInfrastructureAttempts"], require_pass)
        if skip_blocked and existing["state"] in ("FAILED", "BLOCKED"):
            print(f"{run_id} {existing['state']}: {existing['reason']}", flush=True)
            continue
        print(f"{run_id} {existing['state']} {effective.get('protocol', 'raft')}", flush=True)
        attempt = run_saved(Plan.from_config(effective["config"]), results, plan["maxInfrastructureAttempts"],
                            effective, require_pass, stop_file)
        if attempt is None:
            print(f"Stopped between attempts: {stop_file}", flush=True)
            return
        print(attempt, flush=True)
