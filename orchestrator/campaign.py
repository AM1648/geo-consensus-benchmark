"""Generate and execute independently selectable batches of paired experiments."""
from collections import Counter, defaultdict
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
import json
import math
from pathlib import Path
import random
import re
from tempfile import NamedTemporaryFile

from orchestrator import session
from orchestrator.bench import (NETWORK, PERFORMANCE_WARMUP, PROTOCOLS, Plan, announce, attempt_status, config_digest,
                               image_identity, run_saved)
from orchestrator.calibration import (INCONCLUSIVE_EVIDENCE, INCONCLUSIVE_GENERATOR, METHODOLOGY_NOTE,
                                     SUSTAINABLE, UNSUSTAINABLE, approved_source, calibrate,
                                     calibration_host, calibration_identity, check_reused_trial,
                                     retained_step, retained_trial, trial_plan)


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
    require(type(spec.get("requireCorrectnessPass", False)) is bool, "requireCorrectnessPass must be boolean")
    if "image" in spec:
        require(isinstance(spec["image"], str) and spec["image"].strip(), "Specify a nonempty image")
    if "performanceWarmupSeconds" in spec:
        require(spec["purpose"] == "primary" and spec["performanceWarmupSeconds"] == PERFORMANCE_WARMUP,
                f"Primary performanceWarmupSeconds must be {PERFORMANCE_WARMUP}")
    if "extensionOf" in spec:
        require(spec["purpose"] == "primary" and isinstance(spec["extensionOf"], str)
                and re.fullmatch(r"[a-f0-9]{64}", spec["extensionOf"]),
                "An extension must name the parent frozen primary SHA-256")
    for field in ("batchSize", "maxInfrastructureAttempts"):
        require(type(spec.get(field)) is int and spec[field] > 0, f"{field} must be a positive integer")
    unique_ids(spec["groups"], "Comparison groups")
    suites = spec.get("suiteOrder", [])
    require(isinstance(suites, list) and len(set(suites)) == len(suites)
            and all(isinstance(suite, str) and suite for suite in suites)
            and (not suites or set(suites) == {group.get("suite") for group in spec["groups"]}),
            "suiteOrder must list every named suite once")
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
        if group.get("capacityGrid"):
            require(len(group["cells"]) == 1 and set(protocols) == set(PROTOCOLS)
                    and "rateFraction" not in group and "globalRate" not in group["cells"][0],
                    "A capacity grid needs one baseline cell for all five protocols")
        if "rateFraction" in group:
            fraction = group["rateFraction"]
            require(type(fraction) in (float, int) and 0 < fraction <= 1, "rateFraction must be in (0, 1]")
            require(not any("globalRate" in cell for cell in group["cells"]),
                    "Specify rateFraction or explicit rates for a comparison group")
        for cell in group["cells"]:
            require(cell.keys() <= WORKLOAD | {"id", "topology", "fault", "wpaxosPhaseTwoStrategy",
                                                "diagnosticMeasureEnd"},
                    f"{group['id']}/{cell['id']} contains an unknown cell attribute")
            if "wpaxosPhaseTwoStrategy" in cell or "diagnosticMeasureEnd" in cell:
                require(spec["purpose"] == "pilot" and "globalRate" in cell and spec.get("requireCorrectnessPass"),
                        "Diagnostic cells require a checked fixed-rate pilot")
            fault = cell.get("fault")
            if isinstance(fault, list):
                require(len(fault) == len(repetitions), "Fault schedules need one entry per repetition")
    return spec


def group_base(path, spec, group):
    reference = (path.parent / group.get("baseConfig", spec.get("baseConfig", ""))).resolve()
    require(reference.is_file(), f"{group['id']} needs a baseConfig file")
    config = json.loads(reference.read_text())
    if "image" in spec:
        config["image"] = spec["image"]
    if spec.get("requireCorrectnessPass"):
        config["checkHistory"] = True
    if "networkManifest" in config:
        config["networkManifest"] = str((reference.parent / config["networkManifest"]).resolve())
    else:
        config["networkManifest"] = str(NETWORK)
    require("diagnosticRetryPolicy" not in config, "Diagnostic retries cannot be used for campaigns")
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
            confirm = group.get("calibrationConfirmationSeed", spec.get("calibrationConfirmationSeed"))
            if confirm is not None:
                config["calibrationConfirmationSeed"] = confirm
            yield Plan.from_config(config)


def calibrate_groups(path, names, policy, results, stop_file, reuse=None, *, print_identities=False):
    spec = read_spec(path)
    groups = {group["id"]: group for group in spec["groups"]}
    require(set(names) <= groups.keys(), "Unknown calibration comparison group")
    selected = {}
    for name in dict.fromkeys(names):
        for plan in calibration_cells(path, spec, groups[name]):
            selected.setdefault(config_digest(plan.config), (name, plan))
    environment = None
    for index, (name, plan) in enumerate(selected.values(), 1):
        if stop_file is not None and stop_file.exists():
            if not print_identities:
                session.mark("PAUSED")
            return
        if environment is None:
            environment = calibration_host(plan, results)
        if print_identities:
            identity = calibration_identity(plan, policy, environment)
            print(json.dumps({"identity": config_digest(identity), "definition": identity}))
            continue
        announce(f"Cell {index}/{len(selected)} | {name} | {plan.protocol} {plan.config['topology']} "
                 f"| {plan.config['workload']}")
        announce(str(calibrate(plan, policy, results, stop_file, environment, reuse)))


def calibration_capacity(plan, results, identity, approval=None):
    key = config_digest(identity)
    policy = identity["policy"]
    artifact = results.resolve() / "calibration" / key
    direct = approval and approval["mode"] == "capacity" and not (artifact / "capacity.json").is_file()
    if approval and (direct or approval["mode"] == "trials"):
        source, original = approved_source(results, identity, approval)
    if direct:
        artifact = source
    source_key = artifact.name
    require((artifact / "capacity.json").is_file(),
            f"No validated capacity for {plan.protocol} {plan.config['workload']}: {artifact}")
    capacity = json.loads((artifact / "capacity.json").read_text())
    require(capacity.get("status") == "VALIDATED" and capacity.get("calibrationIdentity") == source_key
            and config_digest(json.loads((artifact / "identity.json").read_text())) == source_key,
            f"Capacity identity or verdict is invalid: {artifact}")
    evidence = json.loads((artifact / "measurements.json").read_text())
    require(evidence, f"Missing calibration steps: {artifact}")
    confirmations = []
    reused = []
    for index, row in enumerate(evidence):
        attempt = Path(row["attempt"])
        stage = row["stage"]
        if row.get("reuse"):
            require(approval and approval["mode"] == "trials" and row["reuse"] == approval
                    and f"{attempt.parent.name}/{attempt.name}" in approval["attempts"],
                    f"Supply the original explicit trial reuse approval: {attempt}")
            expected = trial_plan(plan, identity, index, stage, row["concurrencyPerRegion"],
                                  row["offeredRate"]).effective(identity["base"]["image"])
            refreshed = check_reused_trial(results, attempt, approval, identity, original, expected)
            require(refreshed["validation"] == row["validation"], f"Reused trial verdict changed: {attempt}")
            effective = expected
            reused.append(str(attempt))
        else:
            effective = retained_step(results, attempt, source_key, original["policy"] if direct else policy, stage)
            retained_trial(attempt, effective)
            if direct:
                expected = trial_plan(plan, identity, index, stage, row.get("concurrencyPerRegion"),
                                      row["offeredRate"]).effective(identity["base"]["image"])
                observed = check_reused_trial(results, attempt, approval, identity, original, expected)
                # Revalidate under current measurement and acceptance rules. Preserve the capacity claim
                # only if its passing rate, bounds and independent confirmation still hold.
                if stage.startswith("open-loop-"):
                    row = dict(row, validation=observed["validation"])
                else:
                    require(observed["validation"]["classification"] not in
                            (INCONCLUSIVE_EVIDENCE, INCONCLUSIVE_GENERATOR),
                            f"Closed-loop evidence is inconclusive under current criteria: {attempt}")
                reused.append(str(attempt))
        if stage == "open-loop-confirmation":
            confirmations.append((row, effective))
        evidence[index] = row
    rate = capacity["sustainableOfferedRate"]
    search = [row for row in evidence if row["stage"] == "open-loop-validation"]
    rejected = [row for row, _ in confirmations[:-1]]
    rejected_rates = [row["offeredRate"] for row in rejected]
    classification = lambda row: row.get("validation", {}).get("classification")
    passing = {row["offeredRate"] for row in search if classification(row) == SUSTAINABLE}
    require(type(rate) in (int, float) and math.isfinite(rate) and rate > 0
            and (not direct or policy["minimumRate"] <= rate <= policy["maximumRate"])
            and rate == max(passing.difference(rejected_rates), default=None),
            f"Invalid sustainable rate: {artifact}")
    require(1 <= len(confirmations) <= 3, f"Missing or excessive independent rate confirmations: {artifact}")
    require(rejected_rates == sorted(set(rejected_rates), reverse=True)
            and all(row["offeredRate"] > rate and row["offeredRate"] in passing
                    and classification(row) == UNSUSTAINABLE for row in rejected),
            f"Invalid rejected confirmation sequence: {artifact}")
    for index, (confirmed, effective) in enumerate(confirmations):
        trial = effective["config"]
        require(confirmed["offeredRate"] == trial["workload"]["globalRate"]
                and trial["workload"]["seed"] == identity["confirmationWorkloadSeed"]
                and trial["environmentSeed"] == plan.environment_seed
                and (plan.wpaxos or effective["requestedInitialLeader"] == plan.preferred)
                and (index < len(rejected) or confirmed["offeredRate"] == rate
                     and classification(confirmed) == SUSTAINABLE),
                f"Invalid independent rate confirmation: {artifact}")
    bound = min((row for row in search + rejected if classification(row) == UNSUSTAINABLE
                 and row["offeredRate"] > rate), key=lambda row: row["offeredRate"], default=None)
    failed = bound["offeredRate"] if bound else None
    require(failed == capacity.get("failedUpperBound"), f"Invalid failing upper bound: {artifact}")
    record = {"protocol": plan.protocol, "passing": rate, "failedUpperBound": failed,
              "failedUpperBoundReason": bound["validation"].get("failureMode") if bound else None}
    if reused:
        record["reuse"] = dict(approval, sourceCalibration=str(source), evidenceAttempts=reused,
                               scope={"protocol": plan.protocol, "topology": plan.config["topology"],
                                      "workload": plan.config["workload"]})
    return record


def capacity_records(path, spec, group, policy, results, environment, reuse=None):
    records = {}
    for plan in calibration_cells(path, spec, group):
        identity = calibration_identity(plan, policy, environment)
        key = config_digest(identity)
        if key not in records:
            records[key] = calibration_capacity(plan, results, identity, (reuse or {}).get(key))
    return records


def shared_grid(records):
    bounds = [(Decimal(str(row["passing"])),
               None if row["failedUpperBound"] is None else Decimal(str(row["failedUpperBound"])))
              for row in records.values()]
    low, high = min(passing for passing, _ in bounds), max(passing for passing, _ in bounds)
    items = []

    def candidate(label, value, anchor=False, round_up=False):
        rounded = max(1, int(value.to_integral_value(rounding=ROUND_CEILING if round_up else ROUND_FLOOR)))
        items.append({"candidate": label, "unroundedRate": str(value), "roundedRate": rounded, "anchor": anchor})

    candidate("minimum-quarter", low * Decimal(".25"))
    candidate("minimum-half", low * Decimal(".50"))
    for row in sorted(records.values(), key=lambda row: row["protocol"]):
        candidate(row["protocol"], Decimal(str(row["passing"])), anchor=True)
    candidate("maximum-half", high * Decimal(".50"))
    candidate("maximum-125-percent", high * Decimal("1.25"), anchor=True, round_up=True)

    def equivalent(a, b):
        low, high = sorted((a, b))
        return 10 * (high - low) <= low and not any(
            low <= passing < high or failed is not None and low < failed <= high for passing, failed in bounds)

    retained = set()
    for item in sorted(items, key=lambda row: (not row["anchor"], row["roundedRate"])):
        rate = item["roundedRate"]
        nearby = [other for other in retained if equivalent(rate, other)] if not item["anchor"] else []
        if rate in retained:
            item.update(keptRate=rate, decision="exact")
        elif nearby:
            item.update(keptRate=min(nearby, key=lambda other: (abs(rate - other), other)), decision="nearby")
        else:
            retained.add(rate)
            item.update(keptRate=rate, decision="retained")
    return {"rates": sorted(retained), "candidates": items, "capacityBounds": records}


def pack_batches(blocks, suites, order_seed, batch_size):
    rng = random.Random(order_seed)
    assigned = set()
    batches = {}
    batch_suites = {}
    for suite in suites:
        rng.shuffle(blocks[suite])
        chunks = [[]]
        for block in blocks[suite]:
            rng.shuffle(block)
            new = [run_id for run_id in block if run_id not in assigned]
            if chunks[-1] and new and len(chunks[-1]) + len(new) > batch_size:
                chunks.append([])
            chunks[-1].extend(new)
            assigned.update(new)
        for chunk in filter(None, chunks):
            batch = f"batch-{len(batches) + 1:03d}"
            batches[batch] = chunk
            if suite is not None:
                batch_suites[batch] = suite
    return batches, batch_suites


def experiment(base, cell, group, protocol, rep, index, spec):
    config = configured(base, cell, protocol, rep["seed"])
    for key in ("wpaxosPhaseTwoStrategy", "diagnosticMeasureEnd"):
        if key in cell:
            config[key] = cell[key]
    fault = cell.get("fault", base.get("fault", {"kind": "none"}))
    if isinstance(fault, list):
        fault = fault[index]
    if fault["kind"] == "targeted":
        fault = {"kind": "leader-owner-crash"}
    config["fault"] = fault
    if protocol == "wpaxos":
        return Plan.from_config(config)
    # Pair centralized protocols across both cells and repetitions. Rotate regions first.
    config.pop("initialLeader", None)
    if spec["purpose"] == "primary":
        config["requireInitialLeader"] = True
    plan = Plan.from_config(config)
    order_seed = spec["orderSeed"]
    rng = random.Random(f"{order_seed}:{config['topology']}")
    region = plan.regions[(rng.randrange(len(plan.regions)) + index) % len(plan.regions)]
    eligible = [member["id"] for member in plan.members if member["region"] == region]
    rng = random.Random(f"{group.get('leaderSeed', order_seed)}:{rep['seed']}:{region}")
    config["initialLeader"] = rep.get("initialLeader", rng.choice(eligible))
    return Plan.from_config(config)


def generate(path, results, policy=None, inspect=image_identity, reuse=None):
    spec = read_spec(path)
    images = {}
    unique = {}
    groups = []
    blocks = defaultdict(list)
    suites = spec.get("suiteOrder", [])
    environment = None
    for source in spec["groups"]:
        base = group_base(path, spec, source)
        group = {"id": source["id"], "cells": []}
        groups.append(group)
        cells = source["cells"]
        suite = source.get("suite") if suites else None
        if suite is not None:
            group["suite"] = suite
        if "rateFraction" in source or source.get("capacityGrid"):
            require(policy is not None, "Capacity-based rates require the calibration --policy")
            if environment is None:
                environment = calibration_host(next(calibration_cells(path, spec, source)), results)
            records = capacity_records(path, spec, source, policy, results, environment, reuse)
            approvals = [record["reuse"] for record in records.values() if "reuse" in record]
            if approvals:
                group["calibrationReuse"] = approvals
            if source.get("capacityGrid"):
                grid = shared_grid(records)
                group["rateSelection"] = grid
                cells = [dict(cells[0], id=f"rate-{rate}", globalRate=rate) for rate in grid["rates"]]
            else:
                rates = {key: row["passing"] for key, row in records.items()}
                fraction = source["rateFraction"]
                rate = math.floor(Decimal(str(fraction)) * Decimal(str(min(rates.values()))))
                require(rate > 0, "The listed capacities do not support a positive group rate")
                group["rateSelection"] = {"fraction": fraction, "offeredRate": rate, "capacities": rates}
                cells = [dict(cell, globalRate=rate) for cell in cells]
        protocols = source.get("protocols", PROTOCOLS)
        for cell in cells:
            output = {"id": cell["id"], "repetitions": []}
            group["cells"].append(output)
            for index, rep in enumerate(source.get("repetitions", spec.get("repetitions"))):
                pair = {"id": rep["id"], "seed": rep["seed"], "runs": {}}
                output["repetitions"].append(pair)
                for protocol in protocols:
                    plan = experiment(base, cell, source, protocol, rep, index, spec)
                    if spec["purpose"] == "primary":
                        require("wpaxosPhaseTwoStrategy" not in plan.config, "Phase 2 diagnostics require a pilot")
                        plan.validate_primary_timing()
                        require(not plan.smoke and "diagnosticMeasureEnd" not in plan.config
                                and plan.config.get("checkHistory", True) is True,
                                "Primary entries require a production topology and history checking")
                    if plan.image not in images:
                        images[plan.image] = inspect(plan.image)
                    effective = plan.effective(images[plan.image])
                    run_id = config_digest(effective)[:20]
                    require(run_id not in unique or config_digest(unique[run_id]) == config_digest(effective),
                            f"Run identity collision: {run_id}")
                    unique[run_id] = effective
                    pair["runs"][protocol] = run_id
                blocks[suite].append(sorted(pair["runs"].values()))
    batches, batch_suites = pack_batches(blocks, suites or [None], spec["orderSeed"], spec["batchSize"])
    plan = {"kind": KIND, "schemaVersion": 1, "purpose": spec["purpose"], "orderSeed": spec["orderSeed"],
            "maxInfrastructureAttempts": spec["maxInfrastructureAttempts"], "groups": groups,
            "runs": unique, "batches": batches,
            **({"requireCorrectnessPass": True} if spec.get("requireCorrectnessPass") else {}),
            **({"suiteOrder": suites, "batchSuites": batch_suites} if suites else {}),
            **({"extensionOf": spec["extensionOf"]} if "extensionOf" in spec else {}),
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
    require(all("diagnosticRetryPolicy" not in r["config"] for r in runs.values()),
            "Diagnostic retries cannot be used for campaigns")
    if plan.get("requireCorrectnessPass"):
        require(all(r["config"].get("checkHistory") is True for r in runs.values()),
                "A required correctness verdict needs history checking")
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
                        and "calibration" not in config and "diagnosticMeasureEnd" not in config
                        and "wpaxosPhaseTwoStrategy" not in config for config in configs),
                "Primary entries must share a campaign identity and require checked production runs")
    return plan


def freeze(path, inspect=image_identity):
    plan = read_plan(path)
    require("sha256" not in plan, "Plan is already frozen")
    images = {}
    for effective in plan["runs"].values():
        run_plan = Plan.from_effective(effective)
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


def batch_ids(plan, batch, suite=None):
    if suite is not None:
        require(suite in plan.get("suiteOrder", []), f"Unknown suite: {suite}")
    available = [name for name in plan["batches"]
                 if suite is None or plan.get("batchSuites", {}).get(name) == suite]
    if batch is None:
        return available
    require(batch in available, f"Unknown batch in the selection: {batch}")
    return [batch]


def requires_pass(plan):
    return plan["purpose"] == "primary" or plan.get("requireCorrectnessPass", False)


def status(plan, results, batch=None, suite=None):
    rows = []
    for batch_id in batch_ids(plan, batch, suite):
        for run_id in plan["batches"][batch_id]:
            effective = plan["runs"][run_id]
            run = {"id": run_id, "batch": batch_id, "suite": plan.get("batchSuites", {}).get(batch_id), "protocol": effective.get("protocol", "raft"),
                   "topology": effective["config"]["topology"], "workload": effective["config"]["workload"],
                   "fault": effective["config"].get("fault")}
            if "phaseTwo" in effective.get("wpaxos", {}):
                run["phaseTwo"] = effective["wpaxos"]["phaseTwo"]
            rows.append(run | attempt_status(results, run_id, effective, plan["maxInfrastructureAttempts"],
                                             require_pass=requires_pass(plan)))
    return rows


def list_batches(plan, results, suite=None):
    rows = status(plan, results, suite=suite)
    counters = {batch: Counter() for batch in plan["batches"]}
    for row in rows:
        counters[row["batch"]][row["state"]] += 1
    return [{"id": batch, "suite": plan.get("batchSuites", {}).get(batch),
             "runs": len(plan["batches"][batch]), "counts": dict(counters[batch])}
            for batch in batch_ids(plan, None, suite)]


def execute(plan, results, batch, stop_file, skip_blocked=False, suite=None):
    require_pass = requires_pass(plan)
    require(not require_pass or plan.get("sha256"), "Freeze the checked plan before running")
    names = batch_ids(plan, batch, suite)
    require(suite is not None or len(names) == 1, "Select a suite or batch")
    first = plan.get("suiteOrder", [None])[0]
    if first is not None and any(plan["batchSuites"][name] != first for name in names):
        pending = [row for row in status(plan, results, suite=first) if row["state"] != "COMPLETED"]
        require(not pending, f"Complete {first} before running later suites ({len(pending)} outstanding)")
    total = sum(len(plan["batches"][name]) for name in names)
    completed = 0
    for batch_name in names:
        batch_runs = plan["batches"][batch_name]
        label = plan.get("batchSuites", {}).get(batch_name, "pilot")
        for index, run_id in enumerate(batch_runs, 1):
            if stop_file is not None and stop_file.exists():
                session.mark("PAUSED")
                announce(f"Stopped between runs: {stop_file}")
                return
            completed += 1
            effective = plan["runs"][run_id]
            config = effective["config"]
            existing = attempt_status(results, run_id, effective, plan["maxInfrastructureAttempts"], require_pass)
            announce(f"{label} | {batch_name} {index}/{len(batch_runs)} | run {completed}/{total} | "
                     f"{config.get('protocol', 'raft')} {config['topology']} | {config['workload']} | {run_id}")
            if "phaseTwo" in effective.get("wpaxos", {}):
                announce(f"  Phase 2 {effective['wpaxos']['phaseTwo']} | {config['fault']}")
            if skip_blocked and existing["state"] in ("FAILED", "BLOCKED"):
                announce(f"  skipped {existing['state']}: {existing['reason']}")
                continue
            if existing["state"] == "COMPLETED":
                completed_attempt = existing["completed"]
                session.record_reuse(completed_attempt["attempt"], {k: completed_attempt[k] for k in ("recheck",)
                                                                    if k in completed_attempt})
                announce(f"  reused completed attempt: {existing['completed']['attempt']}")
                continue
            attempt = run_saved(Plan.from_effective(effective), results, plan["maxInfrastructureAttempts"],
                                effective, require_pass, stop_file)
            if attempt is None:
                announce(f"Stopped between attempts: {stop_file}")
                return
            announce(f"  completed: {attempt}")
