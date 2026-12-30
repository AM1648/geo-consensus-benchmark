"""Rebuild cumulative campaign tables and figures from retained run evidence."""
from collections import Counter, defaultdict
import csv
from itertools import combinations
import os
from pathlib import Path
import random
import statistics
from tempfile import NamedTemporaryFile
import xml.etree.ElementTree as ET

from orchestrator.bench import PROTOCOLS, TARGET_FAULTS, json_write
from orchestrator.campaign import status
from orchestrator.report import summarize


METRICS = ("completionThroughputPerSecond", "p50LatencyMs", "p95LatencyMs", "p99LatencyMs", "successRate")
ELIGIBILITY = ("executionCompleted", "correctnessEligible", "generatorScheduling", "capacityRejections",
               "performanceEligible", "exclusionReason")
REQUEST_COLUMNS = ("nominalOfferedPerSecond", "scheduledArrivals", "scheduledPerSecond", "issuedRequests",
                   "issuedPerSecond", "successes", "protocolTimeouts", "protocolRejections", "timeoutRate",
                   "rejectionRate", "pendingIssuedAtMeasurementEnd", "unresolved", *METRICS)


def distribution(values):
    if not values:
        return None
    low, _, high = statistics.quantiles(values, n=4, method="inclusive") if len(values) > 1 else values * 3
    return {"median": statistics.median(values), "q1": low, "q3": high}


def paired_delta(values):
    if not values:
        return None
    if len(values) == 1:
        return {"medianDelta": values[0], "bootstrap95": None}
    rng = random.Random(0)
    estimates = sorted(statistics.median(rng.choices(values, k=len(values))) for _ in range(1000))
    return {"medianDelta": statistics.median(values), "bootstrap95": [estimates[24], estimates[974]]}


def classify(row, effective):
    measurement = row.get("measurement", {})
    generator = measurement.get("generator") or {}
    # summarize() applies the existing scheduler threshold. A regional journal
    # with no measurement samples cannot supply a regional p99.
    expected = {member["region"] for member in effective["members"]}
    sampled = {item["region"] for item in measurement.get("regional", [])
               if item.get("schedulerP99LagNs") is not None}
    health = generator.get("schedulingHealthy")
    if (type(health) is not bool or generator.get("missingRegions") != []
            or generator.get("worstRegionalSchedulerP99LagNs") is None
            or generator.get("expiredBeforeSend") is None or not expected or not expected <= sampled):
        scheduling = "INSUFFICIENT_EVIDENCE"
    else:
        scheduling = "HEALTHY" if health else "SCHEDULING_LIMIT"
    passed = row.get("correctness") == "PASS" and row["state"] == "COMPLETED"
    reason = None
    if "evidence" not in row:
        reason = row["state"]
    elif not passed:
        reason = row.get("reason") or "CORRECTNESS_NOT_APPROVED"
    elif scheduling != "HEALTHY":
        reason = "GENERATOR_" + scheduling
    row.update(executionCompleted="evidence" in row, correctnessEligible=passed,
               generatorScheduling=scheduling, capacityRejections=generator.get("capacityRejections"),
               performanceEligible=reason is None, exclusionReason=reason)


def eligible(row):
    return row["performanceEligible"]


def recovery_counts(rows):
    results = {"sinceInjection": Counter(), "sinceHealing": Counter(), "replicaCatchUp": Counter()}
    for row in rows:
        recovery = row["measurement"].get("recovery")
        if not recovery:
            continue
        service = recovery.get("regions", {}).get("all", {})
        results["sinceInjection"][service.get("status", "UNDEFINED")] += 1
        results["sinceHealing"][service.get("postHeal", {}).get("status", "UNDEFINED")] += 1
        for observation in (recovery.get("catchUpMonoNs") or {}).values():
            results["replicaCatchUp"]["CENSORED" if observation is None else "OBSERVED"] += 1
    return {key: dict(counts) for key, counts in results.items()}


def load_measurements(rows, summarize_run):
    for row in rows:
        # Keep descriptive evidence visible even when a later verdict blocks admission.
        completed = row.get("completed") or next(
            (attempt for attempt in reversed(row["attempts"]) if attempt["status"] == "COMPLETED"), None)
        if completed is None:
            continue
        row["evidence"] = completed["attempt"]
        row["correctness"] = "PASS" if completed.get("recheck") else completed.get("correctness")
        try:
            summary, _ = summarize_run(Path(completed["attempt"]))
            cohort = next(item for item in summary["cohorts"] if item["operation"] == item["region"] == "all")
            percentiles = {f"{name}LatencyMs": None if value is None else value / 1e6
                           for name, value in ((p, cohort["latency"].get(p + "Ns")) for p in ("p50", "p95", "p99"))}
            row["measurement"] = {**cohort, **percentiles, "recovery": summary.get("recovery"),
                                  "faultTarget": summary.get("faultTarget"),
                                  "generator": summary.get("generator"), "resources": summary.get("resources"),
                                  "serviceObservation": summary.get("serviceObservation"),
                                  "leadership": summary.get("leadership"), "wpaxos": summary.get("wpaxos"),
                                  "regional": [item for item in summary["cohorts"]
                                               if item["operation"] == "all" and item["region"] != "all"],
                                  "sampledPeerBytesPerSuccess": summary.get("traffic", {}).get(
                                      "sampledPeerBytesPerSuccess")}
        except (OSError, ValueError, KeyError, TypeError, StopIteration, csv.Error) as failure:
            row["reportError"] = f"{type(failure).__name__}: {failure}"


def treatment(group, cell, protocol, observations):
    all_rows = list(observations.values())
    rows = [row for row in all_rows if eligible(row)]
    completed = sum(row["executionCompleted"] for row in all_rows)
    return {"group": group, "cell": cell, "protocol": protocol, "expected": len(all_rows),
            "completed": completed, "eligible": len(rows), "excluded": completed - len(rows),
            "state": "COMPLETE" if len(rows) == len(all_rows) else "PARTIAL",
            "runStates": dict(Counter(row["state"] for row in all_rows)),
            "metrics": {metric: distribution([row["measurement"][metric] for row in rows
                                               if row["measurement"].get(metric) is not None]) for metric in METRICS},
            "recovery": recovery_counts(rows)}


def comparison(group, left, right, treatments):
    first, second = treatments[left], treatments[right]
    expected = first.keys() & second.keys()
    common = [rep for rep in sorted(expected) if eligible(first[rep]) and eligible(second[rep])]
    estimates = {}
    for metric in METRICS:
        pairs = [(first[rep]["measurement"].get(metric), second[rep]["measurement"].get(metric)) for rep in common]
        deltas = [b - a for a, b in pairs if a is not None and b is not None]
        estimates[metric] = {"samples": len(deltas), "delta": paired_delta(deltas)}
    return {"group": group, "leftCell": left[0], "leftProtocol": left[1], "rightCell": right[0],
            "rightProtocol": right[1], "expectedPairs": len(expected), "observedPairs": len(common),
            "excludedPairs": sum(first[r]["executionCompleted"] and second[r]["executionCompleted"]
                                 for r in expected) - len(common),
            "state": "COMPLETE" if common and len(common) == len(expected) else "PARTIAL", "metrics": estimates}


def comparisons(plan, by_id):
    groups = []
    summaries = []
    pairs = []
    for group in plan["groups"]:
        treatments = {}
        for cell in group["cells"]:
            for rep in cell["repetitions"]:
                for protocol, run_id in rep["runs"].items():
                    treatments.setdefault((cell["id"], protocol), {})[rep["id"]] = by_id[run_id]
        rows = [treatment(group["id"], *labels, observations) for labels, observations in treatments.items()]
        summaries.extend(rows)
        groups.append({"id": group["id"], "suite": group.get("suite"), "rateSelection": group.get("rateSelection"),
                       "state": "COMPLETE" if all(r["state"] == "COMPLETE" for r in rows)
                       else "PARTIAL",
                       **{key: sum(r[key] for r in rows) for key in ("completed", "eligible", "excluded", "expected")}})
        for left, right in combinations(treatments, 2):
            if left[0] != right[0] and left[1] != right[1]:
                continue
            if left[1] != right[1] and any(
                    row["fault"]["kind"] in TARGET_FAULTS
                    for observations in (treatments[left], treatments[right]) for row in observations.values()):
                continue
            pairs.append(comparison(group["id"], left, right, treatments))
    return groups, summaries, pairs


def write_csv(path, columns, rows):
    with NamedTemporaryFile(mode="w", newline="", dir=path.parent, delete=False) as target:
        writer = csv.DictWriter(target, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    os.replace(target.name, path)


def draw(path, rows, metric, label, partial):
    svg = ET.Element("svg", xmlns="http://www.w3.org/2000/svg", viewBox="0 0 760 278", role="img")
    ET.SubElement(svg, "title").text = label
    ET.SubElement(svg, "rect", x="0", y="0", width="760", height="278", fill="#ffffff")
    ET.SubElement(svg, "text", x="24", y="30", fill="#142237", **{"font-size": "19"}).text = label
    observations = [row for row in rows if eligible(row) and row["measurement"][metric] is not None]
    maximum = max((row["measurement"][metric] for row in observations), default=0) or 1
    for step in range(6):
        x = 170 + 105 * step
        ET.SubElement(svg, "line", x1=str(x), x2=str(x), y1="58", y2="214", stroke="#e0e6ee")
        ET.SubElement(svg, "text", x=str(x), y="236", **{"text-anchor": "middle"}).text = f"{maximum * step / 5:.3g}"
    for i, protocol in enumerate(PROTOCOLS):
        y = 71 + 33 * i
        ET.SubElement(svg, "text", x="155", y=str(y + 4), **{"text-anchor": "end"}).text = protocol
        for row in observations:
            if row["protocol"] != protocol:
                continue
            value = row["measurement"][metric]
            point = ET.SubElement(svg, "circle", cx=f"{170 + 525 * value / maximum:.2f}",
                                  cy=str(y + int(row["id"][-2:], 16) % 17 - 8), r="3.5",
                                  fill="#285a93", opacity="0.72")
            ET.SubElement(point, "title").text = f"{row['id']}  {row['topology']}  {value:.3g}"
    note = "Partial campaign" if partial else "Complete campaign"
    if not observations:
        note += " · no eligible observations"
    ET.SubElement(svg, "text", x="24", y="263", fill="#566575").text = note + " · one point per eligible run"
    with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        ET.ElementTree(svg).write(stream, encoding="utf-8", xml_declaration=True)
    os.replace(stream.name, path)


def performance_rows(plan, by_id):
    return [{"group": group["id"], "cell": cell["id"], "repetition": rep["id"],
             "admitted": eligible(by_id[run_id]), **{key: by_id[run_id][key] for key in ELIGIBILITY},
             **by_id[run_id]["workload"],
             **by_id[run_id].get("measurement", {}), "runId": run_id,
             "protocol": protocol, "state": by_id[run_id]["state"],
             "correctness": by_id[run_id].get("correctness")}
            for group in plan["groups"] if group.get("suite") == "S1"
            for cell in group["cells"] for rep in cell["repetitions"]
            for protocol, run_id in rep["runs"].items()]


def draw_performance(path, rows):
    svg = ET.Element("svg", xmlns="http://www.w3.org/2000/svg", viewBox="0 0 760 590", role="img")
    ET.SubElement(svg, "title").text = "T1 latency-throughput curves with success rates"
    ET.SubElement(svg, "rect", x="0", y="0", width="760", height="590", fill="#ffffff")
    colors = ("#1e59a0", "#a53927", "#148062", "#783d86", "#8c5c00")
    labels = (("completionThroughputPerSecond", "Successful throughput (ops/s) vs nominal offered load"),
              ("p95LatencyMs", "Successful operations p95 (ms) vs achieved throughput"),
              ("successRate", "Arrival-cohort success fraction vs nominal offered load"))
    rates = sorted({row["globalRate"] for row in rows})
    achieved = defaultdict(list)
    for row in rows:
        if row["admitted"]:
            achieved[(row["protocol"], row["globalRate"])].append(row["completionThroughputPerSecond"])
    medians = {key: statistics.median(values) for key, values in achieved.items()}
    for panel, (metric, label) in enumerate(labels):
        top = 38 + 166 * panel
        ET.SubElement(svg, "text", x="14", y=str(top - 12)).text = label
        points = defaultdict(list)
        for row in rows:
            if row["admitted"] and row.get(metric) is not None:
                points[(row["protocol"], row["globalRate"])].append(row[metric])
        values = {key: statistics.median(samples) for key, samples in points.items()}
        maximum = 1 if metric == "successRate" else (max(values.values(), default=0) or 1)
        x_max = (max(medians.values(), default=0) or 1) if metric == "p95LatencyMs" else max(rates)
        factor = 640 / x_max
        for tick in range(6):
            ET.SubElement(svg, "text", x=str(58 + 128 * tick), y=str(top + 122),
                          **{"text-anchor": "middle", "font-size": "12"}).text = f"{x_max * tick / 5:.3g}"
        for tick in range(3):
            y = top + 50 * tick
            ET.SubElement(svg, "line", x1="58", x2="698", y1=str(y), y2=str(y), stroke="#d7dee8")
            ET.SubElement(svg, "text", x="52", y=str(y + 4), **{"text-anchor": "end",
                          "font-size": "12"}).text = f"{maximum * (1 - tick / 2):.3g}"
        for protocol, color in zip(PROTOCOLS, colors):
            previous = None
            for rate in rates:
                value = values.get((protocol, rate))
                if value is None:
                    previous = None
                    continue
                x_value = medians[(protocol, rate)] if metric == "p95LatencyMs" else rate
                x, y = str(58 + factor * x_value), str(top + 100 * (1 - value / maximum))
                if previous is not None:
                    ET.SubElement(svg, "line", x1=previous[0], y1=previous[1], x2=x, y2=y, stroke=color)
                point = ET.SubElement(svg, "circle", cx=x, cy=y, r="3", fill=color)
                ET.SubElement(point, "title").text = f"{protocol}, {rate} offered ops/s, {value:.3g}"
                previous = x, y
    ET.SubElement(svg, "text", x="378", y="518", **{"text-anchor": "middle"}).text = (
        "Lines follow increasing nominal load. Gaps indicate missing observations.")
    for index, (protocol, color) in enumerate(zip(PROTOCOLS, colors)):
        ET.SubElement(svg, "text", x=str(16 + 148 * index), y="544", fill=color,
                      **{"font-size": "13"}).text = protocol
    caption = "Partial observations · medians of eligible repetitions" if not all(
        row["admitted"] for row in rows) else "Medians across eligible repetitions"
    ET.SubElement(svg, "text", x="16", y="572", **{"font-size": "13"}).text = caption
    with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        ET.ElementTree(svg).write(stream, encoding="utf-8", xml_declaration=True)
    os.replace(stream.name, path)


def campaign_report(plan, results, output, summarize_run=summarize):
    rows = status(plan, results)
    load_measurements(rows, summarize_run)
    for row in rows:
        classify(row, plan["runs"][row["id"]])
    by_id = {row["id"]: row for row in rows}
    groups, treatments, pairs = comparisons(plan, by_id)
    partial = any(group["state"] == "PARTIAL" for group in groups)
    report = {"schemaVersion": 1, "planSha256": plan.get("sha256"), "purpose": plan["purpose"],
              "state": "PARTIAL" if partial else "COMPLETE", "groups": groups,
              "extensionOf": plan.get("extensionOf"),
              "treatments": treatments, "pairedComparisons": pairs, "runs": rows}
    output.mkdir(parents=True, exist_ok=True)
    json_write(output / "campaign.json", report)
    write_csv(output / "runs.csv", ("id", "batch", "suite", "state", "protocol", "topology", "kind", "seed",
                                    "globalRate", "readPercent", "distribution", "zipfExponent", "keys",
                                    "locality", *REQUEST_COLUMNS, "serviceObservation",
                                    *ELIGIBILITY, "correctness", "evidence", "reason", "reportError"),
              [row | row["workload"] | (row["fault"] or {}) | row.get("measurement", {}) for row in rows])
    write_csv(output / "groups.csv", ("id", "suite", "state", "completed", "eligible", "excluded", "expected"), groups)
    write_csv(output / "paired-comparisons.csv",
              ("group", "leftCell", "leftProtocol", "rightCell", "rightProtocol", "state",
               "expectedPairs", "observedPairs", "excludedPairs", "metric", "samples", "medianDelta", "bootstrap95"),
              [pair | {"metric": name, "samples": data["samples"]} | (data["delta"] or {})
               for pair in pairs for name, data in pair["metrics"].items()])
    draw(output / "throughput.svg", rows, METRICS[0], "Completion throughput (ops/s)", partial)
    draw(output / "latency-p95.svg", rows, METRICS[1], "Per-run p95 latency (ms)", partial)
    curves = performance_rows(plan, by_id)
    if curves:
        write_csv(output / "latency-throughput.csv",
                  ("group", "cell", "repetition", "runId", "admitted", "protocol", "state",
                   "correctness", *ELIGIBILITY, "serviceObservation", "globalRate", *REQUEST_COLUMNS), curves)
        draw_performance(output / "latency-throughput.svg", curves)
    return report
