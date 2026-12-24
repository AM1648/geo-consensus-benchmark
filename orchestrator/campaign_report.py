"""Rebuild cumulative campaign tables and figures from retained run evidence."""
from collections import Counter
import csv
from itertools import combinations
import os
from pathlib import Path
import random
import statistics
from tempfile import NamedTemporaryFile
import xml.etree.ElementTree as ET

from orchestrator.bench import PROTOCOLS, json_write
from orchestrator.campaign import status
from orchestrator.report import summarize


METRICS = ("completionThroughputPerSecond", "p95LatencyMs")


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


def eligible(row):
    return row["state"] == "COMPLETED" and "measurement" in row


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
            latency = cohort["latency"]["p95Ns"]
            row["measurement"] = {**cohort, "p95LatencyMs": latency / 1e6 if latency is not None else None,
                                  "recovery": summary.get("recovery"),
                                  "sampledPeerBytesPerSuccess": summary.get("traffic", {}).get(
                                      "sampledPeerBytesPerSuccess")}
        except (OSError, ValueError, KeyError, TypeError, StopIteration, csv.Error) as failure:
            row["reportError"] = f"{type(failure).__name__}: {failure}"


def treatment(group, cell, protocol, observations):
    all_rows = list(observations.values())
    rows = [row for row in all_rows if eligible(row)]
    return {"group": group, "cell": cell, "protocol": protocol, "expected": len(all_rows),
            "completed": len(rows), "state": "COMPLETE" if len(rows) == len(all_rows) else "PARTIAL",
            "runStates": dict(Counter(row["state"] for row in all_rows)),
            "metrics": {metric: distribution([row["measurement"][metric] for row in rows
                                               if row["measurement"][metric] is not None]) for metric in METRICS},
            "recovery": recovery_counts(rows)}


def comparison(group, left, right, treatments):
    first, second = treatments[left], treatments[right]
    expected = first.keys() & second.keys()
    common = [rep for rep in sorted(expected) if eligible(first[rep]) and eligible(second[rep])]
    estimates = {}
    for metric in METRICS:
        pairs = [(first[rep]["measurement"][metric], second[rep]["measurement"][metric]) for rep in common]
        deltas = [b - a for a, b in pairs if a is not None and b is not None]
        estimates[metric] = {"samples": len(deltas), "delta": paired_delta(deltas)}
    return {"group": group, "leftCell": left[0], "leftProtocol": left[1], "rightCell": right[0],
            "rightProtocol": right[1], "expectedPairs": len(expected), "observedPairs": len(common),
            "state": "COMPLETE" if len(common) == len(expected) else "PARTIAL", "metrics": estimates}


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
        groups.append({"id": group["id"], "state": "COMPLETE" if all(r["state"] == "COMPLETE" for r in rows)
                       else "PARTIAL",
                       "completed": sum(r["completed"] for r in rows), "expected": sum(r["expected"] for r in rows)})
        for left, right in combinations(treatments, 2):
            if left[0] != right[0] and left[1] != right[1]:
                continue
            if left[1] != right[1] and any(
                    row["fault"]["kind"] in ("leader-crash", "owner-crash")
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


def campaign_report(plan, results, output, summarize_run=summarize):
    rows = status(plan, results)
    load_measurements(rows, summarize_run)
    groups, treatments, pairs = comparisons(plan, {row["id"]: row for row in rows})
    partial = any(group["state"] == "PARTIAL" for group in groups)
    report = {"schemaVersion": 1, "planSha256": plan.get("sha256"), "purpose": plan["purpose"],
              "state": "PARTIAL" if partial else "COMPLETE", "groups": groups,
              "treatments": treatments, "pairedComparisons": pairs, "runs": rows}
    output.mkdir(parents=True, exist_ok=True)
    json_write(output / "campaign.json", report)
    write_csv(output / "runs.csv", ("id", "batch", "state", "protocol", "topology", "kind", "seed",
                                    "globalRate", "readPercent", "distribution", "locality", "offered",
                                    "successes", *METRICS, "correctness", "evidence", "reason", "reportError"),
              [row | row["workload"] | (row["fault"] or {}) | row.get("measurement", {}) for row in rows])
    write_csv(output / "groups.csv", ("id", "state", "completed", "expected"), groups)
    write_csv(output / "paired-comparisons.csv",
              ("group", "leftCell", "leftProtocol", "rightCell", "rightProtocol", "state",
               "expectedPairs", "observedPairs", "metric", "samples", "medianDelta", "bootstrap95"),
              [pair | {"metric": name, "samples": data["samples"]} | (data["delta"] or {})
               for pair in pairs for name, data in pair["metrics"].items()])
    draw(output / "throughput.svg", rows, METRICS[0], "Completion throughput (ops/s)", partial)
    draw(output / "latency-p95.svg", rows, METRICS[1], "Per-run p95 latency (ms)", partial)
    return report
