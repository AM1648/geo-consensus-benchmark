"""Measure shaped RTT, jitter, loss and reply order outside a benchmark run."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re
from statistics import median, NormalDist, pstdev
import subprocess
import time

from orchestrator.bench import Compose, Plan, ROOT, host_evidence, host_lock, identify, json_write, qdiscs, render, sha


REPLY = re.compile(r"icmp_seq=(\d+).*?time[=<]([\d.]+)\s*ms")
TOTAL = re.compile(r"(\d+) packets transmitted, (\d+) received(?:, \+(\d+) duplicates)?")


def loss_interval(sent, lost, confidence):
    """Wilson interval for the fraction of transmitted probes without a reply."""
    z = NormalDist().inv_cdf((1 + confidence) / 2)
    fraction = lost / sent
    scale = 1 + z * z / sent
    center = (fraction + z * z / (2 * sent)) / scale
    radius = z * math.sqrt((fraction * (1 - fraction) + z * z / (4 * sent)) / sent) / scale
    return (0 if lost == 0 else center - radius, 1 if lost == sent else center + radius)


def summarize_probe(stdout, link, policy):
    totals = TOTAL.search(stdout)
    if not totals:
        raise ValueError("Ping output is missing packet totals")
    sent, received, duplicates = [int(value or 0) for value in totals.groups()]
    if sent != policy["packets"]:
        raise ValueError(f"Only {sent} of {policy['packets']} requested pings were sent")
    rtts = {}
    out_of_order = 0
    highest = 0
    observed_duplicates = 0
    for sequence, rtt in REPLY.findall(stdout):
        sequence = int(sequence)
        if not 1 <= sequence <= sent:
            raise ValueError("ICMP reply sequence lies outside the transmitted range")
        if sequence in rtts:
            observed_duplicates += 1
            continue
        if sequence < highest:
            out_of_order += 1
        highest = max(sequence, highest)
        rtts[sequence] = float(rtt)
    if len(rtts) != received or observed_duplicates != duplicates:
        raise ValueError("Ping reply lines disagree with the final counters")

    low, high = loss_interval(sent, sent - received, policy["confidence"])
    # An interval that overlaps the allowed range but extends outside it does
    # not have enough evidence to establish the configured loss tolerance.
    tolerance = policy["maxLossError"]
    floor = max(0, link.round_trip_loss - tolerance)
    ceiling = min(1, link.round_trip_loss + tolerance)
    loss = ("PASS" if floor <= low and high <= ceiling else
            "FAIL" if high < floor or low > ceiling else "INCONCLUSIVE")
    observed_rtt = median(rtts.values()) if rtts else None
    observed_jitter = pstdev(rtts.values()) if len(rtts) > 1 else None
    timing = {"medianRtt": "INCONCLUSIVE", "rttStddev": "INCONCLUSIVE"}
    if observed_rtt is not None:
        timing["medianRtt"] = (
            "PASS" if abs(observed_rtt - link.rtt) <= max(1, .05 * link.rtt) else "FAIL"
        )
    if observed_jitter is not None:
        limit = max(policy["jitterAbsoluteToleranceMs"], policy["jitterRelativeTolerance"] * link.deviation)
        timing["rttStddev"] = "PASS" if abs(observed_jitter - link.deviation) <= limit else "FAIL"
    return {
        "sent": sent, "received": received, "duplicates": duplicates, "outOfOrderReplies": out_of_order,
        "expectedMedianRttMs": link.rtt, "medianRttMs": observed_rtt,
        "expectedRttStddevMs": link.deviation, "rttStddevMs": observed_jitter,
        "expectedRoundTripLoss": link.round_trip_loss, "roundTripLoss": (sent - received) / sent,
        "lossWilsonInterval": [low, high],
        "checks": {**timing, "roundTripLoss": loss,
                   "replyOrder": "FAIL" if out_of_order or duplicates else
                                 "PASS" if received > 1 else "INCONCLUSIVE"},
    }


def representative_pairs(members):
    regions = {}
    for member in members:
        regions.setdefault(member["region"], []).append(member)
    for source_region, sources in regions.items():
        for destination_region, destinations in regions.items():
            if source_region != destination_region:
                yield sources[0], destinations[0]
            elif len(sources) >= 2:
                yield sources[0], sources[1]
                yield sources[1], sources[0]


def validate_policy(policy):
    required = {"packets", "intervalSeconds", "parallel", "confidence", "maxLossError",
                "jitterAbsoluteToleranceMs", "jitterRelativeTolerance"}
    if set(policy) != required:
        raise ValueError(f"Network audit policy requires {sorted(required)}")
    if type(policy["packets"]) is not int or not 1 <= policy["packets"] <= 65535:
        raise ValueError("Probe count must fit the 16-bit ICMP sequence space")
    if type(policy["parallel"]) is not int or policy["parallel"] < 1:
        raise ValueError("Parallel probe count must be positive")
    limits = {"intervalSeconds": (.002, 1), "confidence": (.5, .99999),
              "maxLossError": (0, 1), "jitterAbsoluteToleranceMs": (0, math.inf),
              "jitterRelativeTolerance": (0, math.inf)}
    for name, (low, high) in limits.items():
        value = policy[name]
        if type(value) not in (int, float) or not math.isfinite(value) or not low <= value <= high:
            raise ValueError(f"Invalid network audit parameter: {name}")


def wait_until_shaped(compose, members):
    limit = time.monotonic() + 30
    ready = set()
    while time.monotonic() < limit and len(ready) != len(members):
        for member in members:
            if member["id"] not in ready and compose.node(
                    member, "test", "-f", "/run/geo/audit-ready", check=False, timeout=5).returncode == 0:
                ready.add(member["id"])
        if len(ready) != len(members):
            time.sleep(.2)
    if len(ready) != len(members):
        raise RuntimeError("The audit network did not finish installing its qdiscs")


def run_audit(plan, policy, output):
    validate_policy(policy)
    run_id, effective = identify(plan)
    with host_lock():
        base = output.resolve() / "network-audits"
        base.mkdir(parents=True, exist_ok=True)
        suffix = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
        directory = base / f"{run_id}-{suffix}"
        directory.mkdir()
        compose = Compose(directory, f"geo-net-{run_id[:10]}-{suffix.lower()}")
        report = {"scope": "smoke" if plan.smoke else "production",
                  "status": "RUNNING", "policy": policy, "config": effective}
        active = False
        try:
            report["host"] = host_evidence(plan, directory)
            if not plan.smoke and report["host"]["physicalQualificationBlockers"]:
                raise RuntimeError("; ".join(report["host"]["physicalQualificationBlockers"]))
            if not plan.debug:
                (directory / "network.json").write_bytes(plan.network_path.read_bytes())
            render(plan, directory)
            path = directory / "compose.json"
            config = json.loads(path.read_text())
            names = [f"node-{member['id']}" for member in plan.members]
            config["services"] = {name: config["services"][name] for name in names}
            for service in config["services"].values():
                service["entrypoint"] = ["/bin/sh", "-ec",
                    "mkdir -p /run/geo; /bin/sh /config/shape.sh; "
                    "touch /run/geo/audit-ready; exec sleep infinity"]
            json_write(path, config)
            report["qdiscScriptSha256"] = {name: sha(directory / name / "shape.sh") for name in names}
            json_write(directory / "audit.json", report)
            active = True
            compose("up", "-d")
            wait_until_shaped(compose, plan.members)
            report["qdiscsBefore"] = qdiscs(compose, plan, plan.members)
            # Some iproute2 builds print HTB class details as text even with -j.
            report["classesBefore"] = {
                str(m["id"]): compose.node(m, "tc", "-s", "class", "show", "dev", "eth0").stdout
                for m in plan.members
            }

            def measure(pair):
                source, destination = pair
                name = f"ping-{source['id']}-{destination['id']}"
                log = directory / (name + ".log")
                started = time.monotonic()
                try:
                    call = compose.node(source, "ping", "-n", "-c", policy["packets"], "-i",
                                        policy["intervalSeconds"], "-W", 2, destination["host"],
                                        check=False, timeout=30 + 2 * policy["packets"] * policy["intervalSeconds"])
                except subprocess.TimeoutExpired as failure:
                    log.write_bytes((failure.stdout or b"") + (failure.stderr or b""))
                    raise RuntimeError(f"Ping timed out, see {log.name}") from failure
                log.write_text(call.stdout + call.stderr)
                if call.returncode not in (0, 1):
                    raise RuntimeError(f"Ping failed, see {name}.log")
                link = plan.matrix.link(source["region"], destination["region"])
                return {"source": source, "destination": destination, "probeLog": log.name,
                        "probeDurationSeconds": time.monotonic() - started,
                        **summarize_probe(call.stdout, link, policy)}

            with ThreadPoolExecutor(max_workers=policy["parallel"]) as pool:
                report["links"] = list(pool.map(measure, representative_pairs(plan.members)))
            report["qdiscsAfter"] = qdiscs(compose, plan, plan.members)
            checks = {state for link in report["links"] for state in link["checks"].values()}
            report["status"] = "FAIL" if "FAIL" in checks else "INCONCLUSIVE" if "INCONCLUSIVE" in checks else "PASS"
        except KeyboardInterrupt:
            report.update(status="INFRA_FAILED", error="Audit interrupted")
            raise
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as failure:
            report.update(status="INFRA_FAILED", error=str(failure))
            if isinstance(failure, subprocess.CalledProcessError):
                report["stderr"] = failure.stderr
        finally:
            if active:
                try:
                    compose("down", "--remove-orphans")
                except (OSError, subprocess.SubprocessError) as failure:
                    report.update(status="INFRA_FAILED", cleanupError=str(failure))
            json_write(directory / "audit.json", report)
        return directory, report["status"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("--results", type=Path, default=ROOT / "results")
    args = parser.parse_args()
    directory, status = run_audit(Plan(args.config), json.loads(args.policy.read_text()), args.results)
    print(f"{status} {directory}")
    if status != "PASS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
