"""Run a fixed-membership consensus experiment with Docker Compose."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
import fcntl
import hashlib
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import selectors
import shlex
import statistics
import subprocess
from threading import Event, Thread
import time

from orchestrator import session
from orchestrator.network import Matrix, PING_REPLY, PING_TOTAL, clear_partition, drop_filter, representative_pairs
from orchestrator.checker import DEFAULT_MAX_OPERATIONS, DEFAULT_SECONDS, check_run
from orchestrator.report import write_report


ROOT = Path(__file__).resolve().parents[1]
NETWORK = ROOT / "configurations/network/wan-atlas-2026-11.json"
PROGRESS = re.compile(r'(\w+)="(-?\d+)"')
LOG_VALUES = re.compile(r'(\w+)="([^"]*)"')
CLUSTER_PORT = 18080
PROTOCOLS = ("raft", "raft-geolm", "multipaxos", "flexible-multipaxos", "wpaxos")
TARGET_FAULTS = ("leader-owner-crash", "leader-crash", "owner-crash")
FAULTS = ("none", "node-crash", "region-crash", "region-partition", *TARGET_FAULTS)


def command(*args, timeout=90, check=True, input=None):
    return subprocess.run(list(map(str, args)), text=True, capture_output=True,
                          timeout=timeout, check=check, input=input)


def json_write(path, data):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(data, sort_keys=True, indent=2) + "\n")
    temporary.replace(path)


CLOSED_LOOP_WARMUP = 60
CLOSED_LOOP_RAMP = 20
PERFORMANCE_WARMUP = 90
OPEN_LOOP_RAMP = 40
DIAGNOSTIC_BACKOFF_MS = {"A": [100, 200, 400], "B": [100], "C": [500], "D": []}
CALIBRATION_SWEEP_SECONDS = 30
CALIBRATION_MEASUREMENT_SECONDS = 60
FAULT_INJECT = PERFORMANCE_WARMUP + 30
FAULT_HEAL = FAULT_INJECT + 20
FAULT_END = FAULT_HEAL + 120
FAULT_COOLDOWN = 10
FAULT_TIMELINE = {"warmup": PERFORMANCE_WARMUP, "referenceStart": PERFORMANCE_WARMUP,
                  "inject": FAULT_INJECT, "heal": FAULT_HEAL, "measureEnd": FAULT_END,
                  "cooldownEnd": FAULT_END + FAULT_COOLDOWN}
M7_FAULT_TIMELINE = {"warmup": 35, "referenceStart": 35, "inject": 65, "heal": 85,
                     "measureEnd": 175, "cooldownEnd": 185}
LEGACY_FAULT_TIMELINE = {"warmup": 10, "inject": 40, "heal": 60, "measureEnd": 120}


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def profile(raw):
    keys = {"cpu", "activeProcessors", "heapMiB", "memoryMiB"}
    if set(raw) != keys or not isinstance(raw["cpu"], (int, float)):
        raise ValueError(f"Resource profile requires {sorted(keys)}")
    if (not math.isfinite(raw["cpu"]) or raw["cpu"] <= 0
            or any(type(raw[k]) is not int or raw[k] <= 0 for k in keys - {"cpu"})
            or raw["memoryMiB"] <= raw["heapMiB"]):
        raise ValueError("Invalid resource limits or JVM heap")
    return raw


class Plan:
    def __init__(self, path, overrides=None):
        self._configure(json.loads(path.read_text()) | (overrides or {}), path.parent)

    @classmethod
    def from_config(cls, config, directory=ROOT):
        plan = cls.__new__(cls)
        plan._configure(dict(config), directory)
        return plan

    @classmethod
    def from_effective(cls, effective):
        plan = cls.__new__(cls)
        plan._configure(dict(effective["config"]), ROOT, effective)
        if plan.timeline != effective["timelineSeconds"]:
            raise ValueError("Recorded timeline disagrees with effective settings")
        return plan

    def _configure(self, config, directory, retained=None):
        recorded = retained["timelineSeconds"] if retained is not None else None
        self.config = config
        self.protocol = self.config.get("protocol", "raft")
        if self.protocol not in PROTOCOLS:
            raise ValueError(f"Unknown benchmark protocol: {self.protocol}")
        self.network_path = (directory / self.config.get("networkManifest", str(NETWORK))).resolve()
        manifest = json.loads(self.network_path.read_text()) if self.network_path.exists() else {}
        topology = self.config["topology"]
        self.smoke = topology == "SMOKE"
        if self.smoke:
            shape = dict.fromkeys(self.config["regions"], 1)
        else:
            shape = manifest["topologies"][topology]
        if len(shape) < 3 or sum(shape.values()) < 3:
            raise ValueError("A benchmark needs at least three replicas in distinct regions")
        self.regions = tuple(sorted(shape))
        self.debug = self.config.get("debugNetwork", False)
        if self.debug and not self.smoke:
            raise ValueError("The lossless debug network is available for SMOKE only")
        self.matrix = Matrix(manifest, self.regions, self.debug)
        self.members = []
        subnet = ipaddress.IPv4Network(self.config["subnet"])
        if not subnet.is_private or subnet.num_addresses < len(self.regions) + sum(shape.values()) + 4:
            raise ValueError("The private benchmark subnet is too small")
        addresses = iter(subnet.hosts())
        next(addresses)  # Docker's bridge gateway.
        for region in self.regions:
            for _ in range(shape[region]):
                self.members.append({"id": len(self.members), "region": region,
                                     "host": str(next(addresses)), "port": CLUSTER_PORT})
        self.client_ips = {region: str(next(addresses)) for region in self.regions}
        self.paxos = self.protocol in ("multipaxos", "flexible-multipaxos")
        self.wpaxos = self.protocol == "wpaxos"
        workload = self.config["workload"]
        smoke_keys = self.config.get("smokeKeys")
        if "smokeKeys" in self.config and (not self.smoke or not self.wpaxos or "keys" in workload):
            raise ValueError("Legacy smokeKeys is only for WPaxos smoke without workload.keys")
        self.keys = workload.get("keys", 100_000 if smoke_keys is None else smoke_keys)
        self.zipf_exponent = workload.get("zipfExponent", .99)
        if type(self.keys) is not int or not len(self.regions) <= self.keys <= 100_000:
            raise ValueError("Keyspace must cover all workload regions")
        if self.config.get("wpaxosOwnershipPolicy", "lazy") != "lazy":
            raise ValueError("Unsupported WPaxos ownership policy")
        if (type(self.zipf_exponent) not in (int, float) or not math.isfinite(self.zipf_exponent)
                or self.zipf_exponent <= 0):
            raise ValueError("zipfExponent must be finite and positive")
        self.wpaxos_config = None
        self.seed = workload["seed"]
        self.environment_seed = self.config.get("environmentSeed", self.seed)
        if ("environmentSeed" in self.config and
                (type(self.environment_seed) is not int or not -(2**63) <= self.environment_seed < 2**63 - 25)):
            raise ValueError("environmentSeed must fit the Java long range after adding replica IDs")
        if self.wpaxos:
            if any(count % 2 == 0 for count in shape.values()):
                raise ValueError("WPaxos requires odd-sized zones")
            self.wpaxos_config = {
                "seed": self.environment_seed, "keys": self.keys,
                "nearby": {source: sorted((target for target in self.regions if target != source),
                                          key=lambda target: (self.matrix.link(source, target).rtt, target))
                           for source in self.regions},
            }
        self.quorums = None
        if self.paxos:
            size = len(self.members)
            if self.protocol == "multipaxos":
                self.quorums = dict.fromkeys(("phaseOne", "phaseTwo"), size // 2 + 1)
            else:
                if self.smoke and size <= 7:
                    phase_two = max(2, size // 2)
                elif not self.smoke and size in (21, 25):
                    phase_two = 8
                else:
                    raise ValueError("Unsupported Flexible Multi-Paxos topology")
                self.quorums = {"phaseOne": size - phase_two + 1, "phaseTwo": phase_two}
        self.node_resources = profile(self.config["nodeResources"])
        self.client_resources = profile(self.config["clientResources"])
        self.fault = self.config.get("fault", {"kind": "none"})
        self.kind = self.fault["kind"]
        if self.kind not in FAULTS:
            raise ValueError(f"Unknown fault: {self.kind}")
        if (self.kind == "owner-crash" and not self.wpaxos) or (self.kind == "leader-crash" and self.wpaxos):
            raise ValueError("Targeted fault type does not match the protocol")
        if self.kind.startswith("region-") and self.fault.get("region") not in self.regions:
            raise ValueError("Regional fault requires a member region")
        if self.kind == "node-crash" and self.fault.get("node") not in range(len(self.members)):
            raise ValueError("Node fault requires a member ID")
        self.preferred = self.config.get("initialLeader", self.seed % len(self.members))
        self.require_initial_leader = self.config.get("requireInitialLeader", False)
        if type(self.require_initial_leader) is not bool:
            raise ValueError("requireInitialLeader must be boolean")
        if self.wpaxos and self.require_initial_leader:
            raise ValueError("WPaxos establishes initial ownership per key")
        limits = self.config["nodeLimits"]
        self.geo_scores = self.matrix.geographic_scores(self.members) if self.protocol == "raft-geolm" else {}
        if "replicationWindow" in limits:
            window = limits["replicationWindow"]
            if (type(window) is not int or not 1 <= window <= 64
                    or window > limits["intake"] or 2 * window > limits["calls"] - limits["intake"]):
                raise ValueError("Invalid replication window or insufficient peer call capacity")
        if self.geo_scores and limits["calls"] - limits["intake"] < 2 * limits.get("replicationWindow", 4) + 1:
            raise ValueError("GeoLM requires a peer call slot for TimeoutNow")
        if self.paxos and limits["calls"] - limits["intake"] < 2 * limits.get("replicationWindow", 4) + 8:
            raise ValueError("Paxos peer call capacity is too small")
        if self.wpaxos and limits["calls"] - limits["intake"] < 3 * limits.get("replicationWindow", 4) + 8:
            raise ValueError("WPaxos peer call capacity is too small")
        if self.preferred not in range(len(self.members)):
            raise ValueError("Requested initial leader is outside the topology")
        self.retry_settings = {}
        if "diagnosticRetryPolicy" in config:
            policy = config["diagnosticRetryPolicy"]
            if (not isinstance(policy, str) or policy not in DIAGNOSTIC_BACKOFF_MS
                    or "primaryCampaign" in config or "calibration" in config
                    or "closedLoopConcurrency" in config or self.kind != "none"):
                raise ValueError("diagnosticRetryPolicy requires A-D and a standalone no-fault open-loop run")
            delays = DIAGNOSTIC_BACKOFF_MS[policy]
            self.retry_settings = {"diagnosticRetry": {
                "policy": policy, "totalAttempts": len(delays) + 1, "backoffMs": delays,
                "attemptTimeoutMs": 2000, "logicalDeadlineMs": 9000, "jitter": False}}
        if "performanceWarmupSeconds" in config and (self.smoke or self.kind != "none" or "calibration" in config):
            raise ValueError("performanceWarmupSeconds requires a no-fault production performance run")
        self.closed_loop = self.config.get("closedLoopConcurrency", 0)
        if not self.smoke and "closedLoopConcurrency" in self.config and (
                self.kind != "none" or "performanceWarmupSeconds" not in self.config
                or "primaryCampaign" in self.config or "calibration" in self.config):
            raise ValueError("Standalone closed-loop runs require an explicit no-fault diagnostic warm-up")
        if "calibration" in self.config:
            calibration = self.config["calibration"]
            phase = calibration["phase"]
            if self.smoke or self.kind != "none":
                raise ValueError("Use a production topology without an injected fault for calibration")
            if phase in ("closed-loop-sweep", "closed-loop-confirmation"):
                self.closed_loop = calibration["concurrency"]
                if self.closed_loop not in (1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024):
                    raise ValueError("Invalid closed-loop calibration concurrency")
            elif phase not in ("open-loop-validation", "open-loop-confirmation"):
                raise ValueError(f"Invalid calibration stage: {phase}")
        if self.smoke:
            self.timeline = config["timelineSeconds"]
        elif self.kind != "none":
            self.timeline = dict(FAULT_TIMELINE)
            if recorded is None:
                config["workload"] = dict(workload, rampUpSeconds=workload.get("rampUpSeconds", OPEN_LOOP_RAMP))
            else:
                # Reconstruct the original schedule before applying any diagnostic extension.
                for previous in (LEGACY_FAULT_TIMELINE, M7_FAULT_TIMELINE):
                    if recorded["inject"] == previous["inject"]:
                        self.timeline = dict(previous)
                        break
            if "primaryCampaign" in config and self.timeline == FAULT_TIMELINE:
                self.validate_primary_timing()
        else:
            calibration = config.get("calibration")
            if "primaryCampaign" in config:
                self.validate_primary_timing()
            if recorded is not None:
                # Missing ramp fields in archived runs meant flat load. Keep their original identities.
                warmup = config.get("performanceWarmupSeconds", recorded["warmup"])
            elif calibration and self.closed_loop:
                warmup = CLOSED_LOOP_WARMUP
                config["closedLoopRampSeconds"] = CLOSED_LOOP_RAMP
            else:
                warmup = PERFORMANCE_WARMUP if calibration else config.setdefault(
                    "performanceWarmupSeconds", PERFORMANCE_WARMUP)
                if not self.closed_loop:
                    ramp = OPEN_LOOP_RAMP if calibration else workload.get("rampUpSeconds", OPEN_LOOP_RAMP)
                    config["workload"] = dict(workload, rampUpSeconds=ramp)
            if type(warmup) is not int or warmup < 0:
                raise ValueError("Invalid performanceWarmupSeconds")
            sweep = calibration and calibration["phase"] == "closed-loop-sweep"
            duration = CALIBRATION_SWEEP_SECONDS if sweep else CALIBRATION_MEASUREMENT_SECONDS
            self.timeline = {"warmup": warmup, "measureEnd": warmup + duration}
        if "diagnosticMeasureEnd" in config:
            end = config["diagnosticMeasureEnd"]
            if (self.smoke or "calibration" in config or "primaryCampaign" in config
                    or type(end) is not int or end < self.timeline["measureEnd"]):
                raise ValueError("diagnosticMeasureEnd must extend a production workload outside calibration")
            self.timeline["measureEnd"] = end
            if "cooldownEnd" in self.timeline:
                self.timeline["cooldownEnd"] = end + FAULT_COOLDOWN
        if type(self.closed_loop) is not int or not 0 <= self.closed_loop <= self.config["clientLimits"]["outstanding"]:
            raise ValueError("Invalid closed-loop concurrency")
        self.closed_ramp = self.config.get("closedLoopRampSeconds", 0)
        if (type(self.closed_ramp) is not int or not 0 <= self.closed_ramp <= self.timeline["warmup"]
                or self.closed_ramp and not self.closed_loop):
            raise ValueError("closedLoopRampSeconds requires closed-loop execution and must fit within warm-up")
        if not 0 <= self.timeline["warmup"] < self.timeline["measureEnd"]:
            raise ValueError("Invalid warmup or measurement end")
        ramp = self.config["workload"].get("rampUpSeconds", 0)
        if (type(ramp) is not int or not 0 <= ramp <= self.timeline["warmup"]
                or ramp and self.closed_loop):
            raise ValueError("rampUpSeconds requires open-loop execution and must fit within warm-up")
        if self.kind != "none" and not (self.timeline["warmup"] < self.timeline["inject"]
                                        < self.timeline["heal"] < self.timeline["measureEnd"]):
            raise ValueError("Invalid fault window")
        self.network_hash = sha(self.network_path) if not self.debug else None
        self.timers = self.matrix.timers(self.regions)
        if "wpaxosPhaseTwoStrategy" in config and (
                not self.wpaxos or "primaryCampaign" in config or "calibration" in config):
            raise ValueError("Phase 2 strategy overrides require a WPaxos diagnostic")
        # A frozen pre-diagnostic image accepts only its original node settings.
        if self.wpaxos and (retained is None or "phaseTwo" in retained["wpaxos"]
                            or "wpaxosPhaseTwoStrategy" in config):
            strategy = config.get("wpaxosPhaseTwoStrategy", "EARLY_FALLBACK")
            thresholds = {"EXISTING": self.timers["electionMin"], "EARLY_FALLBACK": 3 * self.timers["heartbeat"],
                          "IMMEDIATE_BROADCAST": 0}
            if not isinstance(strategy, str) or strategy not in thresholds:
                raise ValueError("Unknown WPaxos Phase 2 strategy")
            self.wpaxos_config["phaseTwo"] = {"strategy": strategy, "fallbackMs": thresholds[strategy]}
        self.image = self.config["image"]

    def validate_primary_timing(self):
        if self.kind != "none" and self.config["workload"].get("rampUpSeconds") != OPEN_LOOP_RAMP:
            raise ValueError(f"Primary failures require a {OPEN_LOOP_RAMP}-second ramp")
        if self.kind == "none" and (self.config.get("performanceWarmupSeconds") != PERFORMANCE_WARMUP
                                    or self.config["workload"].get("rampUpSeconds") != OPEN_LOOP_RAMP):
            raise ValueError(f"Primary performance requires an explicit {PERFORMANCE_WARMUP}-second warm-up "
                             f"with a {OPEN_LOOP_RAMP}-second ramp")

    def effective(self, image):
        return {"config": self.config, **self.retry_settings, "members": self.members, "networkSha256": self.network_hash,
                "shapingProfile": "netem-delay-jitter-loss-v2", "preflightProfile": "representative-connectivity-v1",
                "image": image, "timersMs": self.timers, "timelineSeconds": self.timeline,
                "requestedInitialLeader": None if self.wpaxos else self.preferred,
                **({"protocol": self.protocol} if self.protocol != "raft" else {}),
                **({"geoScoresMs": {str(node): score for node, score in self.geo_scores.items()}}
                   if self.geo_scores else {}),
                **({"quorums": self.quorums} if self.paxos else {}),
                **({"wpaxos": self.wpaxos_config} if self.wpaxos else {})}


def service_limits(resources):
    heap = resources["heapMiB"]
    return {"cpus": resources["cpu"], "mem_limit": f"{resources['memoryMiB']}m",
            "memswap_limit": f"{resources['memoryMiB']}m",
            "environment": {"JDK_JAVA_OPTIONS":
                            f"-Xms{heap}m -Xmx{heap}m -XX:+UseG1GC "
                            f"-XX:ActiveProcessorCount={resources['activeProcessors']}"}}


def render(plan, directory, epoch_ms=0, image=None):
    image = plan.image if image is None else image
    services = {}
    (directory / "sync").mkdir(exist_ok=True)
    for member in plan.members:
        name = f"node-{member['id']}"
        local = directory / name
        local.mkdir(exist_ok=True)
        (local / "data").mkdir(exist_ok=True)
        timing = dict(plan.timers)
        # Bias only the first election timer on a fresh replica. All votes follow normal Raft.
        if plan.require_initial_leader and member["id"] != plan.preferred:
            timing["initialElection"] = 30_000
        node_config = {"nodeId": member["id"], "dataDirectory": "/data",
                   "seed": plan.environment_seed + member["id"], "keys": plan.keys,
                   "walMode": plan.config.get("walMode", "GROUP_COMMIT"),
                   "timingMs": timing, "limits": plan.config["nodeLimits"], "members": plan.members}
        if plan.geo_scores:
            node_config["geoScoresMs"] = plan.geo_scores
        if plan.paxos:
            node_config["protocol"] = plan.protocol
            if plan.smoke and plan.protocol == "flexible-multipaxos":
                node_config["simulationQuorums"] = plan.quorums
        if plan.wpaxos:
            node_config.update(protocol="wpaxos", wpaxos=plan.wpaxos_config)
        json_write(local / "node.json", node_config)
        (local / "shape.sh").write_text(plan.matrix.script(member, plan.members, plan.environment_seed,
                                          plan.config["queuePackets"], plan.config["ceilingMbit"]))
        service = service_limits(plan.node_resources)
        service["environment"].update(BENCH_UID=str(os.getuid()), BENCH_GID=str(os.getgid()),
                                      BENCH_PROGRESS="1", BENCH_COUNTER_SCHEDULE="/sync/counter-schedule")
        if plan.geo_scores or (plan.paxos and plan.require_initial_leader):
            service["environment"]["BENCH_START_FILE"] = "/sync/start-epoch-ms"
        if plan.wpaxos:
            service["environment"]["BENCH_WPAXOS_EVIDENCE"] = "/sync"
            if plan.kind in TARGET_FAULTS:
                service["environment"]["BENCH_WPAXOS_TARGET"] = "1"
        elif plan.kind in TARGET_FAULTS:
            service["environment"]["BENCH_LEADER_TARGET"] = "/sync/target-cutoff"
        service.update(image=image, entrypoint=["/opt/geo/start-node"], cap_drop=["ALL"],
                       cap_add=["NET_ADMIN", "NET_RAW", "SETUID", "SETGID"],
                       volumes=[f"{local}/node.json:/config/node.json:ro", f"{local}/shape.sh:/config/shape.sh:ro",
                                f"{local}/data:/data", f"{directory}/sync:/sync:ro"], networks={"bench": {"ipv4_address": member["host"]}})
        services[name] = service
    for index, region in enumerate(plan.regions):
        name = f"client-{index}"
        local = directory / name
        local.mkdir(exist_ok=True)
        (local / "results").mkdir(exist_ok=True)
        workload = dict(plan.config["workload"], keys=plan.keys, zipfExponent=plan.zipf_exponent)
        json_write(local / "client.json", {"runId": directory.parent.name, "region": region, "incarnation": 0,
                   "outputDirectory": "/results", "startEpochMillis": epoch_ms,
                   "durationMs": round(plan.timeline["measureEnd"] * 1000), "workload": workload,
                   "limits": plan.config["clientLimits"], "members": plan.members,
                   "closedLoopConcurrency": plan.closed_loop, **plan.retry_settings,
                   **({"closedLoopRampSeconds": plan.closed_ramp} if plan.closed_ramp else {})})
        service = service_limits(plan.client_resources)
        service["environment"]["BENCH_START_FILE"] = "/sync/start-epoch-ms"
        service.update(image=image, entrypoint=["/opt/geo/client/bin/client", "/config/client.json"],
                       user=f"{os.getuid()}:{os.getgid()}", cap_drop=["ALL"], profiles=["clients"],
                       volumes=[f"{local}/client.json:/config/client.json:ro", f"{local}/results:/results", f"{directory}/sync:/sync:ro"],
                       networks={"bench": {"ipv4_address": plan.client_ips[region]}})
        services[name] = service
    json_write(directory / "compose.json", {"services": services, "networks": {
        "bench": {"driver": "bridge", "ipam": {"config": [{"subnet": plan.config["subnet"]}]}}}})


class Compose:
    def __init__(self, directory, project):
        self.directory = directory
        self.prefix = ("docker", "compose", "-p", project, "-f", directory / "compose.json")

    def __call__(self, *args, **kwargs):
        return command(*self.prefix, *args, **kwargs)

    def node(self, member, *args, **kwargs):
        return self("exec", "-T", f"node-{member['id']}", *args, **kwargs)

    def logs(self, tail=None):
        options = ("--tail", str(tail)) if tail is not None else ()
        return self("--profile", "clients", "logs", "--no-color", *options, check=False).stdout

    def progress(self, logs=None):
        rows = []
        for line in (self.logs() if logs is None else logs).splitlines():
            if any(f" {family}_progress " in line for family in ("raft", "paxos", "wpaxos")):
                row = {key: int(value) for key, value in PROGRESS.findall(line)}
                if " paxos_progress " in line:
                    tail = dict(LOG_VALUES.findall(line))["decidedTail"]
                    row["decidedTail"] = [int(slot) for slot in tail.split(",") if slot]
                rows.append(row)
        return rows


def transfer_events(logs):
    events = []
    for line in logs.splitlines():
        if " raft_transfer " not in line:
            continue
        row = dict(LOG_VALUES.findall(line))
        events.append({"event": row["event"], **{key: int(row[key]) for key in
                                                ("mono", "node", "target", "term", "lastIndex", "elapsedNs")},
                       **{key: float(row[key]) for key in ("leaderScoreMs", "targetScoreMs")}})
    return sorted(events, key=lambda row: row["mono"])


def wpaxos_ownership_events(logs):
    events = []
    for line in logs.splitlines():
        if " wpaxos_ownership " not in line:
            continue
        row = dict(LOG_VALUES.findall(line))
        events.append({key: row[key] for key in ("event", "reason", "targetRegion")} |
                      {key: int(row[key]) for key in ("mono", "key", "source", "target",
                                                     "ballot", "ballotOwner")})
    return sorted(events, key=lambda row: row["mono"])


def wpaxos_phase_two_events(logs):
    events = []
    for line in logs.splitlines():
        if " wpaxos_phase2 " in line:
            row = dict(LOG_VALUES.findall(line))
            events.append({key: value if key in ("event", "regions", "client", "status") else int(value)
                           for key, value in row.items()})
    return sorted(events, key=lambda row: row["mono"])


def host_evidence(plan, root):
    def capture(*args):
        result = command(*args, timeout=15, check=False)
        return result.stdout.strip() or result.stderr.strip()
    memory = int(Path("/proc/meminfo").read_text().splitlines()[0].split()[1]) // 1024
    cap = Path("/sys/fs/cgroup/memory.max")
    if cap.exists() and cap.read_text().strip() != "max":
        memory = min(memory, int(cap.read_text()) // (1024 * 1024))
    cpu = len(os.sched_getaffinity(0))
    quota = Path("/sys/fs/cgroup/cpu.max")
    if quota.exists():
        allowance, period = quota.read_text().split()
        if allowance != "max":
            cpu = min(cpu, int(allowance) / int(period))
    resources = {"cpus": cpu, "memoryMiB": memory,
                 "freeDiskBytes": os.statvfs(root).f_bavail * os.statvfs(root).f_frsize,
                 "vmstatBefore": capture("vmstat", "-s"), "lscpu": capture("lscpu", "-J")}
    v = command("systemd-detect-virt", check=False).stdout.strip()
    needed_cpu = (len(plan.members) * plan.node_resources["cpu"]
                  + len(plan.regions) * plan.client_resources["cpu"])
    needed_mem = (len(plan.members) * plan.node_resources["memoryMiB"]
                  + len(plan.regions) * plan.client_resources["memoryMiB"])
    reasons = []
    if v and v != "none":
        reasons.append(f"virtualized host ({v})")
    if needed_cpu >= resources["cpus"] or needed_mem >= memory:
        reasons.append("configured cluster leaves no host CPU or memory reserve")
    needed_storage = plan.config.get("minimumFreeDiskBytes")
    if not needed_storage or resources["freeDiskBytes"] < needed_storage:
        reasons.append("disk headroom is missing or below the requested profile")
    return {"kernel": capture("uname", "-a"), "docker": capture("docker", "version", "--format", "{{.Server.Version}}"),
            "compose": capture("docker", "compose", "version"), "hostTc": capture("tc", "-V"),
            "filesystem": capture("findmnt", "-n", "-o", "SOURCE,FSTYPE,TARGET", "-T", root),
            "devices": capture("lsblk", "-J", "-o", "NAME,TYPE,ROTA,SIZE,MODEL"),
            "virtualization": v, "resources": resources, "physicalQualificationBlockers": reasons,
            "qualification": "smoke-only" if plan.smoke else "pilot required"}


def host_activity_sample():
    sample = {"monoNs": time.monotonic_ns(), "pressureTotalMicros": {}}
    try:
        cpu = Path("/proc/stat").read_text().splitlines()[0].split()[1:9]
        sample["cpuTicks"] = [int(value) for value in cpu]
        memory = dict(line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines())
        sample["usedMemoryBytes"] = 1024 * (int(memory["MemTotal"].split()[0])
                                           - int(memory["MemAvailable"].split()[0]))
    except (OSError, ValueError, KeyError, IndexError):
        pass
    for resource in ("cpu", "memory", "io"):
        try:
            for line in Path(f"/proc/pressure/{resource}").read_text().splitlines():
                kind, *fields = line.split()
                total = next(value for value in fields if value.startswith("total="))
                sample["pressureTotalMicros"][f"{resource}.{kind}"] = int(total.split("=")[1])
        except (OSError, ValueError, StopIteration):
            continue
    return sample


def clock_evidence(image):
    """Bracket JVM nanoTime samples with the host's monotonic clock."""
    trials = []
    for _ in range(2):
        process = subprocess.Popen(["docker", "run", "--rm", "-i", "--network", "none",
                                  "--entrypoint", "/opt/geo/client/bin/client", image, "--clock"],
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ)

                def sample():
                    before = time.monotonic_ns()
                    process.stdin.write("\n")
                    process.stdin.flush()
                    if not selector.select(15):
                        raise RuntimeError("JVM clock probe timed out")
                    observed = int(process.stdout.readline())
                    return [before, observed, time.monotonic_ns()]

                sample()  # JVM startup is outside the measurement.
                trials.append([sample() for _ in range(5)])
        finally:
            process.stdin.close()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
            process.stdout.close()
    if not all(lo <= nano <= hi for trial in trials for lo, nano, hi in trial):
        raise InfrastructureFailure("JVM and host monotonic clocks failed the common-origin check")
    return trials


def start_clock_evidence():
    samples = [(time.monotonic_ns(), time.time_ns(), time.monotonic_ns()) for _ in range(5)]
    before, wall, after = min(samples, key=lambda sample: sample[2] - sample[0])
    if after - before > 1_000_000:
        raise InfrastructureFailure("Could not sample the host start clock within 1 ms")
    epoch_ms = wall // 1_000_000 + 2_000
    epoch_ns = before + (after - before) // 2 + epoch_ms * 1_000_000 - wall
    return epoch_ms, epoch_ns, [before, wall, after]


def ballot(row):
    return row["term"], row.get("ballotOwner", -1)


def wait_leader(compose, members, seconds=70, paxos=False):
    limit = time.monotonic() + seconds
    while time.monotonic() < limit:
        latest = {row["node"]: row for row in compose.progress()}
        now = time.monotonic_ns()
        if len(latest) == len(members) and all(now - row["mono"] < 4_000_000_000 for row in latest.values()):
            leaders = [row for row in latest.values() if row["leader"] == row["node"]
                       and (paxos or row["commit"] > 0) and row["applied"] >= row["commit"]]
            if len(leaders) == 1 and all(row["leader"] == leaders[0]["node"] and ballot(row) == ballot(leaders[0])
                                         for row in latest.values()):
                return leaders[0]
        time.sleep(0.25)
    raise RuntimeError("The replicas did not establish a common ready leader")


def wait_wpaxos(compose, plan):
    lazy_required = plan.config.get("wpaxosOwnershipPolicy") == "lazy"
    deadline = time.monotonic() + (70 if plan.smoke or lazy_required else 600)
    while time.monotonic() < deadline:
        latest = {row["node"]: row for row in compose.progress(compose.logs(tail=4))}
        if set(latest) != {member["id"] for member in plan.members}:
            time.sleep(.5)
            continue
        if all(row.get("ready") == 1 for row in latest.values()):
            return latest
        if all(row.get("initialized") == 1 for row in latest.values()):
            if lazy_required:
                raise AttemptFailure("CONTROL_MISMATCH", "Configured lazy WPaxos requires an updated image")
            if sum(row["keysOwned"] for row in latest.values()) != plan.wpaxos_config["keys"]:
                raise AttemptFailure("CONTROL_MISMATCH", "WPaxos bootstrap ownership count differs from the keyspace")
            return latest
        time.sleep(.5)
    raise RuntimeError("WPaxos replicas did not report readiness")


def wpaxos_frontier(directory, members, target_ids):
    signal = directory / "sync" / "wpaxos-capture"
    signal.touch()
    files = {m["id"]: directory / f"node-{m['id']}" / "data/wpaxos-frontier.json"
             for m in members if m["id"] not in target_ids}
    deadline = time.monotonic() + 2.5
    while time.monotonic() < deadline and not all(path.exists() for path in files.values()):
        time.sleep(.05)
    samples = {node: json.loads(path.read_text()) for node, path in files.items() if path.exists()}
    slots = {}
    for sample in samples.values():
        for key, decided in sample["decisions"].items():
            slots.setdefault(key, set()).update(decided)
    return samples, {key: sorted(decided) for key, decided in slots.items()}


def measure_peer(compose, a, b, expected, packets, interval, *, min_replies=None):
    result = compose.node(a, "ping", "-n", "-c", str(packets), "-i", interval, "-W", "2", b["host"],
                          timeout=30, check=False)
    totals = PING_TOTAL.search(result.stdout)
    sent, received = map(int, totals.groups()[:2]) if totals else (0, 0)
    replies = {}
    for sequence, rtt in PING_REPLY.findall(result.stdout):
        replies.setdefault(int(sequence), float(rtt))
    values = list(replies.values())
    median = statistics.median(values) if values else None
    connected = (result.returncode in (0, 1) and sent == packets and received == len(values)
                 and all(1 <= sequence <= sent for sequence in replies)
                 and received >= (packets * 7 // 10 if min_replies is None else min_replies))
    return {"packetsSent": sent, "packetsReceived": received, "observedMedianMs": median,
            "rttMs": values, "stderr": result.stderr, "connected": connected,
            "pass": connected and (expected is None or abs(median - expected) <= max(1, .05 * expected))}

def audit_preflight(compose, plan, target_ids=None, *, all_pairs=False):
    if all_pairs:
        pairs = [(a, b) for a in plan.members for b in plan.members if a != b]
    else:
        pairs = [(a, b) for a, b in representative_pairs(plan.members, cover_replicas=True)
                 if target_ids is None or a["id"] in target_ids or b["id"] in target_ids]

    def probe(pair):
        a, b = pair
        expected = plan.matrix.link(a["region"], b["region"]).rtt
        end = time.monotonic() + 35
        while True:
            initial = measure_peer(compose, a, b, expected, 20, "0.1")
            if initial["rttMs"] or target_ids is None or time.monotonic() >= end:
                break
            time.sleep(.25)
        return {"source": a["id"], "target": b["id"], "expectedRttMs": expected, **initial}

    with ThreadPoolExecutor(max_workers=min(12, max(1, len(pairs)))) as pool:
        results = list(pool.map(probe, pairs))
    if target_ids is None:
        confirm_rtt(compose, plan, results)
    return results


def preflight(compose, plan):
    def probe(pair):
        a, b = pair
        return {"source": a["id"], "target": b["id"],
                **measure_peer(compose, a, b, None, 3, "0.1", min_replies=1)}

    with ThreadPoolExecutor(max_workers=12) as pool:
        return list(pool.map(probe, representative_pairs(plan.members, cover_replicas=True)))


def confirm_rtt(compose, plan, results):
    members = {member["id"]: member for member in plan.members}

    def confirm(row):
        result = measure_peer(compose, members[row["source"]], members[row["target"]],
                              row["expectedRttMs"], 320, "0.012")
        row.update(initialPass=False, rttConfirmation=result)
        row["pass"] = result["pass"]

    pending = [row for row in results if row["connected"] and not row["pass"]]
    if pending:
        with ThreadPoolExecutor(max_workers=min(12, len(pending))) as pool:
            list(pool.map(confirm, pending))


def qdisc_stats(compose, member):
    return json.loads(compose.node(member, "tc", "-s", "-j", "qdisc", "show", "dev", "eth0").stdout)


def qdiscs(compose, plan, members, *, validate=True):
    script = r"""tc -s -j qdisc show dev eth0
printf '\n--tc-section--\n'
tc -j filter show dev eth0
printf '\n--tc-section--\n'
tc -s class show dev eth0
printf '\n--tc-section--\n'
cat /run/geo/netem-seed-supported"""

    def inspect(member):
        stats, filters, classes, seeds = compose.node(member, "sh", "-ec", script).stdout.split("\n--tc-section--\n")
        return str(member["id"]), {"qdiscs": json.loads(stats), "filters": json.loads(filters),
                "classes": sorted(line.strip() for line in classes.splitlines() if line.startswith("class ")),
                "seedSupported": seeds.strip() == "1"}

    with ThreadPoolExecutor(max_workers=8) as pool:
        evidence = dict(pool.map(inspect, members))
    if validate:
        validate_qdiscs(plan, members, evidence)
    return evidence


def validate_qdiscs(plan, members, evidence):
    for member in members:
        inspected = evidence[str(member["id"])]
        stats, filters = inspected["qdiscs"], inspected["filters"]
        expected = {(f"1:{peer['id'] + 10}", int(ipaddress.IPv4Address(peer["host"])))
                    for peer in plan.members if peer != member}
        routes = set()
        for rule in filters:
            options = rule.get("options", {})
            match = options.get("match", {})
            if ("flowid" in options and match.get("mask") == "ffffffff" and match.get("off") == 16):
                routes.add((options["flowid"], int(match["value"], 16)))
        netem = [q for q in stats if q["kind"] == "netem"]
        options = [q.get("options", {}) for q in netem]
        if (len(netem) != len(expected)
                or {q.get("parent") for q in netem} != {parent for parent, _ in expected}
                or any(q["kind"] not in ("htb", "netem") for q in stats)
                or any(o.get("limit") != plan.config["queuePackets"] or o.get("rate")
                       or o.get("reorder") or o.get("gap") for o in options)
                or routes != expected or any(f.get("pref") == 1 for f in filters)):
            raise InfrastructureFailure(f"Node {member['id']} qdisc or destination filter mismatch")


def network_qualification_key(plan, host, container_tc):
    return {"bootId": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
            "host": {field: host[field] for field in ("kernel", "docker", "compose", "hostTc")},
            "containerTc": container_tc,
            "networkSha256": plan.network_hash, "shapingProfile": plan.effective(plan.image)["shapingProfile"],
            "members": plan.members, "subnet": plan.config["subnet"],
            "queuePackets": plan.config["queuePackets"], "ceilingMbit": plan.config["ceilingMbit"]}


def qdisc_configuration(evidence):
    return {node: {"classes": value["classes"], "filters": value["filters"],
                   "seedSupported": value["seedSupported"],
                   "qdiscs": {q["handle"]: {"kind": q["kind"], "parent": q.get("parent"),
                              "options": {k: v for k, v in q.get("options", {}).items()
                                          if k not in ("direct_packets_stat", "seed")}}
                              for q in value["qdiscs"]}}
            for node, value in evidence.items()}


QUALIFICATION_ERROR = "No matching passing network qualification. Run orchestrator.network_audit for this profile."


class QualificationRequired(RuntimeError):
    """A missing or incompatible qualification must be fixed before running."""


def find_qualification(results, key, qdiscs_before=None):
    expected = qdisc_configuration(qdiscs_before) if qdiscs_before is not None else None
    checked_tools = set()
    partial = expected is None and key.get("containerTc") is None
    paths = results.resolve().glob("network-audits/*/audit.json")
    # Audit directory suffix is its UTC start time, independent of the run/config hash.
    for path in sorted(paths, key=lambda p: p.parent.name.rsplit("-", 1)[-1], reverse=True):
        try:
            report = json.loads(path.read_text())
        except (OSError, UnicodeError, json.JSONDecodeError) as error:
            raise QualificationRequired(f"{QUALIFICATION_ERROR} Cannot read {path}: {error}") from error
        if not isinstance(report, dict) or not isinstance(report.get("qualificationKey"), dict):
            continue
        observed = report.get("qualificationKey") or {}
        if partial:
            if {k: v for k, v in observed.items() if k != "containerTc"} != {
                    k: v for k, v in key.items() if k != "containerTc"}:
                continue
            tools = observed.get("containerTc")
            if tools in checked_tools:
                continue
            checked_tools.add(tools)
        elif observed != key:
            continue
        if report.get("status") == "PASS" and isinstance(report.get("qdiscsBefore"), dict):
            try:
                if expected is None or qdisc_configuration(report["qdiscsBefore"]) == expected:
                    return {"path": str(path), "sha256": sha(path)}
            except (TypeError, KeyError) as error:
                raise QualificationRequired(f"{QUALIFICATION_ERROR} Invalid qdisc evidence in {path}.") from error
        if not partial:
            break
    raise QualificationRequired(QUALIFICATION_ERROR)


def verify_network(compose, plan, results, env, timings):
    @contextmanager
    def timed(label):
        started = time.monotonic_ns()
        try:
            yield
        finally:
            timings[label] = time.monotonic_ns() - started

    timings.update(networkConnectivityVerification=0, networkConditionalDiagnostics=0)
    mismatch = None
    with timed("networkConfigurationValidation"):
        env["containerTc"] = compose.node(plan.members[0], "tc", "-V").stdout.strip()
        env["qdiscsBefore"] = qdiscs(compose, plan, plan.members, validate=False)
        try:
            validate_qdiscs(plan, plan.members, env["qdiscsBefore"])
        except InfrastructureFailure as failure:
            mismatch = str(failure)
        if not plan.debug:
            key = network_qualification_key(plan, env, env["containerTc"])
            env["networkQualification"] = find_qualification(results, key)
            qualified = json.loads(Path(env["networkQualification"]["path"]).read_text())
            intended = qdisc_configuration(qualified["qdiscsBefore"])
            actual = qdisc_configuration(env["qdiscsBefore"])
            different = sorted(node for node in intended.keys() | actual.keys()
                               if intended.get(node) != actual.get(node))
            if different:
                mismatch = mismatch or "Installed qdiscs differ from the qualified profile"
            env["networkConfigurationCheck"] = {"differentReplicas": different, "pass": mismatch is None}
    if mismatch:
        with timed("networkConditionalDiagnostics"):
            env["networkDiagnostics"] = {"reason": mismatch, "action":
                "Compare retained qdiscs with the qualified profile and generated shape scripts. "
                "Run the comprehensive audit if the network configuration intentionally changed."}
        raise InfrastructureFailure(mismatch)
    with timed("networkConnectivityVerification"):
        env["preflight"] = preflight(compose, plan)
    failed = [row for row in env["preflight"] if not row["pass"]]
    if failed:
        with timed("networkConditionalDiagnostics"):
            members = {member["id"]: member for member in plan.members}

            def diagnose(row):
                source, target = members[row["source"]], members[row["target"]]
                return dict(source=row["source"], target=row["target"],
                            **measure_peer(compose, source, target, None, 6, "0.1", min_replies=1))

            with ThreadPoolExecutor(max_workers=min(12, len(failed))) as pool:
                env["preflightEscalation"] = list(pool.map(diagnose, failed))
            if not all(row["pass"] for row in env["preflightEscalation"]):
                raise InfrastructureFailure("Targeted connectivity recheck failed. See env.json.")
            affected = [members[node] for node in sorted({row[key] for row in failed for key in ("source", "target")})]
            verified = env["qdiscsAfterConnectivityRecheck"] = qdiscs(compose, plan, affected, validate=False)
            validate_qdiscs(plan, affected, verified)
            before = {node: env["qdiscsBefore"][node] for node in verified}
            if qdisc_configuration(verified) != qdisc_configuration(before):
                raise InfrastructureFailure("Shaping changed during targeted connectivity recheck. See env.json.")
            env["preflightRecovered"] = True
            announce("  connectivity recovered on targeted recheck; shaping verified")


def sleep_until(deadline):
    time.sleep(max(0, deadline - time.monotonic()))


def announce(message):
    print(message, flush=True)


def workload_progress(epoch, timeline, done, ramp=0, closed_loop=False):
    target = "target concurrency" if closed_loop else "full rate"
    phases = ([(0, "warm-up ramp"), (ramp, f"warm-up at {target}")] if 0 < ramp < timeline["warmup"]
              else [(0, "warm-up")])
    phases.append((timeline["warmup"], "measurement"))
    if "inject" in timeline:
        phases.extend(((timeline["inject"], "fault window"), (timeline["heal"], "recovery measurement")))
    end = timeline["measureEnd"]
    phases.append((end, "cooldown/drain"))
    for (begin, label), finish in zip(phases, [start for start, _ in phases[1:]]
                                     + [timeline.get("cooldownEnd", end + 20)]):
        if done.wait(max(0, epoch + begin - time.monotonic())):
            return
        while not done.is_set():
            now = time.monotonic()
            remaining = epoch + finish - now
            if remaining <= 0:
                break
            announce(f"  {label} | workload {now - epoch:.0f}s elapsed, {math.ceil(remaining)}s to phase end")
            if done.wait(min(30, remaining)):
                return


def partition_batches(compose, members, target_ids, *, heal):
    def apply(member):
        started = time.monotonic_ns()
        commands = ([clear_partition()] if heal else
                    [drop_filter(peer["host"]) for peer in members
                     if (member["id"] in target_ids) != (peer["id"] in target_ids)])
        batch = "".join(shlex.join(args[1:]) + "\n" for args in commands)
        try:
            result = compose.node(member, "tc", "-batch", "-", input=batch, check=False)
            error = (result.stderr or result.stdout or f"tc exited {result.returncode}") if result.returncode else None
        except (OSError, subprocess.SubprocessError) as failure:
            error = str(failure)
        return {"node": member["id"], "startMonoNs": started, "endMonoNs": time.monotonic_ns(),
                "error": error}

    with ThreadPoolExecutor(max_workers=min(8, len(members))) as pool:
        return list(pool.map(apply, members))


class AttemptFailure(RuntimeError):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def process_problem(states, ready_nodes, expected_stops=(), clients_finished=False):
    ambiguous = None
    for service, state in sorted(states.items()):
        status, code = state["Status"], state["ExitCode"]
        if state["Running"]:
            if clients_finished and service.startswith("client-"):
                ambiguous = ("AMBIGUOUS", f"{service} still running after client wait")
            if service in expected_stops:
                ambiguous = ("AMBIGUOUS", f"{service} still running after fault injection")
            continue
        if status == "exited" and not state["OOMKilled"] and not state["Error"]:
            if service in expected_stops and code == 137:
                continue
            if clients_finished and service.startswith("client-") and code == 0:
                continue
            if service in ready_nodes and 0 <= code < 128:
                return "PROTOCOL_FAILED", f"{service} unexpectedly exited ({code})"
        ambiguous = ("AMBIGUOUS", f"{service} in state {status} with exit {code}")
    return ambiguous


def container_states(compose):
    ids = compose("--profile", "clients", "ps", "-aq").stdout.split()
    if not ids:
        return {}
    containers = json.loads(command("docker", "inspect", *ids, timeout=15).stdout)
    return {entry["Config"]["Labels"]["com.docker.compose.service"]: entry["State"]
            for entry in containers}


def observed_leader(rows, threshold):
    now = time.monotonic_ns()
    fresh = [row for row in rows if now - row["mono"] < 3_000_000_000]
    leaders = [row for row in fresh if row["leader"] == row["node"]
               and sum(ballot(peer) == ballot(row) and peer["leader"] == row["node"]
                       for peer in fresh) >= threshold]
    return leaders[0] if len(leaders) == 1 else None


def fresh_target_observations(samples, expected, cutoff):
    return set(samples) == expected and all(
        row["cutoffMonoNs"] == cutoff and cutoff <= row["sampledMonoNs"] <= cutoff + 3_000_000_000
        for row in samples.values())


def select_owner(samples, expected, cutoff):
    if not fresh_target_observations(samples, expected, cutoff):
        return None, "WPaxos owner observations were missing or stale"
    counts = {node: row["distinctRequests"] for node, row in samples.items()}
    if not any(counts.values()):
        return None, "No still-active WPaxos owner handled a distinct request in the preceding 15 seconds"
    owner = min(counts, key=lambda node: (-counts[node], node))
    return {"node": owner, "role": "active-owner", "distinctRequests": counts[owner],
            "requestShare": counts[owner] / sum(counts.values()),
            "affectedKeys": [f"key-{key}" for key in samples[owner]["ownedKeys"]]}, None


def target_observations(directory, members, cutoff):
    signal = directory / "sync" / "target-cutoff"
    pending = signal.with_suffix(".tmp")
    pending.write_text(f"{cutoff}\n")
    pending.replace(signal)
    files = {member["id"]: directory / f"node-{member['id']}/data/target-activity.json" for member in members}
    deadline = cutoff + 2_500_000_000
    while time.monotonic_ns() < deadline and not all(path.exists() for path in files.values()):
        time.sleep(.025)
    return {node: json.loads(path.read_text()) for node, path in files.items() if path.exists()}


def inject(compose, plan, epoch_s, checkpoint, expected_stops):
    sleep_until(epoch_s + plan.timeline["inject"])
    announce(f"  injecting {plan.kind} at workload +{time.monotonic() - epoch_s:.1f}s")
    checkpoint("beforeFault")
    progress = compose.progress()
    latest = {row["node"]: row for row in progress}
    kinds = "leader-owner-crash" if plan.kind in TARGET_FAULTS else plan.kind
    selection = {}
    if not plan.wpaxos:
        threshold = plan.quorums["phaseTwo"] if plan.paxos else len(plan.members) // 2 + 1
        leader = observed_leader(latest.values(), threshold)
    if kinds == "leader-owner-crash":
        reason = None
        if plan.wpaxos:
            cutoff = time.monotonic_ns()
            samples = target_observations(compose.directory, plan.members, cutoff)
            owner, reason = select_owner(samples, {member["id"] for member in plan.members}, cutoff)
            selection = {"ownerObservationCutoffMonoNs": cutoff, "ownerObservations": samples,
                         "target": owner}
        else:
            if leader is None:
                reason = "Targeted fault had no uniquely observed leader"
            else:
                cutoff = time.monotonic_ns()
                samples = target_observations(compose.directory, plan.members, cutoff)
                current = {row["node"]: row for row in compose.progress(compose.logs(tail=6))}
                leader = observed_leader(current.values(), threshold)
                selection = {"leaderObservationCutoffMonoNs": cutoff, "leaderObservations": samples,
                             "rolesAtSelection": current}
                if leader is None:
                    reason = "Targeted fault had no uniquely observed leader at injection"
                else:
                    node = leader["node"]
                    complete = fresh_target_observations(samples, {m["id"] for m in plan.members}, cutoff)
                    total = sum(row["distinctRequests"] for row in samples.values()) if complete else 0
                    selection["target"] = {"node": node, "role": "leader", "requestShare": (
                        samples[node]["distinctRequests"] / total if total else None),
                        "distinctRequests": samples[node]["distinctRequests"] if complete else None,
                        "requestShareBasis": "distinct leader-local submissions"}
        if reason is not None:
            json_write(compose.directory / "fault.json",
                       {"kind": kinds, "scheduledInjectSeconds": plan.timeline["inject"],
                        "rolesBefore": latest, **selection, "error": reason})
            raise AttemptFailure("FAULT_NOT_EXECUTABLE", reason)
        target = [plan.members[selection["target"]["node"]]]
    elif kinds == "node-crash":
        target = [plan.members[plan.fault["node"]]]
    else:
        target = [m for m in plan.members if m["region"] == plan.fault["region"]]
    if not plan.wpaxos:
        # A common target stays fixed even during an election.
        selection["observedLeaderAtInjection"] = leader["node"] if leader is not None else None
    names = [f"node-{m['id']}" for m in target]
    event = {"kind": kinds, "nodes": [m["id"] for m in target], "scheduledInjectSeconds": plan.timeline["inject"],
             "scheduledHealSeconds": plan.timeline["heal"], "rolesBefore": latest, **selection,
             "injectMonoNs": time.monotonic_ns()}
    if kinds == "region-partition":
        event["partitionApply"] = partition_batches(compose, plan.members, {m["id"] for m in target}, heal=False)
        if any(row["error"] is not None for row in event["partitionApply"]):
            json_write(compose.directory / "fault.json", event)
            raise InfrastructureFailure("Regional partition did not apply on every replica")
    else:
        try:
            compose("kill", "-s", "SIGKILL", *names)
        except (OSError, subprocess.SubprocessError, KeyboardInterrupt):
            json_write(compose.directory / "fault.json", event)
            raise
        expected_stops.update(names)
    event["injectedMonoNs"] = time.monotonic_ns()
    json_write(compose.directory / "fault.json", event)
    sleep_until(epoch_s + plan.timeline["heal"])
    announce(f"  initiating recovery at workload +{time.monotonic() - epoch_s:.1f}s")
    checkpoint("beforeHeal")
    target_ids = {m["id"] for m in target}
    frontier_samples = {row["node"]: row for row in compose.progress() if row["node"] not in target_ids}
    sampled_at = time.monotonic_ns()
    fresh = [row for row in frontier_samples.values() if sampled_at - row["mono"] < 3_000_000_000]
    event["survivingFrontierSamples"] = fresh
    event["referenceCommit"] = max((row["commit"] for row in fresh), default=None)
    if plan.wpaxos:
        event["referenceCommit"] = None
        samples, slots = wpaxos_frontier(compose.directory, plan.members, target_ids)
        event["wpaxosFrontierSamples"] = samples
        event["referenceDecidedSlots"] = slots
    if plan.paxos:
        prefix = event["referenceCommit"]
        event["referenceDecidedTail"] = sorted({slot for row in fresh for slot in row["decidedTail"]
                                                if slot > prefix})
    event["healMonoNs"] = time.monotonic_ns()
    if kinds == "region-partition":
        event["partitionHeal"] = partition_batches(compose, plan.members, target_ids, heal=True)
        if any(row["error"] is not None for row in event["partitionHeal"]):
            json_write(compose.directory / "fault.json", event)
            raise InfrastructureFailure("Regional partition did not heal on every replica")
        restored = plan.members
    else:
        try:
            compose("start", *names)
        except (OSError, subprocess.SubprocessError, KeyboardInterrupt):
            json_write(compose.directory / "fault.json", event)
            raise
        expected_stops.clear()
        restored = target
    event["healedMonoNs"] = time.monotonic_ns()
    if plan.wpaxos and samples:
        reference = compose.directory / "sync" / "wpaxos-reference"
        pending = reference.with_suffix(".tmp")
        pending.write_text("".join(f"{key} {max(decided)}\n" for key, decided in sorted(slots.items()) if decided))
        pending.replace(reference)
    json_write(compose.directory / "fault.json", event)
    return event, restored, target_ids


@contextmanager
def host_lock():
    with Path("/tmp/geo-consensus-benchmark.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as failure:
            raise RuntimeError("Another local benchmark holds the host lock") from failure
        yield


def image_identity(reference):
    image = json.loads(command("docker", "image", "inspect", reference).stdout)[0]
    labels = image["Config"].get("Labels") or {}
    return {"id": image["Id"], "digests": image.get("RepoDigests"),
            "commit": labels.get("org.opencontainers.image.revision")}


def config_digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, allow_nan=False).encode()).hexdigest()


def identify(plan):
    effective = plan.effective(image_identity(plan.image))
    return config_digest(effective)[:20], effective


def quarantine_path(results, effective):
    family = {"wpaxos": "wpaxos", "multipaxos": "paxos", "flexible-multipaxos": "paxos"}.get(
        effective.get("protocol"), "raft")
    return results / f"{family}-quarantine" / (effective["image"]["id"].removeprefix("sha256:") + ".json")


class InfrastructureFailure(RuntimeError):
    """A benchmark attempt recorded an infrastructure failure."""


def run(plan, results, expected=None, reuse=None):
    run_id, effective = identify(plan)
    if expected is not None and config_digest(expected) != config_digest(effective):
        raise RuntimeError(f"Run environment differs from the planned configuration: {run_id}")
    image = effective["image"]["id"] if expected is not None else plan.image
    with host_lock():
        if reuse is not None:
            maximum, require_pass = reuse
            state = attempt_status(results, run_id, effective, maximum, require_pass)
            if state["state"] == "COMPLETED":
                attempt_path = Path(state["completed"]["attempt"])
                session.record_reuse(attempt_path, {k: state["completed"][k] for k in ("recheck",)
                                                    if k in state["completed"]})
                return attempt_path
            if state["state"] != "PENDING":
                raise RuntimeError(f"Run {run_id}: {state['state']}: {state.get('reason', 'already running')}")
        base = results.resolve() / "runs" / run_id
        base.mkdir(parents=True, exist_ok=True)
        quarantine = quarantine_path(results, effective)
        if quarantine.exists():
            raise RuntimeError(f"Benchmark implementation is quarantined: {quarantine}")
        previous = sorted(base.glob("attempt-*"))
        attempt = max((int(path.name.split("-")[-1]) for path in previous), default=0) + 1
        for stale in previous:
            progress = stale / "status.json"
            if progress.exists() and json.loads(progress.read_text())["status"] == "RUNNING":
                if (stale / "compose.json").is_file():
                    Compose(stale, f"geo-{run_id}-{int(stale.name.split('-')[-1])}")(
                        "--profile", "clients", "down", "--remove-orphans")
                json_write(progress, {**json.loads(progress.read_text()),
                                     "status": "INTERRUPTED", "error": "Interrupted attempt",
                                     "correctness": "NOT_CHECKED", "endedEpochNs": time.time_ns()})
        directory = base / f"attempt-{attempt:03d}"
        directory.mkdir()
        session.record_attempt(directory)
        compose = Compose(directory, f"geo-{run_id}-{attempt}")
        json_write(directory / "config.json", effective)
        env = {}
        timings = {}
        phase, phase_start = "startup", time.monotonic_ns()

        started = {"startedEpochNs": time.time_ns(), "startedMonoNs": time.monotonic_ns(), "pid": os.getpid(),
                   "processToken": process_token(os.getpid())}
        def running_status(phase):
            json_write(directory / "status.json", {"status": "RUNNING", "correctness": "NOT_CHECKED",
                                                   **started, "phase": phase})

        def advance(next_phase):
            nonlocal phase, phase_start
            now = time.monotonic_ns()
            timings[phase] = now - phase_start
            phase, phase_start = next_phase, now
            json_write(directory / "timings.json", timings)
            running_status(next_phase)
            if next_phase not in ("finished", "workloadExecution"):
                announce(f"  {next_phase} | attempt {(now - started['startedMonoNs']) / 1e9:.0f}s elapsed")
        running_status(phase)
        announce(f"  {run_id}/{directory.name} startup")
        workload_done = Event()
        ticker = None
        active = False
        failure = None
        failure_status = "AMBIGUOUS"
        correctness = "NOT_CHECKED"
        ready_nodes = set()
        expected_stops = set()
        clients_finished = False

        def checkpoint(label):
            states = container_states(compose)
            env.setdefault("processChecks", {})[label] = states
            if label == "beforeCleanup" and not ready_nodes:
                ready_nodes.update(f"node-{row['node']}" for row in compose.progress())
            problem = process_problem(states, ready_nodes, expected_stops, clients_finished)
            if problem is not None:
                raise AttemptFailure(*problem)
            if label in ("beforeFault", "beforeHeal", "afterWorkload"):
                expected = {f"node-{m['id']}" for m in plan.members}
                expected.update(f"client-{i}" for i in range(len(plan.regions)))
                if not expected <= states.keys():
                    raise AttemptFailure("AMBIGUOUS", "Missing container state for a launched service")

        try:
            env.update(host_evidence(plan, base))
            if not plan.smoke and env["physicalQualificationBlockers"]:
                raise InfrastructureFailure("; ".join(env["physicalQualificationBlockers"]))
            if not plan.debug:
                find_qualification(results, network_qualification_key(plan, env, None))
            if not plan.debug:
                (directory / "network.json").write_bytes(plan.network_path.read_bytes())
            render(plan, directory, image=image)
            compose("--profile", "clients", "config", "--quiet")
            env["clockBracketsNs"] = clock_evidence(image)
            env["qdiscScriptSha256"] = {str(m["id"]): sha(directory / f"node-{m['id']}" / "shape.sh")
                                         for m in plan.members}
            active = True
            if not plan.wpaxos:
                compose("up", "-d", f"node-{plan.preferred}")
            compose("up", "-d")
            if plan.wpaxos:
                ready = wait_wpaxos(compose, plan)
                if all(row.get("ready") == 1 for row in ready.values()):
                    env["wpaxosReady"] = ready
                else:
                    env["initialOwnership"] = ready
            else:
                env["initialLeader"] = wait_leader(compose, plan.members, paxos=plan.paxos)
            ready_nodes.update(f"node-{m['id']}" for m in plan.members)
            advance("networkPreflight")
            verify_network(compose, plan, results, env, timings)
            json_write(directory / "env.json", env)
            advance("clientStartup")
            clients = [f"client-{i}" for i in range(len(plan.regions))]
            compose("up", "-d", "--no-deps", *clients)
            until = time.monotonic() + 100
            while len(list(directory.glob("client-*/results/region-*-client-*/ready"))) != len(clients):
                if time.monotonic() >= until:
                    raise RuntimeError("Regional clients did not initialize before the start barrier")
                time.sleep(.1)
            if plan.require_initial_leader or plan.geo_scores:
                elected = wait_leader(compose, plan.members, seconds=5, paxos=plan.paxos)
                env["leaderBeforeWorkload"] = elected
                if plan.require_initial_leader and elected["node"] != plan.preferred:
                    raise AttemptFailure("CONTROL_MISMATCH",
                                         f"Requested leader {plan.preferred}, elected {elected['node']}")
            epoch_ms, epoch_ns, clock_bracket = start_clock_evidence()
            epoch_s = epoch_ns / 1e9
            env["startEpochMillis"] = epoch_ms
            env["startMonoNs"] = epoch_ns
            env["startClockBracketNs"] = clock_bracket
            # Schedule nearby in-window samples without coordinating with the message path.
            offsets = [plan.timeline["warmup"] + .005, plan.timeline["measureEnd"] - .10]
            if plan.kind != "none":
                offsets.append(plan.timeline["inject"] - .10)
            schedule = directory / "sync" / "counter-schedule"
            pending_schedule = schedule.with_suffix(".tmp")
            pending_schedule.write_text("".join(f"{epoch_ns + round(offset * 1e9)}\n"
                                                for offset in sorted(offsets)))
            pending_schedule.replace(schedule)
            temporary = directory / "sync" / "epoch.tmp"
            temporary.write_text(f"{epoch_ms}\n")
            temporary.replace(directory / "sync" / "start-epoch-ms")
            advance("workloadExecution")
            env["workloadHostSamples"] = {"start": host_activity_sample()}
            ticker = Thread(target=workload_progress, args=(epoch_s, plan.timeline, workload_done,
                                     plan.config["workload"].get("rampUpSeconds", 0)), daemon=True)
            ticker.start()
            restored = None
            if plan.kind != "none":
                try:
                    fault, restored, ids = inject(compose, plan, epoch_s, checkpoint, expected_stops)
                finally:
                    artifact = directory / "fault.json"
                    if artifact.exists():
                        event = json.loads(artifact.read_text())
                        for label, start, end in (("faultApplication", "injectMonoNs", "injectedMonoNs"),
                                                  ("faultHealing", "healMonoNs", "healedMonoNs")):
                            if start in event:
                                timings[label] = event.get(end, time.monotonic_ns()) - event[start]
            with ThreadPoolExecutor(max_workers=1) as pool:
                after = pool.submit(audit_preflight, compose, plan, ids) if restored else None
                containers = [compose("ps", "-aq", name).stdout.strip() for name in clients]
                exits = command("docker", "wait", *containers,
                                timeout=max(20, epoch_s + plan.timeline["measureEnd"] + 20 - time.monotonic()))
                clients_finished = True
                if "cooldownEnd" in plan.timeline:
                    sleep_until(epoch_s + plan.timeline["cooldownEnd"])
                env["workloadHostSamples"]["end"] = host_activity_sample()
                workload_done.set()
                checkpoint("afterWorkload")
                if exits.stdout.split() != ["0"] * len(clients):
                    raise AttemptFailure("AMBIGUOUS", "Unexpected client wait results")
                if restored:
                    env["postHealPreflight"] = after.result()
                    advance("postHealVerification")
                    confirm_rtt(compose, plan, env["postHealPreflight"])
                    env["qdiscsAfterHeal"] = qdiscs(compose, plan, restored)
                    before_heal = {str(m["id"]): env["qdiscsBefore"][str(m["id"])] for m in restored}
                    if qdisc_configuration(env["qdiscsAfterHeal"]) != qdisc_configuration(before_heal):
                        failure_status = "INFRA_FAILED"
                        failure = "Restored qdisc configuration differs from the preflight"
                    elif not all(p["pass"] for p in env["postHealPreflight"]):
                        failure_status = "INFRA_FAILED"
                        failure = "Post-heal peer RTT or connectivity failed verification"
            advance("evidenceCollection")
            env["qdiscStatsAfterRun"] = {
                str(member["id"]): qdisc_stats(compose, member) for member in plan.members
            }
            logs = compose.logs()
            progress = compose.progress(logs)
            if not progress:
                raise AttemptFailure("AMBIGUOUS", "No replica progress evidence was collected")
            for name in clients:
                outputs = list((directory / name / "results").glob("region-*-client-*"))
                if len(outputs) != 1 or any(not (outputs[0] / file).is_file()
                                           for file in ("config.yaml", "operations.csv", "traffic.csv")):
                    raise AttemptFailure("AMBIGUOUS", f"Missing workload evidence for {name}")
            json_write(directory / "node-progress.json", progress)
            if plan.geo_scores:
                json_write(directory / "geo-transfers.json", transfer_events(logs))
            if plan.wpaxos:
                json_write(directory / "wpaxos-ownership.json", wpaxos_ownership_events(logs))
                if "phaseTwo" in plan.wpaxos_config:
                    json_write(directory / "wpaxos-phase2.json", wpaxos_phase_two_events(logs))
            if restored:
                # The cooldown preserves client drain, but does not extend the catch-up observation.
                cutoff = epoch_ns + round(plan.timeline["measureEnd"] * 1e9)
                if plan.wpaxos:
                    fault["catchUp"] = {}
                    for node in ids:
                        evidence = directory / f"node-{node}" / "data/wpaxos-catchup"
                        observed = int(evidence.read_text()) if evidence.exists() else None
                        fault["catchUp"][str(node)] = observed if observed is not None and observed <= cutoff else None
                else:
                    frontier = fault["referenceCommit"]
                    if fault.get("referenceDecidedTail"):
                        frontier = max(frontier, max(fault["referenceDecidedTail"]))
                    fault["catchUp"] = {str(node): next(
                        (r["mono"] for r in progress if r["node"] == node and fault["healMonoNs"] <= r["mono"] <= cutoff
                         and frontier is not None and r["applied"] >= frontier), None) for node in ids}
                json_write(directory / "fault.json", fault)
            json_write(directory / "env.json", env)
            summary = write_report(directory)
            stats = next(row for row in summary["cohorts"] if row["operation"] == row["region"] == "all")
            p95 = stats["latency"]["p95Ns"]
            announce(f"  measurement | {stats['arrivalGoodputPerSecond']:.1f} successful ops/s "
                     f"| {stats['successes']}/{stats['offered']} successful "
                     f"| p95 {f'{p95 / 1e6:.1f} ms' if p95 is not None else 'n/a'} "
                     f"| generator {'healthy' if summary['generator']['schedulingHealthy'] else 'scheduling-limited'}")
            advance("correctnessChecking")
            correctness = check_run(directory, enabled=plan.config.get("checkHistory", True))["status"]
            if correctness == "FAIL":
                quarantine.parent.mkdir(parents=True, exist_ok=True)
                json_write(quarantine, {"image": effective["image"], "attempt": str(directory)})
        except KeyboardInterrupt:
            failure_status = "INTERRUPTED"
            failure = "Run interrupted"
            raise
        except AttemptFailure as error:
            failure_status, failure = error.status, str(error)
        except InfrastructureFailure as error:
            failure_status, failure = "INFRA_FAILED", str(error)
        except QualificationRequired as error:
            failure_status, failure = "QUALIFICATION_REQUIRED", str(error)
        except Exception as error:
            failure = f"{type(error).__name__}: {error}"
            if isinstance(error, subprocess.CalledProcessError):
                failure += "\n" + (error.stderr or error.stdout or "")
        finally:
            workload_done.set()
            if ticker is not None:
                ticker.join()
            advance("cleanup")
            if active:
                try:
                    checkpoint("beforeCleanup")
                except AttemptFailure as error:
                    if failure_status != "INTERRUPTED" and (failure is None or
                            failure_status in ("INFRA_FAILED", "QUALIFICATION_REQUIRED")
                            or error.status == "PROTOCOL_FAILED"):
                        failure_status = error.status
                        failure = f"{failure}; {error}" if failure else str(error)
                except (OSError, RuntimeError, subprocess.SubprocessError, ValueError, KeyError) as error:
                    if failure_status != "INTERRUPTED":
                        failure_status = "AMBIGUOUS"
                        failure = (failure or "") + f"\nCould not verify process status: {error}"
                try:
                    (directory / "compose.log").write_text(compose.logs())
                except (OSError, subprocess.SubprocessError) as error:
                    failure = (failure or "") + f"\nLog collection failed: {error}"
                try:
                    cleanup = compose("--profile", "clients", "down", "--remove-orphans", check=False)
                    if cleanup.returncode:
                        env["cleanupError"] = cleanup.stderr or cleanup.stdout or f"Compose down exited {cleanup.returncode}"
                except (OSError, subprocess.SubprocessError) as error:
                    env["cleanupError"] = str(error)
            advance("finished")
            json_write(directory / "env.json", env)
            status = "PROTOCOL_FAILED" if correctness == "FAIL" else failure_status if failure else "COMPLETED"
            json_write(directory / "status.json", {"schemaVersion": 2, "status": status, "error": failure,
                        "correctness": correctness, **started, "endedEpochNs": time.time_ns(),
                        **({"cleanupError": env["cleanupError"]} if env.get("cleanupError") else {})})
            announce(f"  {directory.name} {status} | {(time.monotonic_ns() - started['startedMonoNs']) / 1e9:.0f}s"
                     + (f" | {failure}" if failure else f" | correctness {correctness}"))
        if correctness == "FAIL":
            raise RuntimeError(f"{directory}: {plan.protocol} failed linearizability checking")
        if env.get("cleanupError"):
            raise AttemptFailure("AMBIGUOUS", f"{directory}: cleanup failed: {env['cleanupError']}")
        if failure:
            if failure_status == "INFRA_FAILED":
                raise InfrastructureFailure(f"{directory}: {failure}")
            if failure_status == "QUALIFICATION_REQUIRED":
                session.mark("BLOCKED")
                raise QualificationRequired(f"{directory}: {failure} Use the same --results {results.resolve()}.")
            raise AttemptFailure(failure_status, f"{directory}: {failure}")
        return directory


def run_with_attempt_budget(plan, results, maximum):
    if maximum < 1:
        raise RuntimeError("Infrastructure attempt budget exhausted")
    for remaining in range(maximum - 1, -1, -1):
        try:
            return run(plan, results)
        except InfrastructureFailure:
            if not remaining:
                raise


def process_token(pid):
    try:
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        tail = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return None if tail[0] == "Z" else f"{boot}:{tail[19]}"
    except (OSError, IndexError):
        return None


def legacy_qualification_stop(row, effective):
    if (row["status"] != "AMBIGUOUS" or row.get("schemaVersion") != 2
            or row.get("error") != f"RuntimeError: {QUALIFICATION_ERROR}"
            or row.get("correctness") != "NOT_CHECKED" or not row.get("endedEpochNs")):
        return False
    directory = Path(row["attempt"])
    env = json.loads((directory / "env.json").read_text()) if (directory / "env.json").is_file() else {}
    states = env.get("processChecks", {}).get("beforeCleanup", {})
    expected_nodes = {f"node-{m['id']}" for m in effective.get("members", [])}
    return (bool(expected_nodes) and states.keys() == expected_nodes
            and all(state.get("Running") and state.get("Status") == "running" for state in states.values())
            and "qdiscsBefore" in env and "startMonoNs" not in env and not env.get("cleanupError")
            and not (directory / "sync/start-epoch-ms").exists())


def attempt_status(results, run_id, effective, maximum, require_pass=False):
    base = results.resolve() / "runs" / run_id
    attempts = []
    for path in sorted(base.glob("attempt-*"), key=lambda p: int(p.name.split("-")[-1])):
        status_file = path / "status.json"
        status = json.loads(status_file.read_text()) if status_file.is_file() else {"status": "AMBIGUOUS"}
        attempts.append({"attempt": str(path), **status})
    consumed = sum(row["status"] == "INFRA_FAILED" for row in attempts)
    result = {"attempts": attempts, "remainingInfrastructureAttempts": max(0, maximum - consumed)}
    if quarantine_path(results, effective).exists():
        return dict(result, state="BLOCKED", reason="Implementation is quarantined")
    completed = []
    active = None
    for row in attempts:
        status = row["status"]
        if row.get("cleanupError") or (status == "INFRA_FAILED" and row.get("schemaVersion") != 2):
            return dict(result, state="BLOCKED", reason="Attempt cleanup or legacy classification requires review")
        if status in ("PROTOCOL_FAILED", "FAULT_NOT_EXECUTABLE") or row.get("correctness") == "FAIL":
            return dict(result, state="FAILED", reason=status)
        if status == "RUNNING":
            token = row.get("processToken")
            if token and token == process_token(row.get("pid")):
                active = row
            elif "processToken" not in row:
                return dict(result, state="BLOCKED", reason="Legacy active attempt requires review")
        elif status == "COMPLETED":
            config = Path(row["attempt"]) / "config.json"
            if not config.is_file() or config_digest(json.loads(config.read_text())) != config_digest(effective):
                return dict(result, state="BLOCKED", reason="Retained attempt configuration does not match")
            completed.append(row)
        elif status not in ("INTERRUPTED", "INFRA_FAILED", "QUALIFICATION_REQUIRED") and not (
                legacy_qualification_stop(row, effective)):
            return dict(result, state="BLOCKED", reason=row.get("error") or status)
    if active:
        elapsed = (time.monotonic_ns() - active["startedMonoNs"] if "startedMonoNs" in active
                   else time.time_ns() - active["startedEpochNs"])
        return dict(result, state="RUNNING", current=active, elapsedSeconds=max(0, elapsed / 1e9))
    if completed:
        row = completed[-1]
        if require_pass and row.get("correctness") != "PASS":
            attempt = Path(row["attempt"])
            original = attempt / "correctness.json"
            digest = json.loads(original.read_text()).get("historySha256") if original.exists() else None
            checks = [{**json.loads(path.read_text()), "evidence": str(path.relative_to(attempt))}
                      for path in sorted(attempt.glob("correctness-rechecks/*.json"))]
            if not digest and checks and (attempt / "history.jsonl.zst").is_file():
                with (attempt / "history.jsonl.zst").open("rb") as stream:
                    digest = hashlib.file_digest(stream, "sha256").hexdigest()
            matching = [check for check in checks if digest and check.get("historySha256") == digest]
            if any(check["status"] == "FAIL" for check in matching):
                return dict(result, state="FAILED", reason="Offline correctness check failed")
            passed = next((check for check in reversed(matching) if check["status"] == "PASS"), None)
            if passed is None:
                return dict(result, state="BLOCKED", reason="A passing correctness verdict is required",
                            completed=row)
            row = dict(row, recheck=passed)
        return dict(result, state="COMPLETED", completed=row)
    if consumed >= maximum:
        return dict(result, state="FAILED", reason="Infrastructure attempt budget exhausted",
                    infrastructureBudgetExhausted=True)
    return dict(result, state="PENDING")


def run_saved(plan, results, maximum, expected, require_pass=False, stop_file=None):
    run_id = config_digest(expected)[:20]
    for _ in range(maximum):
        state = attempt_status(results, run_id, expected, maximum, require_pass)
        if state["state"] == "COMPLETED":
            attempt_path = Path(state["completed"]["attempt"])
            session.record_reuse(attempt_path, {k: state["completed"][k] for k in ("recheck",)
                                                if k in state["completed"]})
            return attempt_path
        if state.get("infrastructureBudgetExhausted"):
            raise InfrastructureFailure(f"Run {run_id}: {state['reason']}")
        if state["state"] != "PENDING":
            raise RuntimeError(f"Run {run_id}: {state['state']}: {state.get('reason', 'already running')}")
        if stop_file is not None and stop_file.exists():
            session.mark("PAUSED")
            return None
        try:
            attempt = run(plan, results, expected, reuse=(maximum, require_pass))
        except InfrastructureFailure as failure:
            announce(f"  Infrastructure retry for {run_id}: {failure}")
            continue
        if not require_pass:
            return attempt
        state = attempt_status(results, run_id, expected, maximum, require_pass)
        if state["state"] != "COMPLETED":
            raise RuntimeError(f"Run {run_id}: {state.get('reason', state['state'])}")
        return attempt
    state = attempt_status(results, run_id, expected, maximum, require_pass)
    if state.get("infrastructureBudgetExhausted"):
        raise InfrastructureFailure(f"Run {run_id}: {state['reason']}")
    raise RuntimeError(f"Run {run_id}: {state.get('reason', 'Infrastructure failure was not recorded')}")


def run_suite(path, results, resume=False, stop_file=None):
    plan = json.loads(path.read_text())
    maximum = plan["maxInfrastructureAttempts"]
    if type(maximum) is not int or maximum < 1:
        raise ValueError("Suite requires an explicit positive infrastructure attempt budget")
    for index, entry in enumerate(plan["runs"], 1):
        if stop_file is not None and stop_file.exists():
            session.mark("PAUSED")
            break
        if isinstance(entry, str):
            entry = {"config": entry}
        entry = plan.get("defaults", {}) | entry
        run_plan = Plan((path.parent / entry["config"]).resolve(),
                        {key: value for key, value in entry.items() if key != "config"})
        run_id, effective = identify(run_plan)
        if run_plan.retry_settings:
            announce(f"Diagnostic {index}/{len(plan['runs'])} | {run_plan.protocol} "
                     f"{run_plan.config['workload']['globalRate']} ops/s seed {run_plan.seed} "
                     f"retry policy {run_plan.config['diagnosticRetryPolicy']}")
        if resume:
            attempt = run_saved(run_plan, results, maximum, effective, stop_file=stop_file)
        else:
            state = attempt_status(results, run_id, effective, maximum)
            if state["state"] in ("RUNNING", "FAILED", "BLOCKED"):
                raise RuntimeError(f"Run {run_id}: {state['state']}: {state.get('reason', 'already running')}")
            attempt = run_with_attempt_budget(run_plan, results, maximum)
        if attempt is not None:
            print(attempt, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for name in ("validate", "inspect-host", "run", "run-suite", "resume", "calibrate"):
        sub = commands.add_parser(name)
        sub.add_argument("config", type=Path)
        sub.add_argument("--results", type=Path, default=ROOT / "results")
        if name in ("run-suite", "resume", "calibrate"):
            sub.add_argument("--stop-file", type=Path)
        if name in ("run-suite", "resume"):
            sub.add_argument("--batch")
            sub.add_argument("--suite")
            sub.add_argument("--skip-blocked", action="store_true")
        if name == "calibrate":
            sub.add_argument("--policy", type=Path, required=True)
            sub.add_argument("--group", action="append", default=[])
            sub.add_argument("--reuse", type=Path, help="Explicit calibration reuse approvals")
            sub.add_argument("--print-identities", action="store_true", help="Inspect identities without running trials")
    for name in ("generate-plan", "freeze-plan", "list-batches", "status"):
        sub = commands.add_parser(name)
        sub.add_argument("config", type=Path)
        if name in ("generate-plan", "freeze-plan"):
            sub.add_argument("output", type=Path)
        if name in ("generate-plan", "list-batches", "status"):
            sub.add_argument("--results", type=Path, default=ROOT / "results")
        if name == "generate-plan":
            sub.add_argument("--policy", type=Path)
            sub.add_argument("--reuse", type=Path, help="Explicit calibration reuse approvals")
        if name in ("list-batches", "status"):
            sub.add_argument("--suite")
        if name == "status":
            sub.add_argument("--batch")
    for name in ("check", "report"):
        sub = commands.add_parser(name)
        sub.add_argument("attempt", type=Path)
        if name == "report":
            sub.add_argument("--parquet", action="store_true")
            sub.add_argument("--results", type=Path, default=ROOT / "results")
            sub.add_argument("--output", type=Path, help="Output directory for a cumulative plan report")
        else:
            sub.add_argument("--seconds", type=int, default=DEFAULT_SECONDS)
            sub.add_argument("--max-operations-per-key", type=int, default=DEFAULT_MAX_OPERATIONS)
    sub = commands.add_parser("export-evidence", help="Archive retained evidence without running experiments")
    sub.add_argument("--results", type=Path, required=True)
    sub.add_argument("--output", type=Path, required=True)
    sub.add_argument("--run", action="append", default=[], metavar="RUN_ID")
    sub.add_argument("--calibration", action="append", default=[], metavar="CALIBRATION_ID")
    sub.add_argument("--full-logs", action="store_true")
    sub.add_argument("--session", action="append", default=[], metavar="SESSION_ID")
    sub.add_argument("--include-reused", action="store_true", help="Include historical raw evidence referenced by sessions")
    sub = commands.add_parser("list-sessions", help="List retained execution session manifests")
    sub.add_argument("--results", type=Path, default=ROOT / "results")
    args = parser.parse_args()
    track = args.action in ("run", "run-suite", "resume") or (args.action == "calibrate" and not args.print_identities)
    with session.execution(args.results, args.action, args.config) if track else nullcontext():
        dispatch(args, parser)


def dispatch(args, parser):
    if args.action == "list-sessions":
        print(json.dumps(session.list_sessions(args.results), indent=2))
    elif args.action == "export-evidence":
        from orchestrator.evidence import export
        if args.include_reused and not args.session:
            parser.error("--include-reused requires --session")
        count = export(args.results, args.output, args.run, args.calibration, args.full_logs,
                       sessions=args.session, include_reused=args.include_reused)
        print(f"{args.output}: {count} attempts, {args.output.stat().st_size:,} bytes")
    elif args.action == "check":
        attempt = args.attempt.resolve()
        if not attempt.is_dir():
            parser.error("check requires an existing attempt directory")
        status = attempt / "status.json"
        if status.is_file() and json.loads(status.read_text()).get("status") == "RUNNING":
            parser.error("offline checking requires a finished attempt")
        if args.seconds <= 0 or args.max_operations_per_key <= 0:
            parser.error("checker limits must be positive")
        result = check_run(attempt, recheck=True, seconds=args.seconds,
                           max_operations=args.max_operations_per_key)
        config = attempt / "config.json"
        if result["status"] == "FAIL" and config.is_file() and attempt.parent.parent.name == "runs":
            effective = json.loads(config.read_text())
            quarantine = quarantine_path(attempt.parent.parent.parent, effective)
            quarantine.parent.mkdir(exist_ok=True)
            json_write(quarantine, {"image": effective["image"], "attempt": str(attempt),
                                    "evidence": result["evidence"]})
        print(json.dumps(result, indent=2))
        if result["status"] != "PASS":
            raise SystemExit(1)
    elif args.action == "report":
        if args.attempt.is_file():
            if args.output is None or args.parquet:
                parser.error("Plan reporting requires --output and does not use --parquet")
            from orchestrator.campaign import read_plan
            from orchestrator.campaign_report import campaign_report
            report = campaign_report(read_plan(args.attempt), args.results, args.output)
            print(f"{report['state']}: {args.output / 'campaign.json'}")
        else:
            if args.output is not None:
                parser.error("--output is for cumulative plan reports")
            print(json.dumps(write_report(args.attempt), indent=2))
            if args.parquet:
                from orchestrator.report import write_parquet
                write_parquet(args.attempt)
    elif args.action in ("run-suite", "resume"):
        from orchestrator.campaign import KIND, execute, read_plan
        if json.loads(args.config.read_text()).get("kind") == KIND:
            execute(read_plan(args.config), args.results, args.batch, args.stop_file, args.skip_blocked, args.suite)
        else:
            if args.batch or args.suite or args.skip_blocked:
                parser.error("--batch, --suite and --skip-blocked require a generated plan")
            run_suite(args.config, args.results, args.action == "resume", args.stop_file)
    elif args.action == "calibrate":
        from orchestrator.calibration import (METHODOLOGY_NOTE, calibrate, calibration_host,
                                              calibration_identity, load_policy, load_reuse)
        policy = load_policy(args.policy)
        reuse = load_reuse(args.reuse)
        if not args.print_identities:
            print(METHODOLOGY_NOTE)
        if args.group:
            from orchestrator.campaign import calibrate_groups
            calibrate_groups(args.config, args.group, policy, args.results, args.stop_file, reuse,
                             print_identities=args.print_identities)
        elif args.print_identities:
            base = Plan(args.config)
            base = Plan.from_config(dict(base.config, networkManifest=str(base.network_path)))
            identity = calibration_identity(base, policy, calibration_host(base, args.results))
            print(json.dumps({"identity": config_digest(identity), "definition": identity}))
        else:
            base = Plan(args.config)
            announce(f"Cell 1/1 | {base.protocol} {base.config['topology']} | {base.config['workload']}")
            print(calibrate(base, policy, args.results, args.stop_file, reuse=reuse))
    elif args.action == "generate-plan":
        from orchestrator.calibration import load_policy, load_reuse
        from orchestrator.campaign import generate, write_new
        plan = generate(args.config, args.results, load_policy(args.policy) if args.policy else None,
                        reuse=load_reuse(args.reuse))
        write_new(args.output, plan)
        print(f"{args.output}: {len(plan['runs'])} unique runs across {len(plan['batches'])} batches")
    elif args.action == "freeze-plan":
        from orchestrator.campaign import freeze, write_new
        plan = freeze(args.config)
        write_new(args.output, plan)
        print(f"{args.output}: sha256 {plan['sha256']}")
    elif args.action in ("list-batches", "status"):
        from orchestrator.campaign import list_batches, read_plan, status
        plan = read_plan(args.config)
        rows = (list_batches(plan, args.results, args.suite) if args.action == "list-batches" else
                status(plan, args.results, args.batch, args.suite))
        print(json.dumps(rows, indent=2))
    elif args.action == "validate":
        plan = Plan(args.config)
        print(json.dumps(plan.effective(plan.image), indent=2))
    elif args.action == "inspect-host":
        plan = Plan(args.config)
        args.results.mkdir(parents=True, exist_ok=True)
        evidence = host_evidence(plan, args.results)
        print(json.dumps(evidence, indent=2))
        if not plan.smoke and evidence["physicalQualificationBlockers"]:
            raise SystemExit(1)
    else:
        print(run(Plan(args.config), args.results))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        raise SystemExit(130) from None
    except (OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError) as failure:
        raise SystemExit(f"Benchmark: {failure}") from None
