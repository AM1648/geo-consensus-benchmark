"""Render per-destination IPv4 shaping from an RTT manifest."""
from dataclasses import dataclass
from collections import Counter
import ipaddress
import math
import re
import zlib


PING_REPLY = re.compile(r"icmp_seq=(\d+).*?time[=<]([\d.]+)\s*ms")
PING_TOTAL = re.compile(r"(\d+) packets transmitted, (\d+) received(?:, \+(\d+) duplicates)?")


@dataclass(frozen=True)
class Link:
    rtt: float
    deviation: float
    round_trip_loss: float

    @classmethod
    def from_manifest(cls, raw):
        link = cls(*(float(raw[k]) for k in ("rttMs", "rttStddevMs", "roundTripLoss")))
        if (not all(math.isfinite(x) for x in (link.rtt, link.deviation, link.round_trip_loss))
                or link.rtt < 0 or link.deviation < 0 or not 0 <= link.round_trip_loss < 1):
            raise ValueError(f"Invalid RTT profile: {raw}")
        return link

    @property
    def delay_us(self):
        return round(self.rtt * 500)

    @property
    def jitter_us(self):
        return round(self.deviation * 1000 / math.sqrt(2))

    @property
    def loss_percent(self):
        return 100 * -math.expm1(math.log1p(-self.round_trip_loss) / 2)


class Matrix:
    def __init__(self, manifest, regions, debug=False):
        self.debug = debug
        self.intra = Link(0, 0, 0) if debug else Link.from_manifest(manifest["intraRegion"])
        self.links = {}
        if not debug:
            for pair in manifest["links"]:
                key = frozenset(pair["regions"])
                if len(key) != 2 or key in self.links:
                    raise ValueError(f"Duplicate or invalid WAN pair: {pair['regions']}")
                self.links[key] = Link.from_manifest(pair)
        for left in regions:
            for right in regions:
                self.link(left, right)  # Reject an incomplete profile before starting Docker.

    def link(self, source, destination):
        if source == destination or self.debug:
            return self.intra
        try:
            return self.links[frozenset((source, destination))]
        except KeyError as failure:
            raise ValueError(f"Missing WAN pair: {source}, {destination}") from failure

    def timers(self, regions):
        worst = max(self.link(a, b).rtt + 4 * self.link(a, b).deviation for a in regions for b in regions)
        budget = max(60, math.ceil(worst))
        return {"heartbeat": math.ceil(budget / 2), "electionMin": 5 * budget,
                "electionMax": 9 * budget, "peerTimeout": 2 * budget + 100}

    def geographic_scores(self, members):
        counts = Counter(member["region"] for member in members)
        total = len(members)
        scores = {
            region: math.fsum(count * self.link(region, remote).rtt / 2
                              for remote, count in counts.items() if remote != region)
                    / (total - local_count) if total > local_count else 0.0
            for region, local_count in counts.items()
        }
        return {member["id"]: scores[member["region"]] for member in members}

    def script(self, source, members, seed, queue_packets, ceiling_mbit):
        if queue_packets <= 0 or ceiling_mbit <= 0:
            raise ValueError("Invalid qdisc queue or ceiling")
        # No default HTB class. Unmatched client traffic bypasses shaping.
        lines = ["#!/bin/sh", "set -eu", "tc qdisc replace dev eth0 root handle 1: htb",
                 "supports_seed=0",
                 "if (tc qdisc add dev eth0 netem help 2>&1 || true) | grep -qw seed; then supports_seed=1; fi",
                 'printf "%s\\n" "$supports_seed" > /run/geo/netem-seed-supported']
        for target in members:
            if source["id"] == target["id"]:
                continue
            index = target["id"] + 10
            destination = str(ipaddress.IPv4Address(target["host"]))
            link = self.link(source["region"], target["region"])
            loss = link.loss_percent
            seed_value = 1 + zlib.crc32(f"{seed}:{source['id']}:{target['id']}".encode())
            lines.extend([
                (f"tc class add dev eth0 parent 1: classid 1:{index} htb rate {ceiling_mbit}mbit "
                 f"ceil {ceiling_mbit}mbit burst 1mb cburst 1mb"),
                'seed_args=""',
                f'if [ "$supports_seed" = 1 ] && [ "{loss:.9f}" != "0.000000000" ]; then seed_args="seed {seed_value}"; fi',
                (f"tc qdisc add dev eth0 parent 1:{index} handle {index}: netem limit {queue_packets} "
                 f"delay {link.delay_us}us"
                 + (f" {link.jitter_us}us distribution normal" if link.jitter_us else "")
                 + f" loss random {loss:.9f}% $seed_args"),
                f"tc filter add dev eth0 parent 1: protocol ip prio 10 u32 match ip dst {destination}/32 flowid 1:{index}",
            ])
        return "\n".join(lines) + "\n"


def drop_filter(destination):
    return ["tc", "filter", "add", "dev", "eth0", "parent", "1:", "protocol", "ip", "prio", "1",
            "u32", "match", "ip", "dst", f"{ipaddress.IPv4Address(destination)}/32", "action", "drop"]


def clear_partition():
    return ["tc", "filter", "del", "dev", "eth0", "parent", "1:", "protocol", "ip", "prio", "1"]


def representative_pairs(members, *, cover_replicas=False):
    regions = {}
    for member in sorted(members, key=lambda member: member["id"]):
        regions.setdefault(member["region"], []).append(member)
    for source_region, sources in regions.items():
        for destination_region, destinations in regions.items():
            if source_region != destination_region:
                yield sources[0], destinations[0]
            elif len(sources) >= 2:
                for peer in sources[1:] if cover_replicas else sources[1:2]:
                    yield sources[0], peer
                    yield peer, sources[0]
