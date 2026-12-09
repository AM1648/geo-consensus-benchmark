"""Download and summarize the selected public RIPE Atlas IPv4 anchor mesh."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import gzip
from hashlib import sha256
from itertools import combinations
import json
from pathlib import Path
from statistics import median, pstdev
from urllib.parse import urlencode
from urllib.request import urlopen


API = "https://atlas.ripe.net/api/v2/"


def fetch(url):
    with urlopen(url, timeout=120) as response:
        return response.read()


def summarize(packets):
    return {"rttMs": median(packets), "rttStddevMs": pstdev(packets)}


def collect(config, raw_dir):
    start, stop = (int(datetime.fromisoformat(config[k]).timestamp()) for k in ("startUtc", "stopUtc"))
    if stop - start != 30 * 86400:
        raise ValueError("Atlas manifest needs a 30-day UTC window")
    anchors = config["anchors"]
    raw_dir.mkdir(parents=True, exist_ok=True)

    def download(target):
        selected = anchors[target]
        sources = {spec["probe"]: region for region, spec in anchors.items() if region != target}
        query = urlencode({"start": start, "stop": stop, "probe_ids": ",".join(map(str, sources))})
        measurement = f"{API}measurements/{selected['measurement']}/"
        url = f"{measurement}results/?{query}"
        metadata = json.loads(fetch(measurement))
        anchor = json.loads(fetch(f"{API}anchors/{selected['anchor']}/"))
        if (metadata["af"] != 4 or "mesh" not in metadata["tags"]
                or metadata["type"] != "ping" or anchor["probe"] != selected["probe"]
                or metadata["target_ip"] != anchor["ip_v4"]):
            raise ValueError(f"Unexpected Atlas metadata for {target}")
        raw = fetch(url)
        path = raw_dir / f"{target}.json.gz"
        with path.open("xb") as file:
            file.write(gzip.compress(raw, mtime=0))
        replies = {region: [] for region in sources.values()}
        transmitted = dict.fromkeys(replies, 0)
        seen = set()
        for row in json.loads(raw):
            if not start <= row["timestamp"] < stop:
                continue
            probe = row["prb_id"]
            if probe not in sources or row.get("dst_addr") != anchor["ip_v4"]:
                raise ValueError(f"Unexpected Atlas result origin or destination for {target}")
            key = (probe, row["timestamp"])
            # Duplicate result records must not count twice.
            if key in seen:
                raise ValueError(f"Duplicate Atlas observation for {target}: {key}")
            seen.add(key)
            source = sources[probe]
            packets = row.get("result", [])
            for packet in packets:
                if isinstance(packet.get("rtt"), (int, float)) and packet["rtt"] >= 0:
                    replies[source].append(packet["rtt"])
                    transmitted[source] += 1
                elif "x" in packet:  # Atlas marks a timed-out packet with {"x": "*"}.
                    transmitted[source] += 1
        provenance = dict(selected, city=anchor["city"], ipv4=anchor["ip_v4"], fqdn=anchor["fqdn"],
                          intervalSeconds=metadata["interval"], resultsUrl=url,
                          rawFile=path.name, rawJsonSha256=sha256(raw).hexdigest())
        return target, provenance, replies, transmitted

    with ThreadPoolExecutor(max_workers=4) as executor:
        downloads = {target: (metadata, replies, sent)
                     for target, metadata, replies, sent in executor.map(download, anchors)}
    links = []
    for a, b in combinations(anchors, 2):
        directions = {}
        pooled = []
        sent_total = 0
        for source, target in ((a, b), (b, a)):
            _, replies, sent = downloads[target]
            packets = replies[source]
            total = sent[source]
            if len(packets) < config["minimumRepliesPerDirection"]:
                raise ValueError(f"Too few Atlas RTT replies for {source} -> {target}: {len(packets)}")
            directions[f"{source}->{target}"] = dict(summarize(packets), transmitted=total,
                                                        replies=len(packets), roundTripLoss=1-len(packets)/total)
            sent_total += total
            pooled.extend(packets)
        links.append(dict(regions=[a, b], origin="RIPE Atlas anchor mesh", **summarize(pooled),
                          roundTripLoss=1-len(pooled)/sent_total, transmitted=sent_total,
                          replies=len(pooled), directions=directions))
    return {"schemaVersion": 1, "addressFamily": 4, "startUtc": config["startUtc"],
            "stopUtc": config["stopUtc"], "minimumRepliesPerDirection": config["minimumRepliesPerDirection"],
            "selection": "Long-running IPv4 mesh anchors in the seven approved candidate regions.",
            "aggregation": "Pooled packet samples equally weighted. Missing records excluded, explicit timeouts count as loss; no RTT trimming. Population RTT standard deviation.",
            "anchors": {region: details[0] for region, details in downloads.items()},
            "topologies": config["topologies"],
            "intraRegion": {"origin": "WAN-002 estimate", "rttMs": 1, "rttStddevMs": 0.1, "roundTripLoss": 0.0001},
            "links": links}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("selection", type=Path)
    parser.add_argument("raw_directory", type=Path)
    parser.add_argument("manifest", type=Path)
    args = parser.parse_args()
    result = collect(json.loads(args.selection.read_text()), args.raw_directory)
    with args.manifest.open("x") as output:
        json.dump(result, output, indent=2)
        output.write("\n")


if __name__ == "__main__":
    main()
