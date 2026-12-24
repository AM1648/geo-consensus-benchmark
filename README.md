# Geo-Consensus Benchmark

This project compares five consensus entries for a linearizable key-value register under
geo-distributed WAN conditions. The entries are Raft, Raft + GeoLM, Multi-Paxos,
Flexible Multi-Paxos, and WPaxos. The fixed-membership Raft node runs over gRPC and a
file-backed WAL. A regional client generates open-loop workload and records raw results.

## Run a Raft replica

Build the launcher with `./gradlew :applications:node:installDist` and run
`applications/node/build/install/node/bin/node node.yaml`. A local single-replica
configuration is useful for a smoke test.

```yaml
nodeId: 0
dataDirectory: ./node-data
seed: 202
walMode: STRICT
timingMs: {heartbeat: 30, electionMin: 400, electionMax: 800, peerTimeout: 250}
limits: {intake: 48, calls: 64, messageBytes: 65536}
members:
  - {id: 0, region: loopback, host: '127.0.0.1', port: 18080}
```

For a cluster, give each replica its own ID, endpoint and data directory, with
identical membership and frame limits. Preserve each data directory across a
restart. Use distinct seeds for election jitter. The timing values above are for
loopback tests. The gRPC KV endpoint accepts requests on any ready replica and
forwards to its known leader. During an election, retry with the same request ID.

Pass `--snapshot-on-shutdown` and stop the process gracefully outside measurement
to publish a local snapshot. Startup restores the snapshot when present and
replays the retained WAL.

## Run a regional workload client

Build with `./gradlew :applications:client:installDist` and run
`applications/client/build/install/client/bin/client client.yaml`. For the local
replica above, use the following configuration.

```yaml
runId: smoke
region: loopback
incarnation: 0
outputDirectory: ./results/smoke
startEpochMillis: 0
durationMs: 2000
workload: {seed: 21, globalRate: 45, readPercent: 50, distribution: ZIPF, locality: GLOBAL}
limits: {outstanding: 96, journalRows: 4096, messageBytes: 65536}
members:
  - {id: 0, region: loopback, host: '127.0.0.1', port: 18080}
```

Include the full membership in each regional config so the clients share the
same key pools. Set a common future `startEpochMillis` for coordinated runs,
or use zero to start immediately. `globalRate` is divided equally across regions.
Within a run, increase the region's `incarnation` for a restarted client and keep
the same output directory to preserve earlier evidence.

## Run the Docker Compose smoke test

Build both launchers, the shared image and the host-side checker on Linux with Docker Compose,
`zstd`, and the Go version in `checker/go.mod`.

```sh
./gradlew :applications:node:installDist :applications:client:installDist
(cd checker && go build -o build/porcupine-checker .)
docker build --build-arg BUILD_COMMIT="$(git rev-parse HEAD)" -t geoconsensus:local -f deployment/Dockerfile .
python3 -m orchestrator.bench validate configurations/experiments/raft-smoke.json
python3 -m orchestrator.network_audit configurations/experiments/raft-smoke.json \
  --policy configurations/experiments/network-audit-smoke-policy.json
python3 -m orchestrator.bench run configurations/experiments/raft-smoke.json
```

The smoke topology uses three replicas and three regional clients with measured
WAN shaping. Each attempt retains configuration, clock and qdisc evidence, raw
client CSVs, sampled node progress, and a summary under `results/runs`. The client
start barrier lets all JVMs initialize before the shared start. The runner uses
`zstd` to archive full histories when checking is enabled.

Use `python3 -m orchestrator.bench check <attempt-dir>` to check a retained
history with Porcupine. For an UNKNOWN due to limits, repeat with
`--seconds 60 --max-operations-per-key 16384`, for example. Rechecks use the
compressed history when available and save a new verdict under
`correctness-rechecks/`, preserving the original verdict and run status.
Use `python3 -m orchestrator.bench report <attempt-dir>` to rebuild its summary.
A suite JSON lists config paths in `runs` and an explicit
`maxInfrastructureAttempts` for `run-suite` and `resume`.

Run the shortened crash and partition cases with
`python3 -m orchestrator.bench run-suite configurations/experiments/raft-smoke-suite.json`.
These runs use the smoke topology. Production runs use the T1–T4 membership and
the experiment timings in the specs.

Set `"protocol": "raft-geolm"` in an experiment configuration to use geographic
leader selection and transfer. The default `raft` entry uses baseline Raft.
The [GeoLM smoke suite](configurations/experiments/raft-geolm-smoke-suite.json)
exercises a transfer followed by a crash and restart of the current leader.
Set `"protocol": "multipaxos"` or `"protocol": "flexible-multipaxos"` to run a
Paxos entry. The [Paxos smoke suite](configurations/experiments/paxos-smoke-suite.json)
uses small clusters on the lossless debug network to exercise leader crash and restart.
Set `"protocol": "wpaxos"` to use per-key ownership and geographic quorums.
The [WPaxos smoke suite](configurations/experiments/wpaxos-smoke-suite.json) establishes
balanced ownership for 24 keys and exercises an owner crash, restart, and learner catch-up.

The T1 pilot configuration illustrates the production resource settings. Inspect
the host before launching it.

```sh
python3 -m orchestrator.bench inspect-host configurations/experiments/raft-t1-pilot.json
python3 -m orchestrator.bench calibrate configurations/experiments/raft-t1-pilot.json \
  --policy configurations/experiments/pilot-calibration-policy.json
```

Calibration runs fresh state at each concurrency and offered rate. It keeps the
closed-loop sweep and confirmation separate from the open-loop validation, and
records the highest passing offered rate and the observed failing bound.
The pilot policy allows up to three infrastructure attempts per calibration step.
For Parquet export, install `orchestrator/requirements-report.txt` in a Python
environment and pass `--parquet` to `report`.

Run the network qualification independently of client load. Supply the same results root to the audit and runner. A passing audit can be reused for the same host and network configuration.

```sh
python3 -m orchestrator.network_audit configurations/experiments/raft-smoke.json \
  --policy configurations/experiments/network-audit-smoke-policy.json
```

The audit retains raw ping output, path statistics, and before/after qdisc
evidence under `results/network-audits`. It probes both directions of each
region pair and both directions between two replicas in each multi-replica
region. The round-trip loss check reports inconclusive when the Wilson interval
exceeds the stated error tolerance. Out-of-order ICMP replies are reported as observations of the emulated paths. The
supplied policy is for a smoke run. Set the sample size and tolerances during the
physical-host pilot, observe reordering under load, and verify that the HTB
ceilings exceed actual throughput. Compare results using the recorded shaping
profile and qdisc script hashes.

## Development

Install a Java 21 JDK. The Gradle Wrapper downloads the pinned Gradle distribution on
first use. Use `gradlew.bat` in place of `./gradlew` on Windows.

```sh
./gradlew build           # Compile, check formatting, and run unit tests
./gradlew test            # Run unit tests
./gradlew spotlessApply   # Format Java sources
```

Shared libraries live in `core/`, protocol implementations in `protocols/`, and
the node and client in `applications/`.

- [Implementation specification](docs/spec/IMPLEMENTATION_SPEC.md)
- [Implementation plan and progress](docs/spec/IMPLEMENTATION_PLAN.md)
- [Development workflow](docs/DEVELOPMENT.md)

Licensed under the [Apache License 2.0](LICENSE).
