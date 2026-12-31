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
acquisition on first access across 24 keys and exercises an owner crash, restart, and learner catch-up.

The T1 pilot configuration illustrates the production resource settings. Inspect
the host before launching it.

```sh
python3 -m orchestrator.bench inspect-host configurations/experiments/raft-t1-pilot.json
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

## Operate a campaign from the CLI

Use one persistent results directory for the plan, network qualification, calibration
and runs. Build and tag the node image first. The generator inspects the image locally
and records its ID and effective network, resource, workload and fault configuration.
Start with a small pilot descriptor like this example. Paths to `baseConfig` are relative
to the descriptor.

```json
{
  "purpose": "pilot",
  "baseConfig": "configurations/experiments/raft-smoke.json",
  "orderSeed": 57,
  "batchSize": 4,
  "maxInfrastructureAttempts": 2,
  "repetitions": [{"id": "r1", "seed": 21}, {"id": "r2", "seed": 34}],
  "groups": [{"id": "locality-example", "protocols": ["raft", "raft-geolm"],
              "cells": [{"id": "global", "locality": "GLOBAL"},
                        {"id": "local", "locality": "LOCAL_95"}]}]
}
```

A cell can set `topology`, `readPercent`, `distribution`, `locality`, `globalRate`
and `fault`. Use a normal fault object or an array of fault objects in repetition order.
`{"kind":"targeted"}` maps to the native leader or owner crash. Names and seeds identify
matched repetitions. Centralized entries share an initial leader within each pair, with
regions rotated across repetitions. A repetition can specify `initialLeader` explicitly.
The protocols default to all five entries. Use a base configuration with limits suitable
for the entries selected. Groups can set their own `baseConfig` and `repetitions`.
Batches target the configured size and can be larger to keep a block together. Exact
shared runs execute in one batch and count toward every comparison that references them.

```sh
python3 -m orchestrator.bench generate-plan campaign.json results/manual/draft.json --results results/manual
python3 -m orchestrator.bench list-batches results/manual/draft.json --results results/manual
python3 -m orchestrator.bench status results/manual/draft.json --batch batch-001 --results results/manual
python3 -m orchestrator.bench run-suite results/manual/draft.json --batch batch-001 \
  --results results/manual --stop-file results/manual/STOP
```

In another terminal, use `touch results/manual/STOP` to stop before the next run
or infrastructure retry. After the runner exits, remove the stop file and repeat
the command with `resume` in place of `run-suite`. Both commands reuse completed
runs in generated plans. `status` includes the active phase and elapsed time.
Ctrl-C interrupts the current attempt and invokes cleanup. Resume retains the
interrupted attempt and starts a fresh attempt. A stale attempt from a hard stop
is cleaned up before reuse of its run slot. Inspect ambiguous failures or failed
cleanup before proceeding. Use `--skip-blocked` to explicitly continue past
previously failed or blocked runs in the selected batch. Use `check` to recheck
retained history if the original correctness result was inconclusive.

For a **production** descriptor, `calibrate` can select named comparison groups
with a repeatable `--group` flag. Set `calibrationSeed` in the descriptor or group.
Calibration uses the specified workload/topology cells with the fault disabled.
Repeat the same command after interruption. Saved steps and validated rates are
reused when the image, effective settings, host boot, resources and policy
identities match. Older pilot capacities without a matching identity are not imported.

```sh
python3 -m orchestrator.bench calibrate campaign.json --group approved-group \
  --policy configurations/experiments/pilot-calibration-policy.json --results results/manual \
  --stop-file results/manual/STOP
```

Instead of explicit cell rates, set a group `rateFraction` and pass the same
`--policy` to `generate-plan`. The generator takes the floor of that fraction
times the minimum matching validated capacity across the group. It records
the rate and contributing calibration identities. Calibration evaluates successes against actual scheduled arrivals and retains
independent generator-health checks. The remaining calibration freeze decisions are in
[DECISIONS.md](docs/spec/DECISIONS.md). The example policy is for pilot use.

Once the owner approves the primary matrix and methodology and the mandatory
admission gates pass, use `"purpose":"primary"` and explicitly freeze its draft.
The command writes a new file with a SHA-256 hash. Execute primary batches from
that file. Primary runs require production topologies and passing correctness
checks. Pilot results and results from other frozen campaigns cannot fill primary runs. Treat the frozen plan and its referenced network manifest and image
as campaign inputs and preserve them alongside the raw results.

```sh
python3 -m orchestrator.bench freeze-plan results/manual/draft.json results/manual/frozen.json
python3 -m orchestrator.bench resume results/manual/frozen.json --batch batch-001 \
  --results results/manual --stop-file results/manual/STOP
python3 -m orchestrator.bench report results/manual/frozen.json \
  --results results/manual --output results/manual/report
```

The report command also accepts a pilot draft. Re-run it at any point to rebuild
cumulative CSV tables, paired statistics and SVG figures from retained evidence.
Partial groups and matched-pair counts are explicit. Recovery observations keep
their censoring, and the report links each attempted run to its raw artifacts.
The original per-attempt `check` and `report` commands also work independently.

### M8 preliminary S1

Build both distributions and the checker as above. Tag the new image
`geoconsensus:m8-preliminary` and preserve the definitive image. The S1
descriptor selects that image over the shared T1 baseline. Its fixed rates
need no calibration inputs. Prepare a fresh root once and inspect the draft.

```sh
R=results/m8-preliminary
mkdir "$R" && ln -s ../m8-definitive/network-audits "$R/network-audits"
python3 -m orchestrator.bench generate-plan configurations/experiments/m8-preliminary-s1.json "$R/draft.json" --results "$R"
python3 -m orchestrator.bench list-batches "$R/draft.json" --results "$R"
```

Expect 25, 25 and 10 runs. Freeze once, then use `--suite S1` to run all
60 experiments sequentially in one session. The same command resumes after
a pause once you remove `"$R/STOP"`. Use `--batch batch-001` instead of
`--suite S1` to limit execution to one batch.

```sh
python3 -m orchestrator.bench freeze-plan "$R/draft.json" "$R/frozen.json"
python3 -m orchestrator.bench resume "$R/frozen.json" --suite S1 --results "$R" --stop-file "$R/STOP"
```

Use the same frozen plan for status, resume and reporting. The pilot opts
into `requireCorrectnessPass`, which requires freezing, enables history
checking and blocks on UNKNOWN pending offline review. Only checked runs
with healthy scheduling enter comparisons. Retain overload observations.

### M8 preliminary S3

Keep the S1 image, results root and WAN qualification. Generate the locality
draft once and inspect reuse before freezing.

```sh
R=results/m8-preliminary
python3 -m orchestrator.bench generate-plan configurations/experiments/m8-preliminary-s3.json "$R/draft-s3.json" --results "$R"
python3 -m orchestrator.bench list-batches "$R/draft-s3.json" --results "$R"
python3 -m orchestrator.bench status "$R/draft-s3.json" --suite S3 --results "$R"
```

Expect 5 completed and 20 pending in batch 001, then 10 completed and 10
pending in batch 002. All 15 completed runs must be S1 LOCAL_80 at 22 ops/s.
Investigate any mismatch before continuing. Freeze once and run the entire suite.

```sh
python3 -m orchestrator.bench freeze-plan "$R/draft-s3.json" "$R/frozen-s3.json"
python3 -m orchestrator.bench resume "$R/frozen-s3.json" --suite S3 --results "$R" --stop-file "$R/STOP-S3"
```

Pause between attempts with `touch results/m8-preliminary/STOP-S3` in another
terminal. After the runner exits, remove the marker with
`rm -f results/m8-preliminary/STOP-S3` and repeat the S3 `resume` command.
Export the completed S3 session with its reused observations. Repeat
`--session` for earlier S3 sessions to include their failed attempts too.

```sh
R=results/m8-preliminary
python3 -m orchestrator.bench list-sessions --results "$R"
read -r -p "Completed S3 session ID: " SESSION_ID
python3 -m orchestrator.bench export-evidence --results "$R" --session "$SESSION_ID" --include-reused --output results/m8-preliminary-s3.zip
```

### M8 preliminary S6

Keep the preliminary image and results root. In Bash, generate and inspect
12 paired blocks of five. Freeze once, then run the first block for review.

```bash
R=results/m8-preliminary
python3 -m orchestrator.bench generate-plan configurations/experiments/m8-preliminary-s6.json "$R/draft-s6.json" --results "$R"
python3 -m orchestrator.bench list-batches "$R/draft-s6.json" --results "$R"
python3 -m orchestrator.bench freeze-plan "$R/draft-s6.json" "$R/frozen-s6.json"
python3 -m orchestrator.bench resume "$R/frozen-s6.json" --batch batch-001 --results "$R" --stop-file "$R/STOP-S6"
python3 -m orchestrator.bench status "$R/frozen-s6.json" --batch batch-001 --results "$R"
```

Inspect each attempt's `fault.json`, `summary.json` and `correctness.json`.
The observed centralized leader can differ from the requested leader. Check
the two reference halves [90,105) and [105,120) in the journals. Keep
censored service recovery and replica catch-up separate.

```bash
python3 -m orchestrator.bench resume "$R/frozen-s6.json" --suite S6 --results "$R" --stop-file "$R/STOP-S6"
```

The suite reuses completed runs. Pause with `touch results/m8-preliminary/STOP-S6`.
After exit, remove the marker and repeat the suite command. Export sessions
for this plan only, including earlier attempts and reused observations.

```bash
R=results/m8-preliminary
python3 -m orchestrator.bench list-sessions --results "$R"
mapfile -t selection < <(jq -r --arg plan "$(realpath "$R/frozen-s6.json")" 'select(.config == $plan) | "--session", .id' "$R"/sessions/*.json)
python3 -m orchestrator.bench export-evidence --results "$R" "${selection[@]}" --include-reused --output results/m8-preliminary-s6.zip
```

The optional T4 partition block is deferred.

### M8 WPaxos regional crash diagnostic

Use the existing preliminary image, T1 qualification and results root. Cross
each S6 seed with East Asia, US East and South America at 22 ops/s. Generate
once and check that S6 supplies three completed runs, leaving six pending.

```bash
R=results/m8-preliminary
python3 -m orchestrator.bench generate-plan configurations/experiments/m8-wpaxos-region-diagnostic.json "$R/draft-wpaxos-region.json" --results "$R"
python3 -m orchestrator.bench list-batches "$R/draft-wpaxos-region.json" --results "$R"
python3 -m orchestrator.bench status "$R/draft-wpaxos-region.json" --results "$R" |
  jq -r '.[] | [.workload.seed, .fault.region, .id, .state] | @tsv'
```

Freeze once after checking reuse. Run the entire diagnostic in one session.

```bash
P="$R/frozen-wpaxos-region.json"
python3 -m orchestrator.bench freeze-plan "$R/draft-wpaxos-region.json" "$P"
python3 -m orchestrator.bench resume "$P" --suite WPAXOS-REGION --results "$R" --stop-file "$R/STOP-WPAXOS-REGION"
```

Pause with `touch results/m8-preliminary/STOP-WPAXOS-REGION`. After exit,
remove that marker and repeat the resume command. Export all sessions for
this frozen plan with the three reused S6 observations.

```bash
R=results/m8-preliminary
P="$R/frozen-wpaxos-region.json"
python3 -m orchestrator.bench list-batches "$P" --results "$R"
mapfile -t selection < <(jq -r --arg plan "$(realpath "$P")" 'select(.config == $plan) | "--session", .id' "$R"/sessions/*.json)
python3 -m orchestrator.bench export-evidence --results "$R" "${selection[@]}" --include-reused --output results/m8-wpaxos-region.zip
```

### M8 WPaxos Phase 2 diagnostics

Build `geoconsensus:m8-wpaxos-phase2` once with the updated node distribution
and unchanged preliminary client and tools. Use a fresh `results/m8-wpaxos-phase2`
root with the preliminary `network-audits` link. Generate and freeze
`m8-wpaxos-phase2.json` and `m8-wpaxos-phase2-extended.json` separately using
the commands above. Resume with `--suite PHASE2` or `--suite EXTENDED`.
Each third of PHASE2 includes every strategy and seed once per scenario.
EXTENDED has one run per batch. Export both plans' sessions together.

Read `wpaxos.phaseTwo` in the effective configuration. In `node-progress.json`,
difference cumulative `p2*` counters within each incarnation. Sends count admitted
peer accepts, including repeated destinations per slot as retransmissions.
Expansion and durable completion times start at the initial send after local WAL
sync. Compare remote sends with total `wanBytes`. Join `wpaxos-phase2.json` to
ownership and client evidence by monotonic time, key and request where available.
Expansion, alternate decision, preemption and forwarding failure details are
limited to the first 256 of each per process. While behind, frontier samples
identify the lowest lagging key, applied and contiguous decided prefixes, and
current peer scan. Preserve censored catch-up even if later drain samples advance.

### Revised readiness campaign

`configurations/experiments/readiness-campaign.json` describes S1–S6 and the shared
1,000-key baseline. No-fault primary and open-loop calibration runs use a
40-second ramp and 50 seconds at full rate before the 60-second measurement.
Closed-loop calibration ramps from one to target concurrency over 20 seconds,
then holds it for 40 seconds before measurement. Production fault runs use the
same open-loop warm-up, reference [90,120), fault [120,140), observation
through 260 s and drain through 270 s. Primary failures use 50% of the
comparison-group minimum. Use `readiness-t1.json` as the base
for a diagnostic configuration in a separate results directory. Set an explicitly
chosen pilot rate and protocol. A longer diagnostic can set `diagnosticMeasureEnd`
in seconds without changing the warm-up or fault schedule. The fault cooldown
ends ten seconds after the effective measurement end. Reuse an existing
matching WAN audit by making its `network-audits` directory available under the
chosen results root.

Preserve the existing `geoconsensus:m8-methodology` image and the five definitive
T1 baseline records in `results/m8-definitive`. The commands below are for the
final campaign after approval. Keep preliminary S1 separate.
Capacity-based plan generation requires matching
retained capacities with a passing independent-seed confirmation.
The calibration starts from half the healthy closed-loop estimate, then expands
or descends before refining a bracket. It can reject a service-unsustainable
confirmation and confirm a lower candidate using the same independent seed,
up to three confirmations total. Live output shows the trial, phase countdown,
evidence reuse, and service and generator limits.

```sh
bench() { python3 -m orchestrator.bench "$@"; }
S=configurations/experiments/readiness-campaign.json
R=results/m8-definitive
POLICY=configurations/experiments/pilot-calibration-policy.json

bench calibrate "$S" --group performance --policy "$POLICY" --results "$R" --stop-file "$R/STOP"
bench calibrate "$S" --group topology --group locality --group read-write --group popularity --group failures \
  --policy "$POLICY" --results "$R" --stop-file "$R/STOP"
bench generate-plan "$S" "$R/draft.json" --policy "$POLICY" --results "$R"
bench freeze-plan "$R/draft.json" "$R/frozen.json"
bench list-batches "$R/frozen.json" --suite S1 --results "$R"
bench run-suite "$R/frozen.json" --suite S1 --results "$R" --stop-file "$R/STOP"
bench status "$R/frozen.json" --suite S1 --results "$R"
bench resume "$R/frozen.json" --batch batch-001 --results "$R" --stop-file "$R/STOP"
bench report "$R/frozen.json" --results "$R" --output "$R/report"
```

Create `$R/STOP` to pause between attempts and remove it before resuming. Batches target
25 runs and preserve the paired blocks. After S1 completes, select any later suite.
Keep an approved extension in a separate descriptor and frozen file, and set
`extensionOf` to its parent plan's frozen SHA-256. Reports show successful latency with
success rates and separate scheduler delays, the client outstanding limit, and sampled
host pressure. Reports retain raw observations but exclude unchecked correctness
and missing or unhealthy scheduling from comparisons. Check `runs.csv` for reasons
and `groups.csv` for completed, eligible and excluded counts.

If a run reports `QUALIFICATION_REQUIRED`, make the matching passing audit
available under `$R/network-audits` and resume with the same command. If the
profile no longer has valid evidence, use `orchestrator.network_audit` with that
profile, the approved WAN policy and the same results root. The prerequisite
stop preserves the attempt and consumes no infrastructure retries. Routine
preflight checks installed shaping and sends three connectivity probes per
representative directed path. Configuration, connectivity and conditional
diagnostic durations appear separately in `timings.json`.

### M8 WPaxos retry diagnostics (completed)

Use the standalone suite in a fresh directory. It compares control A
and variants B–D at 59 and 62 ops/s with seeds 21 and 118012026. Each block
uses a fixed shuffle (Python `Random(101).sample("ABCD", 4)` successively).
Suite entries override top-level defaults by field. The replica seed is 21.
Netem on the definitive host reported no seed support, so packet-level
jitter and loss may differ. These unchecked calibration-style diagnostics
supply no capacity or correctness verdict. Allow about 47–49 minutes.

```sh
./gradlew --no-daemon :applications:client:installDist
docker build --build-arg BUILD_COMMIT="$(git rev-parse HEAD)" \
  -t geoconsensus:m8-retry-diagnostics -f - . <<'DOCKERFILE'
FROM geoconsensus:m8-methodology
ARG BUILD_COMMIT
LABEL org.opencontainers.image.revision=$BUILD_COMMIT
RUN rm -rf /opt/geo/client
COPY applications/client/build/install/client /opt/geo/client
DOCKERFILE

R=results/m8-retry-diagnostics
mkdir "$R" && ln -s ../m8-definitive/network-audits "$R/network-audits"
python3 -m orchestrator.bench resume configurations/experiments/m8-retry-diagnostic-suite.json \
  --results "$R" --stop-file "$R/STOP"
```

`resume` also starts an empty suite. Use `touch results/m8-retry-diagnostics/STOP`
in another terminal to pause after the current attempt. Remove that marker and
repeat the same `resume` command with the same image and root. List sessions,
then supply each new ID with its own `--session` argument.

```sh
R=results/m8-retry-diagnostics
python3 -m orchestrator.bench list-sessions --results "$R"
read -r -p "Diagnostic session ID: " SESSION_ID
python3 -m orchestrator.bench export-evidence --results "$R" \
  --session "$SESSION_ID" --output results/m8-retry-diagnostics.zip
```

Compare scheduled cohorts in `operations.csv` with actual `STARTED` events by
send time in `attempts.csv`. Use `env.startMonoNs` to align ownership events
and progress snapshots. The original seven-run methodology suite is retained
in `configurations/experiments/m8-methodology-diagnostic-suite.json`. The original
image build instructions are available via `git show ee53fd0:README.md`.

### Run the Raft T1 settling diagnostics

The two-run suite matches the retained seed-21 Raft search trials at 71 and
78 ops/s. It ramps for 20 seconds, holds at target for 70 seconds, and measures
from second 90 to second 150. It uses the existing image, drain, and
qualification. Allow about six minutes total on the same host. These runs
produce diagnostic comparisons and no capacity verdict.

```sh
R=results/m8-raft-settling
mkdir -p "$R"
test -e "$R/network-audits" || ln -s "$(realpath results/primary/network-audits)" "$R/network-audits"
python3 -m orchestrator.bench resume configurations/experiments/m8-raft-settling-suite.json \
  --results "$R" --stop-file "$R/STOP"
python3 -m orchestrator.bench list-sessions --results "$R"
python3 -m orchestrator.bench export-evidence --results "$R" \
  --session "$SESSION_ID" --output m8-raft-settling-evidence.zip
```

Repeat `--session` if you resumed in a second invocation. For the seven
closed-loop trials and the two matched open-loop controls, export these run IDs:

```sh
python3 -m orchestrator.bench export-evidence --results results/primary \
  --run c6a4a7e415ae81aa2e31 --run 294ef83b87d14c1bc8e5 --run a819a916d7a1354cdb6e \
  --run d3cb83b72e02e7617531 --run d2dda76ecbb7e93da71f --run 6724f2495befec86ff1c \
  --run 676b37fe651fdad6d05c --run 12fe0113b55eb36901cb --run 50057551d45f5059e321 \
  --output m8-raft-settling-controls.zip
```

Compare scheduled cohorts and retries in `timeseries.json` and the raw journals.
Align `node-progress.json` with `env.json` to compare throttling, garbage collection,
WAL synchronization and uncommitted suffix length before and during measurement.

### Reuse calibration evidence with owner approval

Exact identities are the default. Inspect current identities without running trials
using `--print-identities`. Original identities are the directory names under
`$R/calibration`. Keep the original calibrations and attempts under the same results root.

```sh
bench calibrate "$S" --group performance --policy "$POLICY" --results "$R" --print-identities
```

Save a JSON list of approvals, one object per current calibration identity. For example,
replace the two digests below with the current and original 64-character identities:

```json
[
  {
    "currentIdentity": "CURRENT_IDENTITY",
    "originalIdentity": "ORIGINAL_IDENTITY",
    "mode": "capacity",
    "changes": ["execution"],
    "reason": "Owner reviewed the image change and confirmed that this protocol cell's execution and measurement are compatible."
  }
]
```

Use `"mode": "trials"` with an `"attempts": ["RUN_ID/attempt-001"]` list to reuse only
the selected completed trials when a search requests equivalent conditions.
Use `execution` for explicitly reviewed execution provenance changes, `search`
for search policy changes, and `measurement` or `acceptance` when the retained
raw evidence must be reprocessed. List every applicable category. Workload,
resource limits, network settings, timing, trial rate or concurrency, seed,
and requested leader still have to match. Capacity reuse also requires the
same passing rate, independent confirmation and observed upper bound under
the current criteria. A missing artifact or incompatible trial blocks reuse.
Other cells use their exact evidence or follow the normal calibration search.
Keep the approval file with the plan. Outputs reference the original evidence
and preserve its run IDs and verdicts.

```sh
bench calibrate "$S" --group performance --policy "$POLICY" --results "$R" \
  --reuse "$R/reuse-approvals.json" --stop-file "$R/STOP"
bench generate-plan "$S" "$R/draft.json" --policy "$POLICY" --results "$R" \
  --reuse "$R/reuse-approvals.json"
```

### Run the optional T1 ramp diagnostic

The five-run suite links each attempt to its retained non-ramp confirmation.
It uses the same confirmation workload seed, replica seed, requested leader
where applicable, and resource profile. The 20-second linear ramp and 15 seconds
at full rate precede the official 60-second measurement. These diagnostics
leave baseline calibration and the primary matrix unchanged.

Build only the new client and layer it onto the admitted image under a separate
tag. Use the same host and retained WAN qualification.

```sh
./gradlew --no-daemon :applications:client:installDist
docker build --build-arg BUILD_COMMIT="$(git rev-parse HEAD)" \
  -t geoconsensus:m8-ramp-diagnostic -f - . <<'DOCKERFILE'
FROM geoconsensus:m7-corrective
ARG BUILD_COMMIT
LABEL org.opencontainers.image.revision=$BUILD_COMMIT
RUN rm -rf /opt/geo/client
COPY applications/client/build/install/client /opt/geo/client
DOCKERFILE

R=results/m8-ramp-diagnostic
mkdir -p "$R"
test -e "$R/network-audits" || ln -s "$(realpath results/primary/network-audits)" "$R/network-audits"
python3 -m orchestrator.bench resume configurations/experiments/m8-ramp-diagnostic-suite.json \
  --results "$R" --stop-file "$R/STOP"
```

Reissue `resume` after removing a stop file to continue the same suite. Use
`summary.json` for official measurement and regional cohorts, `timeseries.json`
for warm-up and later windows, and retained operation journals for exact
windowed latency and scheduler quantiles. Each suite entry records its control
run ID. This earlier 35-second diagnostic remains available for comparison
with the definitive methodology.

### Export retained evidence

```sh
python3 -m orchestrator.bench export-evidence --results results/primary --output benchmark-evidence.zip
python3 -m orchestrator.bench export-evidence --results results/primary --output selected-evidence.zip \
  --run "$RUN_ID" --calibration "$CALIBRATION_ID" --full-logs
```

Omit selectors to export the results tree. A run, suite, resume or calibration
invocation prints its session ID and an export command. Repeat `--session`
to combine invocations. Session archives include newly executed attempts, their
manifests and the current calibration identity, policy, capacity and measurement
files when present. Reused attempt references, verdicts and scoped approvals stay
in the manifests. Add `--include-reused` to include their raw evidence.
Intentionally excluded historical attempts appear separately from missing artifacts.

```sh
python3 -m orchestrator.bench list-sessions --results "$R"
python3 -m orchestrator.bench export-evidence --results "$R" \
  --session "$SESSION_ID" --output m8-ramp-diagnostic-evidence.zip
```

Selected calibrations include referenced attempts and the evidence behind
reuse approvals. The ZIP preserves paths relative to the results root and adds
`_export/attempt-inventory.csv`, `_export/missing-artifacts.csv`, and
`_export/SHA256SUMS`. Default logs omit repetitive lines backed by structured
evidence from completed runs and passing network audits. Use `--full-logs` for
the original retained logs. Both modes exclude WALs, snapshots, Docker layers,
and build caches. Docker and experiment execution are unnecessary. Use a new ZIP
path and export after the batch pauses for a consistent view of its files.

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
