# Experiment and reporting specification

## Suites and rates

EXP-001 [F] Five protocol entries, five independent paired repetitions, fresh state, matched seeds and common fault targets; randomized protocol order within block, preserved execution plan. Use frozen real-world network profile. No full factorial sweep. Let S(p,t,m,d,l) be validated sustainable offered rate. For a comparison group use floor(fraction * min S over every protocol and all values of the studied parameter). Record exact rate and grouping. Capacity reported separately. Never silently recalculate a rate after primary runs begin.

The baseline uses T1, 1,000 keys, 1,024-byte values, 50/50 GET/PUT, Zipf 0.70 and
80% geographic locality with equal regional Poisson load.

| Suite | Single varied dimension | Ceiling before deduplication |
|---|---|---:|
| S1 Performance | Shared T1 baseline load grid | 225 |
| S2 Topology | T1, T2, T3, T4 | 100 |
| S3 Locality | Global, 80%, 95% | 75 |
| S4 Read/write | 90/10, 50/50, 10/90 | 75 |
| S5 Popularity | Uniform, Zipf 0.70, Zipf 0.99 | 75 |
| S6 Failures | T1 and T4 replica crash, region crash, region partition; T1 leader/owner crash | 175 |

EXP-002 [F/P] These slices require 50 distinct protocol/workload/topology calibration cells.
S2 compares complete deployments. S2–S6 use a shared 50% of the minimum sustainable
rate in the relevant comparison group. S1 runs every protocol at the same retained grid
built from 25% and 50% of the minimum, the five capacity estimates, 50% and 125%
of the maximum. Round loads down to positive integers except the 125% overload point,
which rounds up. Compare nearby rates directly against retained anchors, preserve
individual capacity anchors, and protect observed passing/failing boundaries.
Record the candidates, rounding, and deduplication decisions with those
boundaries. Retain valid overload results. Execute S1 before the other primary suites.
The planning ceiling is 725 primary runs. The owner retained leader/owner crash on T1
and omitted it on T4 to keep seven S6 cells. Deduplicate only exact effective runs.

EXP-003 [F/P] Initial leaders for centralized protocols chosen by shared deterministic seeded schedule varying regions across reps (no deliberately bad or optimal baseline). Establish via valid election/adoption, not bypassing safety. Record requested and actual leader before workload, then retain sampled leader and term observations separately for warmup and measurement. Controlled baseline Raft calibration uses one requested leader throughout its rate search and stops comparison if sampled leaders or replica coverage differ from the requested conditions. Raft+GeoLM calibration verifies the same initial placement and allows native optimization once the workload start barrier is released. Retain the per-node geographic scores and transfer events with each run. Precompute common fault target schedules covering central/peripheral and small/large regions; five reps cannot cover all seven regions, disclose coverage. Exact region assignments and seeds frozen with manifest. WPaxos acquires unassigned keys on access with the same warm-up as the other entries.

### Preliminary T1 exploration

Freeze S1 as a separate checked pilot using all five protocols and the existing
deterministic leader rotation. Use fixed baseline rates of 22, 44, 64 and 90
ops/s with paired seeds 101, 203 and 307 (60 runs in batches of 25, 25 and 10).
Require Porcupine PASS and healthy scheduling for comparisons, including overload.
These rates do not certify capacity on the rebuilt image.

S3 compares GLOBAL, LOCAL_80 and LOCAL_95 at 22 ops/s with the same three
paired seeds and initial leader placements. Reuse the 15 identical LOCAL_80
runs from S1 and execute 30 additional runs.

Preliminary S6 uses 22 ops/s for all four T1 failures, with five protocols
per scenario and seed (12 blocks, 60 runs). Use the observed leader or
active owner for targeted crashes. Common targets stay fixed through elections.

| Seed | Requested leader | Node crash | Region crash and partition |
|---|---:|---:|---|
| 101 | 0 | 1 | east-asia |
| 203 | 5 | 6 | us-east |
| 307 | 14 | 12 | south-america |

The separate WPaxos diagnostic crosses each seed with each regional crash
target above using the same T1 conditions. Reuse the three exact S6 identities
and run the six remaining combinations once. The optional T4 partition is
deferred. The fixed exploratory
load implies neither equal utilization nor validated alternative-workload
sustainability. Defer S2, S4 and S5. Final primary requirements remain unchanged.

## Timeline and faults

FAULT-001 [F] No-fault primary runs: ramp [0,40), full-rate warm-up [40,90), measurement [90,150), cooldown [150,160) seconds. Production fault runs use the same ramp and full-rate warm-up, reference [90,120), injection at t=120, fault [120,140), healing or restart at t=140, post-heal observation [140,260) and cooldown [260,270). Uniform 20-second fault window. Stop new arrivals during cooldown, drain existing up to deadline. Record actual timestamps and deviations; no pause of workload during fault/restart. Setup and correctness checking outside scheduled windows.

Standalone, pilot and primary performance runs share the no-fault defaults. Primary identities require the approved warm-up and ramp. Standalone diagnostics may specify their own warm-up, ramp and extended measurement end. Preserve startup and adaptation evidence separately. See WORKLOAD_SPEC for closed- and open-loop calibration windows.

Use the recorded timeline for historical observations. A standalone fault diagnostic
with `diagnosticMeasureEnd=380` extends post-heal observation to 240 seconds
and ends cooldown at 390 seconds. Its identity includes the extension.

| Scenario | Target and action |
|---|---|
| single-node crash | Predetermined replica SIGKILL, preserved storage, restart same ID at heal |
| regional crash | SIGKILL all replicas in predetermined region, clients stay running; restart at heal |
| regional partition | Block all bidirectional peer communication between selected region and others, preserve local service paths; remove block at heal |
| leader/owner crash | Kill and restart the current leader for Raft and Multi-Paxos variants. For WPaxos select the active owner with the most distinct logical requests handled in the preceding 15 seconds, restricted to still-owned keys, with lowest node ID breaking ties |

FAULT-002 [F/G] Common targets identical across protocols for corresponding repetition. Record role at injection and actual blast radius. Targeted failures are not equivalent, report separately. Exclude retry duplicates and proxy-only forwarding. Record the selected owner’s share of per-owner distinct admissions and service recovery for the keys it still owns at selection. For centralized entries report the share of distinct leader-local submissions when coverage permits. Record cutoff and observation timestamps. If no valid target at scheduled injection, record as non-executable targeted attempt, not a normal successful test. No remote client failover. If surviving quorums cannot form, loss of progress is a result, not infrastructure failure.

## Metrics and measurement conventions

MET-001 [F] Common: p50/p95/p99 successful logical latency (scheduled arrival to response); offered load, successful throughput, success/failure rates by category, retries, inter-node and client messages/bytes, WAN vs intra-region, message/byte amplification, proposal-to-commit latency, commit-to-execution delay, recovery and catch-up. Split by run, region and GET/PUT when meaningful. Completion throughput uses response timestamp; arrival-cohort success rates and latency attribute to scheduled arrival window and include bounded drain outcomes. Label these distinct windows. Zero successful operations => undefined percentiles/amplification, not zero. Merge histograms for global quantiles, never average regional percentiles. Use 1s series throughout, retain mergeable histograms per run and window; include rolling-window histogram aggregation for recovery. Record failures separately rather than hiding them in latency percentiles.

Record nominal, scheduled, issued and successful rates with timeout and rejection counts,
including delays and requests pending at measurement end. Report scheduler limits, client
outstanding limits, and host CPU and pressure separately. Client capacity rejections can
reflect slow downstream service. Host counters cover the recorded workload and drain,
while replica CPU and memory evidence is sampled per process incarnation. Keep successful
latency alongside the success fraction and retain valid unsuccessful workload results.

MET-002 [F] Every actual outbound serialized protobuf application message counted once at send (including protocol replies, heartbeats, retries, forwarding, commit dissemination, recovery, snapshot transfer); payload + 5-byte gRPC frame header; report client separately and self effects separately. Distinguish failed send attempts if no serialization/transmission; count application attempts consistently, not TCP retransmissions. Metric definition differs from actual wire bytes. Schedule cumulative node snapshots near measurement boundaries and before fault injection. Aggregate deltas within an incarnation, use the explicit zero origin of a new incarnation inside the window, and retain every uncovered interval. A SIGKILL can lose the tail since the last snapshot. Periodic samples and non-atomic counter reads remain approximate even when most of the window is covered. Denominator successful logical ops for amplification; include all relevant measurement traffic even failed operations. Report leader changes with actual leader change, ballot changes separately. WPaxos: ownership transfers/hit rate, Phase 1; Raft: replication lag, GeoLM transfer duration/score; Multi-Paxos: Phase 1/ballots, Flexible phase latencies/quorum availability. CPU, throttling, heap, GC, WAL fsync/queue, disk, network queue/drops, client outstanding/scheduler delay. Report platform limitations, not just algorithm conclusions.

MET-003 [F/G] Recovery global and per-region uses rolling 10 s throughput and p95 against the full [90,120) baseline for new production runs. Require throughput ≥90% and p95 ≤110% of baseline, evaluated at 1 s boundaries with another 10 s of sustained qualifying windows. Record onset and confirmation separately. Measure from actual injection and healing initiation independently. For the post-heal metric, begin searching after the first unhealthy boundary observed after healing. Report zero only when injection recovery was already confirmed at healing and health persisted with at least 10 s of follow-up. Report separate right-censoring through measurement end for either endpoint. A region with no baseline successes has undefined recovery. Record restart and replica readiness separately.

Inspect both 15-second halves of the pre-fault baseline for success, latency and outstanding work. Retain the run and disclose startup effects when interpreting recovery against an unstable reference.


MET-004 [F/G] Replica catch-up reference fixed at restart, not moving cluster frontier. Raft committed prefix; Multi-Paxos decided slot set/frontier including gaps; WPaxos per-key committed slot sets. Capture known committed IDs/evidence from survivors using protocol-native observation without creating an agreement mechanism; record actual capture interval and coverage. Returning replica must safely execute all required reference commands and serve; report unresolved coordinator recovery separately, censor if unmet. Need exact protocol-specific reference capture and nonintrusive instrumentation audit before measurement; no fabricated global index for per-key protocols.

## Results and statistical analysis

DATA-001 [F] Filesystem immutable run artifacts and consolidated Parquet. Suggested directory: results/{experiment-plan.json,calibration/{measurements.parquet,capacities.parquet},runs/<run-id>/<attempt-id>/{config.yaml,env.json,status.json,summary.json,metrics.parquet,histograms/,correctness.json,correctness-rechecks/,history.jsonl.zst,logs/},datasets/{runs.parquet,timeseries.parquet,recovery.parquet},reports/{figures/,tables/}}. Stable ID hash from canonical effective config/repetition/seed, attempt ID distinct; retain failures and previous verdicts. Offline rechecks append versioned Porcupine verdicts with limits and the history hash. Schema version, protocol, topology, workload, rate, repetition, seeds, fault, timestamps, unit, region/op type, value and status/censor fields. Pin Python libraries (Polars, PyArrow, NumPy, SciPy, Matplotlib). Store histograms with bounds and precision, compressed histories when enabled, verbose logs for failures + deterministic 1% audit sample. Record completed workloads, recognized infrastructure failures, unexpected protocol exits, non-executable faults, control mismatches, interruptions and ambiguous failures separately from correctness. Keep valid unsuccessful workloads as completed. Only recognized infrastructure failures consume automatic retry budgets. Preserve ambiguous outcomes and stop pending review. Never discard valid slow runs. Disclose all exclusions and reasons. The host retains each attempt and its raw evidence under the ignored results root. Record elapsed nanoseconds for startup, network preflight, client startup, workload execution, evidence collection, correctness checking and cleanup in `timings.json`. Fault application and healing timings overlap workload and are reported separately.

Campaign reports count executed, eligible and excluded observations separately.
Only completed runs with approved correctness and healthy scheduling in all
regions enter performance summaries, curves and matched pairs. Apply the existing
scheduler checks independently of service success. Label client capacity
rejections and retain them in comparisons when scheduling is healthy. Missing
or unhealthy scheduler evidence leaves comparisons partial without triggering
a rerun. Keep individual observations and reasons in the report.

The read-only evidence export preserves the relative results tree and attempt
identities. It includes an attempt inventory, missing-artifact list and SHA-256
manifest. Selected calibrations include referenced trial attempts and reused
sources. Full logs are optional. Persistent replica data and build artifacts
remain on the benchmark host.

Execution session manifests in `results/sessions` track newly started attempts,
reused evidence and calibration verdicts without adding fields to experiment
identities. Session exports select exact attempt paths. Historical reused raw
evidence is opt-in and its omission is recorded separately from missing files.
Selected sessions include current calibration capacity and measurement files when
present, explicit reuse approvals, identity and policy, tooling provenance, and
the network qualification needed for the selected attempts.

The runner emits one-second client buckets and measurement-cohort summaries. Optional versioned
Parquet exports retain mergeable microsecond histograms and categorical counts. Node progress
samples provide cumulative message/byte, WAL and proposal timing counters plus the term, leader and
commit, execution and log indexes. Traffic differences report their sample coverage and exclude
unsampled container restart boundaries. Catch-up reports the first observed applied index at or
beyond the fixed surviving reference and records which survivors contributed to that reference.
For Multi-Paxos variants, the runner retains both components of the ballot, the contiguous
decided prefix and any decided slots above gaps when sampling the surviving catch-up reference.
Phase 1 and Phase 2 timing counters record elapsed time through activation and durable decision
respectively. Production Flexible Multi-Paxos derives the frozen quorums from membership size.
Smaller smoke configurations use separately recorded intersecting thresholds.
WPaxos records ownership requests and acquisitions with the key, ballot, reason and destination
region, separately for warmup and measurement. The sampled local ownership fraction uses owner
proposal admissions and can include retries. The sampled Phase 1 counters distinguish starts
from completed acquisitions and record elapsed time for completions. Preserve per-replica
initialization timestamps and startup counters. The runner captures surviving decided slots
before healing and records when returning replicas have executed every referenced slot.
Inventory responses and missing-slot fetches have separate counters. All entries use the same configured keyspace for comparable runs.

STAT-001 [F] Per-run percentiles first, median and IQR across five reps; show every rep point. Paired differences/ratios with paired bootstrap 95% intervals (exploratory with n=5), effect sizes prioritized; no default multiple-comparison correction, no confirmatory significance claims. Recovery/catch-up right-censored, report censor counts and use survival-aware summaries (median only if estimable); never replace censored time with timeout. No comparison of targeted failures as equivalent roles. Required regenerable figures: capacity, throughput-latency, locality and topology sensitivity, per-region latency, WAN amplification, failures, recovery series/distributions, protocol path/ownership metrics. Include load/rate and quorum availability trade-offs. Analyze controlled-rate results and capacity separately; not all interactions covered. Follow-up repetitions separately identified, not cherry-picked.
