# Implementation plan

| Milestone | Work and exit condition |
|---|---|
| M1 shared infrastructure | Gradle modules, typed protocol event loop, transport, WAL/snapshots, KV/dedup, clocks, simulator interfaces; infrastructure unit tests pass. |
| M2 Raft | Complete source transition audit; elections, replication, durability, snapshot and recovery; deterministic correctness tests pass. |
| M3 benchmark vertical slice | Java client, Python CLI, Docker Compose, network model, metrics/history, checker; Raft end-to-end smoke and failure tests. Obtain real WAN measurements and validate host. |
| M4 GeoLM | Score, eligible target selection, safe leadership transfer and abort tests. |
| M5 Multi-Paxos / Flexible Multi-Paxos | Fixed membership, stable leadership, slot recovery, majority and asymmetric quorum validation. |
| M6 WPaxos | Source audit, geographic quorum validation, genesis, adaptive ownership and per-object recovery. |
| M7 Full validation | All gates pass; freeze network, timer/ownership policies, host limits, checker, calibration thresholds, fault schedule, experiment schemas. |
| M8 Experiments and analysis | Calibrate, generate deduplicated frozen plan, execute paired suites, preserve raw evidence, regenerate analysis and report limitations. |

PLAN-001 [F] Each protocol enters benchmark only after its gates pass. Do not substitute simplified versions. If blocked by source ambiguity or unsupported resource profile, record it; do not silently revise research scope. Keep independent implementation code provenance. Freeze all pilot-determined settings before final matrix.

PLAN-002 [G] Immediate next deliverables are the repository/build bootstrap, minimum shared infrastructure for Raft, and the Raft transition map. Network acquisition/validation, exact schemas and checker adapter regression histories are M3 deliverables; later protocol-specific details are required at their respective milestones. This package is not evidence that code, tests, network validation or experiments have run.

PLAN-003 [F] M1–M3 may overlap to deliver the first working Raft vertical slice sooner. Build only infrastructure needed by known requirements and the next concrete consumer. Preserve shared module boundaries and simulation seams; generalize after real reuse demands it. The order below is a working backlog, not a requirement to finish every infrastructure feature before starting Raft. See [DEVELOPMENT.md](../DEVELOPMENT.md).

## M1 — Shared infrastructure and first Raft integration

M1 accepted. The infrastructure suite passed, including file-WAL process crash recovery, snapshot and deduplication replay, and loopback gRPC accounting. The integrated Raft simulation passed the fault schedule with seeds 0–119 across 3, 5 and 7 replicas.

- [x] M1-001 — Bootstrap the public GitHub repository with stable `main` and development `dev`, Apache-2.0 root LICENSE, `.gitignore`, Gradle wrapper/modules, Java 21, pinned dependencies, one minimal GitHub Actions CI workflow and README. Verify the local build and hosted CI when available.
- [x] M1-002 — Common IDs, GET/PUT commands/results, typed configuration and validation; test identity and invalid inputs.
- [x] M1-003 — Deterministic clock/scheduler, timer cancellation, seeded randomness and bounded reproducible event execution.
- [x] M1-004 — Minimal single-threaded protocol runtime with asynchronous effects/completions, lifecycle and explicit overload behavior.
- [x] M1-005 — Simulated transport and durable-storage seam; support reproducible failure schedules and loss of unsynchronized state.
- [x] M1-006 — KV state machine, deterministic genesis, deduplication and state hashes.
- [x] M1-007 — Shared durable WAL, strict and opportunistic group commit, replay, sync failures and crash tests.
- [x] M1-008 — Snapshot publication and restore utilities, retaining safety metadata; implement native Raft boundary in M2.
- [x] M1-009 — Persistent gRPC transport, protobuf messages and message accounting, driven by concrete protocol needs.
- [x] M1-010 — Audit the fixed-membership Raft core and validate the shared runtime, storage, transport and KV seams with simulated elections, replication and recovery.

## M2 — Fixed-membership Raft

M2 accepted. The fixed-membership node runs over the file WAL and gRPC with local snapshot recovery. The full build passed 89 tests with zero skips. Each of two deterministic fault scenarios passed seeds 0–239 across 3, 5 and 7 replicas. Loopback JVMs exercised real quorum failover, older snapshot catch-up and crashes around WAL sync. See the [Raft audit](PROTOCOL_SPEC.md#fixed-membership-raft-core-audit-m1-010).

- [x] M2-001 — Add versioned encoding for Raft term, vote and indexed log updates over `FileWal`. Recover the term, vote and log before participating. Preserve atomic suffix replacement and fail startup on invalid replay. Exercise both WAL sync modes, partial terminal records and process crashes around sync and reply.
- [x] M2-002 — Map Raft votes, AppendEntries and their replies to versioned peer protobuf messages. Reuse the bounded gRPC transport and message accounting. Keep transport receipts separate from durable Raft replies. Verify bounded pipelining, retransmission and stale reply handling against RAFT-001, with one entry per RPC. Address any gaps in the M1 replication path.
- [x] M2-003 — Wire the node entry point with validated fixed membership, a monotonic timer, separate protocol and ordered execution threads, the file WAL and gRPC. Admit requests after recovery. Exercise concurrent GET/PUT through the leader and verify client success follows durable majority commitment and execution. Surface overload and terminal I/O failures.
- [x] M2-004 — Finish the safe-cut and replay audit before adding local snapshots. Capture KV and dedup state at the same completed applied index, term and WAL sequence. Publish outside measurement, retain the WAL, and validate the frontier against replay on restart. Apply entries beyond the cut only after learning commitment. Verify a lagging replica catches up through AppendEntries and a retry through the leader returns the original cached result after recovery.
- [x] M2-005 — Run the regression build, extended deterministic simulations across 3, 5 and 7 replicas, and real multi-process loopback tests using the node entry point. Check election safety, log matching, leader completeness and current-term commit. Exercise crash/restart, partition/heal, stale or duplicate messages, interrupted writes, snapshot restore and retry after an intervening write. Preserve failing seeds and traces. Require progress under eventual synchrony with a reachable quorum and convergence when all replicas rejoin.

M3 covers follower-to-leader client forwarding and the runnable container benchmark, including WAN shaping, the workload client, fault injection and checker validation. Benchmark admission still requires the mandatory linearizability checks, at least 1,000 randomized seeds per fundamental protocol and production-topology coverage under [TEST-002](TESTING_SPEC.md).

## M3 — Raft benchmark vertical slice

M3 accepted on the qualified bare-metal pilot host.

- [x] M3-001 — Forward GET and PUT from the receiving Raft replica to the current leader. Preserve request identity and return the leader's committed, applied result. Verify one-hop routing, retry through a follower after failover, and separate peer traffic accounting.
- [x] M3-002 — Run the regional Java open-loop workload client with seeded arrivals, key locality and distributions, bounded requests, and deadline-aware retries. Record operation, attempt and traffic evidence. Validate the packaged client against Raft across a process crash and restart.
- [x] M3-003 — Acquire a 30-day seven-region IPv4 Atlas mesh, preserve source data and hashes, and record T1–T4 region assignments.
- [x] M3-004 — Run the Compose baseline with fixed replica addresses, persistent data directories, startup shaping, regional clients, an epoch barrier, and peer RTT and common-clock preflight.
- [x] M3-005 — Validate the bounded Go Porcupine adapter on valid and invalid histories, including overlaps, indeterminate writes, retries, late results and offline rechecks. Retain the compressed history and per-run verdicts.
- [x] M3-006 — Run the measured-WAN Compose smoke baseline, node crash, regional crash, regional partition and current-leader crash. The original smoke histories passed the former Python checker. The shortened windows can right-censor catch-up.
- [x] M3-007 — Implement and test closed-loop capacity sweep, open-loop rate validation, and Parquet export. The production calibration runs depend on M3-008.
- [x] M3-008 — Qualify the physical benchmark host and validate its measured network and resource envelope. The 16-logical-CPU bare-metal host passed with fixed pilot limits of 0.42 CPUs per replica and 0.34 per client. T1 uses 12.20 CPUs before host reserve at these limits. The original T1 allocation required 21.25 CPUs.

Porcupine v1.3.1 passed all five fresh smoke histories under the revised profile using a
local UID mapping for rootless Compose. Offline rechecks reproduced the verdicts without
overwriting the captured evidence. The earlier Python-checked histories were unavailable for rechecking.

The Raft smoke suite uses three replicas and shortened fault windows.
Historical ICMP audits observed 859 out-of-order replies in 9,600 probes with the original
FIFO qdisc setup and zero with the subsequent NetEm rate-scheduled setup, which passed the
smoke RTT, jitter and loss checks on all six paths. These observations belong to those
configurations. Under the revised delay/jitter/loss profile, a fresh smoke audit passed all six
paths and recorded 719 out-of-order replies in 9,600 ICMP probes.

On the bare-metal host, all five three-replica smoke histories passed Porcupine. The T1 candidate
started all 25 replicas and passed JVM clock and qdisc checks. The per-run RTT preflight rejected
65 of 600 directed paths before clients started. The longer T2 network audit passed RTT, jitter
and loss checks on all 56 paths with 3,200 probes per path. With the approved confirmation rule,
all 72 T1 paths that needed a second sample passed. At 50 offered operations/s, the T1 run reached
its pending proposal limit and completed zero client operations during measurement.

The v2 shaping profile and local pilot limits passed low-rate production smoke runs on T1–T4.
At 5 offered operations/s, the runs completed 305/305, 313/313, 298/298 and 305/305 measurement
operations respectively. Each history passed Porcupine. The T4 rerun used the revised clock
sampler, and all client start mappings were within 0.975 ms of the host mapping. The rebuilt
image also passed all five three-replica smoke histories. At 50 offered operations/s, the T2
stress rerun recorded zero HTB overlimit events across 21 replicas, down from 1,527 with the
default buckets at the same offered rate and leader. Host CPU idle remained at least 73% across
five-second samples and there was no swapping during measurement. The v2 network audit passed
all 56 paths with 3,200 probes per path.

The T1 capacity pilot validated 22 offered operations/s. All 1,365 measured operations
succeeded, with no client capacity rejections and 0.263 ms scheduler p99 delay. The 25
operations/s trial failed the open-loop criteria. The passing and failing trials had stable
leaders in US East and Western Europe respectively, so this bracket describes the observed
pilot. Controlled leader placement remains part of primary benchmark validation.

### Post-M3 review

- [x] Configure the Raft replication window and bound send, intake and completion capacity. Group ordered WAL records behind a durability fence while retaining one entry per replication RPC.
- [x] Reuse qualified WAN evidence, check all replica traffic-control rules before workload, and probe representative paths covering every replica.
- [x] Measure injection and post-heal recovery independently. Batch partition rules per replica, restore the original configuration, and retain phase and fault timings outside Git.
- [x] Verify batched partition application, exact restoration, and independent recovery reporting on the physical host.
- [x] Retain and distinguish infrastructure failures, unexpected protocol exits, non-executable faults, control mismatches and ambiguous attempts. Preserve completed attempts with measured unavailability.
- [x] Include measurement boundary samples, per-incarnation traffic deltas and uncovered intervals. Require verified initial leader placement and record warmup and measurement leadership for controlled calibration.
- [x] Test qualification reuse, invalidation and rejection. Extend the Raft simulation to the pilot windows under reordering, crash/restart and WAL failures.
- [x] Complete the five-window T1 pilot and select window 16 for the development preset.

The T1 historical 22 operations/s open-loop trial passed with its US East leader. The 25
operations/s trial used a Western Europe leader, reached 256 pending proposals, and logged
4,716 retries. Both used one-record WAL groups. The observed bracket includes that leader
change.

The T1 pilot used eight closed-loop requests per region, the same image, group-commit WAL
mode and resource limits, and replica 14 as the verified leader across warmup and measurement.
Each setting ran once. All histories passed Porcupine and recorded zero measurement retries.
Leader backlog is the largest sampled difference between last log index and commit index.

| Window | Completions/s | p95 (ms) | Peak leader backlog | Sampled leader WAL appends/syncs | Mean WAL sync (ms) | Run (s) |
|---:|---:|---:|---:|---:|---:|---:|
| 4 | 34.33 | 1,600.66 | 39 | 996 / 985 | 2.20 | 91.4 |
| 8 | 65.93 | 900.18 | 37 | 1,873 / 1,808 | 2.94 | 93.2 |
| 16 | 87.50 | 899.54 | 32 | 2,446 / 2,214 | 3.67 | 89.0 |
| 32 | 66.30 | 1,108.62 | 28 | 1,858 / 1,768 | 4.23 | 91.8 |
| 64 | 75.87 | 991.60 | 26 | 2,112 / 2,038 | 4.11 | 88.1 |

Window 16 had the highest observed throughput and lowest p95. The T1 audit passed 600
directed checks and statistical qualification on 30 representative paths. Both extension
trials reused it and probed 60 paths per preflight.

The T1 partition rerun passed Porcupine. All 25 replicas applied their batches in 0.34 s and
healed in 0.33 s, with the original qdisc and filter configuration verified. The first attempt
is retained as an infrastructure failure after three short post-heal RTT misses. The rerun
confirms eligible misses after client drain. The audit took 319 s and the passing partition
run took 192 s. Retained artifacts and timings
are under the benchmark host’s ignored `results/post-m3` directory. The passing partition
run confirmed global recovery 47.8 s after injection and 27.7 s after healing. The post-M3
development review is complete. Primary window freezing, the Poisson-arrival calibration
criterion, full capacity calibration and the mandatory [benchmark-admission checks](TESTING_SPEC.md)
remain open for primary experiments.

## M4 — Raft + GeoLM

- [x] M4-001 — Audit the geographic policy, transfer transitions, durability and failure cases against R1, R7 and RAFT-002. Record source versions and transition guards in the [GeoLM audit](PROTOCOL_SPEC.md#geolm-transfer-source-audit-m4-001).
- [x] M4-002 — Verify weighted scoring from the benchmark RTT manifest and deterministic eligible target selection.
- [x] M4-003 — Implement bounded drain, term-scoped transfer and abort in shared Raft. Test durable election, in-flight work, stale triggers, concurrent elections and partition/recovery.
- [x] M4-004 — Run `raft-geolm` as a separate benchmark entry with native leadership changes and transfer evidence. Verify baseline calibration still requires stable leadership.
- [x] M4-005 — Run focused simulation and real-process validation. Leave primary timer freezing and all benchmark-admission gates for M7.

The focused validations passed with 120 baseline seeds per scenario across 3, 5 and 7 replicas,
GeoLM transfer and fault simulations, a real JVM transfer and restart, and 48 orchestrator tests.
The single 25-replica T1 leader-crash run reused the M3 WAN qualification. Replica 20 won
the requested initial election and transferred to replica 10. The configured mean one-way score fell
from 80.47 ms to 52.52 ms under the frozen scoring formula. The fault killed replica 10.
Replica 16 won the subsequent election, GeoLM transferred to replica 11, and replica 11
transferred back to replica 10 after it rejoined. Porcupine passed. The run completed
988 of 1,005 measured arrivals and took 182.8 s end to end. The attempt and transfer
evidence are retained under the benchmark host's ignored `results/m4` directory.
The M7 timer, calibration and protocol-admission gates remain open.

## M5 — Multi-Paxos / Flexible Multi-Paxos

- [x] M5-001 — Complete the source, quorum and crash-recovery audit against R2 and R3.
- [x] M5-002 — Implement durable Phase 1 and Phase 2, recovery with highest-ballot adoption, and bounded pipelining in a shared core. Verify both quorum policies in deterministic simulation.
- [x] M5-003 — Implement versioned WAL and snapshot recovery, peer transport, and local forwarding through the stable leader. Verify real-process restart and catch-up.
- [x] M5-004 — Run each variant as a separate benchmark entry with protocol-native catch-up evidence. Run focused regression and correctness checks. Retain all benchmark-admission gates for M7.

The expanded Paxos simulation passed 240 seeds across 3, 5 and 7 replicas, alternating quorum
policies, in addition to the targeted durability, stale-message and quorum-boundary tests.
Both variants passed real-JVM forwarding, crash recovery and snapshot replay.

The initial Compose attempt stopped before workload when a nonpreferred replica won Phase 1.
After the controlled-start fix, both debug-network smokes verified replica 0 as the initial
leader, crashed and restarted it, recorded native catch-up, and passed Porcupine. Multi-Paxos
used three replicas and quorums 2/2. It completed 129 of 215 measurement arrivals in a
47.5-second run. Flexible Multi-Paxos used four replicas and quorums 3/2. It completed
118 of 197 arrivals in a 48.8-second run. Both runs had further leader changes after restart.
Retain the failed and completed attempts under the benchmark host's ignored `results/m5`
directory. This evidence covers functional smoke validation. Measured WAN validation, timer
calibration and the full admission gates remain open for M7.

## M6 — WPaxos

- [x] M6-001 — Audit R6 and the unequal-region quorum construction. Verify cross-phase intersection, production quorum sizes and every single-region loss.
- [x] M6-002 — Implement durable per-key promises, acceptance, decision and gap recovery with a shared event loop and WAL. Verify recovery and alternate Phase 2 regions in simulation.
- [x] M6-003 — Wire balanced initial Phase 1, local forwarding, adaptive stealing, failover, snapshot and full learner catch-up.
- [x] M6-004 — Run focused protocol and benchmark smoke checks. Keep primary parameters and production admission gates open for M7.

The regional quorum tests exhaust the production zone choices and local-majority
intersections. The object and replica simulations cover storage failures, conflicting
campaigns, adaptive stealing, snapshot recovery and learner catch-up. A 24-seed
owner-loss scenario exercises concurrent campaigns under duplication, loss and reordering.

Two three-region Compose debug-network smokes established ownership of eight keys
per replica across 24 keys. Both crashed and restarted the selected owner, captured
the surviving decision frontier, observed catch-up and passed Porcupine. They completed
245 and 254 of 287 measurement arrivals and took 54.6 and 54.7 seconds end to end.
In the second smoke the returning owner reached the sampled frontier 15.2 seconds
after healing. Evidence is retained in the benchmark host's ignored `results/m6`
directory. Full 100,000-key setup, measured-WAN experiments, ownership-policy freezing,
and mandatory benchmark admission still belong to M7.

## M7 — Full validation

- [x] M7-001 — Close implementation gaps for production-scale pilots.
  - [x] Bound Multi-Paxos client intake and execution backlog across undecided gaps.
  - [x] Pipeline WPaxos learner repair, record initialization and ownership metrics, and limit initial Phase 1 fanout with a quorum-preserving fallback.
- [x] M7-002 — Run focused WPaxos T1 pilots with 100,000 keys and qualified WAN shaping. Retain setup costs, recovery and local workload evidence.

Two measured-WAN T1 pilots reused the existing qualification and passed Porcupine.
Balanced ownership setup took about 418 seconds in the baseline and 282 seconds with
preferred Phase 1 targets. Setup WAL syncs fell from 2.50 million to 1.21 million, with
groups of one. The no-fault pilot finished in 535 seconds and the US East crash pilot
in 458 seconds. The no-fault workload showed three sampled adaptive acquisitions out
of four sampled attempts. The crash pilot captured 1,550 decided slots from 20 survivors.
Catch-up observations for all five returning replicas and aggregate service recovery
were censored at the measurement end. Restarted replicas hit intake saturation and
evidence-query timeouts, and their retained WALs lacked 231–451 required prefix slots
per replica. The fix reserved intake and WAL turns for learner repair, kept
durable-history reads outside the WAL wait and protected inventory replies from
synchronized probes. Two follow-up T1 runs passed Porcupine and all five restarted
learners reached their captured frontiers. The final 448-second run reached the
1,493-slot frontier from 20 surviving replicas in 28.9–42.2 seconds after healing.
All retained WALs covered their reference prefixes. Aggregate client service recovery
remained censored under the existing criterion. The benchmark host retains the attempts,
resource samples and phase timings under the ignored `results/m7` directory.

- [x] Prepare manual batch operations. Generate configurable paired plans, retain calibration and run
  progress across sessions, and rebuild partial reports from stored evidence.

The full admission suite, final experimental plan and calibration-methodology freeze remain open.

### Benchmark Readiness and Experiment Plan Finalization

- [x] Review existing workload, calibration, reporting and campaign tooling and record the revised methodology.
- [x] Use a common configurable keyspace and independent Zipf exponent.
- [x] Evaluate calibration against the realized arrival cohort and retain generator-health evidence.
- [x] Generate the approved suite slices and capacity-driven shared load grid.
- [x] Unify leader/owner selection and separate affected-key recovery from learner catch-up.
- [x] Verify manual execution, immutable evidence and cumulative reporting.
- [x] Run the revised T1 diagnostic pilot.
- [x] Separate generator limitations and infrastructure failures from valid calibration bounds.
- [x] Diagnose the Raft throughput cliff and validate exact pending-retry coalescing.
- [x] Compare 2,000 and 10,000 WPaxos keys in matched 180-second T1 diagnostics.
- [x] Apply the approved 35-second warm-up to new no-fault primary runs.
- [x] Acquire WPaxos ownership on first access through durable Phase 1.
- [x] Apply the 1,000-key primary workload and independent-seed calibration policy.
- [x] Run final-workload T1 WPaxos no-fault and owner-crash pilots.
- [x] Pass 1,000-seed simulations, including WPaxos coverage of all production region outages.
- [x] Qualify all four WAN profiles and pass all 20 production no-fault admission runs.
- [x] Complete production fault admission and close M7.

The 10,000-key measured-WAN pilot retained 15 runs under
`results/readiness-pilot-20261225`. All passed Porcupine and reused the matching T1
WAN qualification. All five entries issued and completed 247 of 247 paired arrivals
at 4 ops/s. At 12 ops/s four entries completed 719 of 719 and GeoLM completed
619 of 719 after a transient startup backlog. GeoLM elected the lower-score US East
replica after transfer from East Asia in each run. Its longer 12 ops/s run completed
all 1,110 arrivals from seconds 35–125 with 265 ms p95.

Raft passed the original diagnostic cohort checks at 30 ops/s. At 45 and 60 ops/s
it issued all requests, completed none successfully in the measurement cohort, and
exceeded scheduler lag limits. Its leader stayed stable while exact retry copies
filled the uncommitted proposal backlog. The matched 45 ops/s retest with in-flight
retry coalescing completed 2,753 of 2,755 and passed Porcupine. Peak leader backlog
fell from 4,096 to 167 entries, and copied WAL inspection found 244 duplicate command
records, down from 5,776. This establishes a diagnostic pass at 45, with no valid
saturation bound.

The original WPaxos targeted owner caught up 16.7
seconds after restart completed. Aggregate service recovery was confirmed 54.8
seconds after restart began, and affected-key recovery was censored.

At 24 ops/s, both WPaxos keyspaces completed all 4,381 paired arrivals and passed
Porcupine. With 2,000 keys, initial Phase 1 took 26.3 seconds versus 59.1 seconds with
10,000 keys and used 28,514 versus 124,876 WAL syncs across replicas. The smaller
keyspace produced five adaptive acquisitions and a 23.5% sampled local-owner share
versus zero acquisitions and 19.2% with 10,000. Two acquisitions came after the first
minute. Aggregate performance was stable across the three one-minute windows.
These were the comparison candidates before the owner selected 1,000 keys and
lazy ownership.

The corrected Raft run still had 141 pending requests at second 20 and a 6.8 s p95
in seconds 20–25. Seconds 35–70 had no retries and a 498 ms p95. GeoLM's follow-up
again transferred from East Asia to US East before load, and seconds 20–80
completed all 709 arrivals with a 270 ms p95. The owner approved 35 seconds for
new no-fault primary runs. Failure and recovery windows retain their original
timing. At the 725-run ceiling, estimate 33.3 serial hours with 10,000 keys or 31.9
hours with 2,000. The estimates use T1 setup costs, before deduplication and
excluding calibration.

Raw follow-up attempts, timing and derived comparisons from those earlier
diagnostics are retained under `results/readiness-investigation`.

The final 1,000-key lazy WPaxos T1 pilot at 24 ops/s started with no assigned keys.
Replica startup took 6.0 seconds before network preflight. The 141-second no-fault
run issued and completed 1,517 of 1,517 scheduled measurement requests, with a
390 ms p95, 75.0% sampled local-owner share and two adaptive acquisitions. The
168-second owner-crash run passed Porcupine with a 410 ms pre-fault p95 in each
ten-second half of its baseline and 477 of 477 arrivals completed. The selected
owner covered 23 keys and caught up 26.1 seconds after restart. Aggregate recovery
was confirmed after healing and affected-key recovery remained censored.
Both raw attempts are retained under `results/m7-final`.

The measured candidate passed all 20 no-fault admission runs at 12 ops/s,
with every scheduled request completed, all Porcupine verdicts passing, and
the worst regional scheduler p99 at 1.48 ms. Mean wall time was 140–147 seconds
across the four topologies. T1 reused its qualification, and T2–T4 passed their
statistical and all-pair audits. The first T4 audit and one T1 preflight missed
RTT tolerance. The retained fresh T4 audit and T1 retry both passed under the
same policy. The 1,000-seed Raft, Paxos and WPaxos suites and the additional
deterministic WPaxos production region-outage tests passed.

All 23 production fault checks passed Porcupine. They cover all four fault
types on T1 for every entry and representative common faults on T4. Five
Paxos variants/cases showed startup effects in the pre-fault reference.
Exact in-flight retries now share the pending proposal in both Paxos variants.
All five matched retests completed every pre-fault request without retries
and passed Porcupine. In the T4 Flexible Multi-Paxos partition, first-half
p95 fell from 7.01 s to 650 ms and duplicate leader WAL accepts from 152 to
33. The fault and recovery windows were preserved. One T1 WPaxos regional
restart was still one decision short of its reference at the end of the run;
the catch-up observation remains censored. The other four T1 learners and
all seven T4 learners reached the captured frontiers.

The admitted image is `geoconsensus:m7-paxos-retries` from `7df1ab7`. Retained
no-fault and fault evidence predating that narrow retry fix is supplemented
by the affected 1,000-seed Paxos regression and five production retests.
The 43 original successful checks took 116.6 minutes and the five retests
took 15.0 minutes. The primary campaign estimate is 30.9 serial hours at
the 725-run ceiling, before deduplication and excluding calibration and
infrastructure retries. Evidence and the timing estimate are under
`results/m7-final/admission`. M8 begins with the 50-cell calibration.

### M7 corrective recovery validation

- [x] Apply the approved fault timeline and verify the two recovery cases.
- [x] Verify WPaxos restart scan ordering in simulation.

In both old T4 Flexible Multi-Paxos partitions the seven isolated replicas
raised ballots without a Phase 1 quorum. Their higher ballots preempted the
leader after healing, and no new Phase 1 completed. Lagging proposers needed
sequential history pages while other campaigns could interrupt their scans.
Advisory support checks now prevent a partition without quorum support from
starting those ballots. The 12 ops/s retest kept leader 3 at ballot 1, passed
all 20 restoration probes and completed 1,117 of 1,139 post-heal arrivals
and all 620 final-50-second arrivals. Previously the corresponding retest
completed 18 of 758 post-heal arrivals and had zero final-50-second successes.
All seven returning learners reached their reference 15.7–16.7 seconds after
healing began.

The old T1 Raft learner answered probes while its leader backed up one index
at a time through the absent suffix. With the short-log hint, node 0 reached
its reference 12.8 seconds after restart began and finished at applied index
2,157 against a cluster maximum commit of 2,158. All 16 restoration probes
passed. The new run retained the original leader while the older run elected
another, so the physical timing difference includes the election trajectory.
Both retests used the revised timeline and passed Porcupine. They took 249.8
and 238.9 seconds. Both completed all 326 pre-fault arrivals without retries.

The old WPaxos learner missed key 309, slot 2 at peer journal position 474.
It started its restart scans at offset 475 and deferred older positions while
cycling through each peer. It now probes one suffix before returning to prefix
scans. The regression and 1,000-seed WPaxos suite passed. The old observation
remains censored.

Use the candidate `geoconsensus:m7-corrective` from `556391f`, recorded in
`results/m7-corrective`. The updated ceiling estimate is about 34.0 serial hours
before deduplication, excluding calibration and infrastructure retries. The
evidence supports beginning the five T1 baseline calibration cells after owner
review.

- [x] Correct extended diagnostic fault cooldown and add explicit, scoped calibration evidence reuse.
- [x] Add read-only evidence export for full results trees or selected runs and calibrations.

## M8 — Experiments and analysis

- [x] Inspect the five initial T1 calibrations, implement bounded adaptive search,
  add live progress, and make qualification prerequisites resumable.
- [x] Complete independent T1 baseline confirmations. Non-ramp capacities are
  61, 53, 27, 27 and 29 ops/s in protocol order, with WPaxos a lower bound.
- [x] Prepare the five matched open-loop ramp diagnostics for owner execution.
- [x] Add per-invocation session manifests and selective session export.
- [x] Apply the approved 45-second open-loop warm-up and lightweight verified preflight.
- [x] Review the representative T1 session. Raft validated 65 ops/s with a service-failing 71 ops/s bound under the 45-second warm-up.
- [x] Prepare matched 71 and 78 ops/s Raft diagnostics with 90-second warm-up. Include current calibration records in session exports and retain recovered connectivity rechecks.
- [x] Review the 90-second Raft settling runs. Both 71 and 78 ops/s had full measurement success, no retries and about 400 ms p95. Historical closed-loop results also showed settling during measurement for several entries.
- [x] Prepare the revised rate and concurrency ramps, the isolated definitive results root, and the seven diagnostic runs.
- [x] Complete fresh definitive T1 baseline calibration. Session `20261229T163309Z-0d4b2ee32b9a` validated 69, 90, 44, 45 and 59 ops/s in protocol order. WPaxos is a lower bound.
- [x] Separate execution, correctness, generator scheduling and comparison eligibility in campaign reports.
- [x] Inspect WPaxos at 59/62/65 ops/s and prepare 16 isolated retry diagnostics.
- [x] Review retry session `20261230T074303Z-fd75a5dae46d`. All 16 generators were healthy and all four controls achieved 100% measured success. Retain CLIENT-003.
- [x] Preserve uncertain WPaxos forwarding outcomes through fallback rejection.
- [x] Apply common performance timing to standalone and pilot runs. Verify historical effective timings and preserve separate calibration, smoke and fault schedules.
- [x] Prepare the approved fixed-rate T1 S1 pilot with 60 checked runs in 12 paired blocks. Preserve the final primary matrix.
- [x] Freeze preliminary S1 on the benchmark host and verify the resolved ramp in client and effective configurations across all five protocols.
- [x] Review all 60 preliminary S1 observations. Retain the six scheduling-limited runs for diagnostics.
- [x] Prepare preliminary S3 and verify exact reuse of all 15 S1 runs at 22 ops/s.
- [x] Accept preliminary S3. All 45 observations (30 new, 15 reused) passed Porcupine and performance eligibility. All 58,830 measurement arrivals succeeded. WPaxos showed strong locality sensitivity.
- [x] Move the production failure reference to seconds 90–120 after startup instability in six Paxos observations. Verify historical schedules, the extended diagnostic and recovery censoring.
- [x] Prepare and verify 12 preliminary T1 S6 blocks and a separate optional T4 partition block.
- [x] Accept all 60 T1 S6 observations. Preserve three censored global recoveries. Defer optional T4.
- [x] Prepare the WPaxos T1 regional crash diagnostic. Cross the three S6 seeds with all three failed regions and verify exact reuse of the three original observations.
- [ ] Execute six additional crashes and review all nine observations for regional and seed effects. US East is the preferred second Phase 2 region for three surviving regions, a possible contributor to investigate.
- [x] Add diagnostic WPaxos Phase 2 recipient policies and bounded replication, forwarding and learner-lag evidence. Retain the original control.
- [x] Prepare 18 balanced fresh observations and two independently runnable extended controls. Verify pairing against the preliminary workload and network settings.
- [x] Review all 20 Phase 2 observations. Adopt EARLY_FALLBACK for new WPaxos runs and retain legacy frozen identities. Previous WPaxos capacities do not qualify.
- [x] Isolate Phase 1 early expansion to preferred first ballots and test history adoption, preemption, retry and restart. Keep EXISTING as standard.
- [ ] Address the approved GeoLM score rule, investigate Raft restart elections and finalize recovery metrics in separate follow-up work.

Under seed 21, the 62/65 ops/s measurements had scheduler limits, almost four
submissions per arrival, 580/474 failed-forward acquisitions, zero completed
adaptive moves and about 92% of sampled replica time in WAL sync. The 59 ops/s
search recovered during warm-up. These observations cannot isolate the trigger.
All replica data directories share the approved ext4 SATA SSD. The matched 62
ops/s control spent 45.9% of sampled replica time in WAL sync. The first two
diagnostics averaged 2.72 ms per sync versus 5.07–5.17 ms for the rest. Review
run order and host pressure alongside S1 results.
