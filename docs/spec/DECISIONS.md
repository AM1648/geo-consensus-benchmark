# Decision record

All architectural selections through Round 13 and the subsequent lightweight development workflow were accepted in conversation. The latest explicit decisions override earlier rounds.

| Round | Accepted decisions |
|---|---|
| 1 | Independent Java consensus implementations, shared libraries, remove leases, all GET/PUT via consensus, event-loop async I/O, shared WAL strict and opportunistic group commit (primary). |
| 2 | Authoritative publications with fixes, EPaxos*, same-key read/write conflicts, Swift C2. |
| 3 | Include Flexible Multi-Paxos, WPaxos, keep GeoLM in core. Drop GeoElect, OptimalLeader, Atlas and C1. Static locality global/80%/95%, no migration suite. |
| 4 | SIGKILL process crash, preserved durable directories, snapshots required, no mandatory compaction, native catch-up, shared SSD/NVMe. |
| 5 | Replicated dedup, local balanced proxy, reply after execution, dedicated checks mandatory; benchmark checking configurable online/offline, offline default. |
| 6 | Real network matrix, controlled leaders, geographically selected C2, any single-region WPaxos failure tolerance, topology-aware timers. |
| 7 | Three common faults + targeted suite, deterministic targets, uniform 20s fault, clients remain active, separate recovery/catch-up/availability. |
| 8 | Two-stage regional Zipf/uniform, equal demand per region, asynchronous bounded open loop, adaptive sweep + validation. |
| 9 | Java 21, Gradle monorepo, common image, identical limits, Python orchestration, deterministic preinitialized data. |
| 10 | Focused suites, five paired randomized reps, broad metrics, immutable files/Parquet, reproducible analysis. |
| 11 | Layered simulation/testing, ten gates, incremental milestones, master + supporting specs. |
| 12 | Realistic measured/estimated jitter/loss primary, 2s attempts/3 retries/9s deadline, capacity criteria, controlled absolute rates. |
| 13 | WPaxos adaptive stealing, balanced initial ownership with no workload knowledge. |
| Development workflow | Keep nine specs plus AGENTS.md and DEVELOPMENT.md; risk-based testing without weakening acceptance gates; one implementing agent, research/review on demand; routine engineering autonomy; incremental shared infrastructure and overlapping M1–M3 where useful. |
| GitHub and publication | Public GitHub repository and Apache License 2.0 from the first public commit. Use `dev` for ordinary development and integration, with feature branches from `dev` for substantial, risky or isolated work. Commit and push each validated step. Reserve `main` for validated milestones with explicit owner approval. Run one fast CI workflow on pushes and pull requests for both branches. Pull requests are optional. See DEVELOPMENT.md for publication rules. |
| Project review — WAN | Allow delay/jitter-induced NetEm reordering. Remove the FIFO and NetEm rate-scheduling requirements. Record observed reordering without an acceptance threshold or an inference about real-world rates. Keep nonbinding HTB ceilings and preserve results with their original shaping configuration. |
| M3 physical-host pilot — RTT preflight | The owner approved one 320-probe confirmation before load for paths that met the original reply requirement and missed the RTT tolerance. Retain both samples and apply the same RTT tolerance and 70% reply floor. Replaying the longer audit at its 12 ms cadence found 513 misses in 4,800 windows of 20 probes and zero in 300 windows of 320 probes on T1 region pairs. Live pilot validation is required. |
| Post-M3 network review | Qualify all peer paths initially and after material changes. Reuse valid audit evidence and verify every replica's qdisc, classes and filters per run. Use deterministic representative probes with full replica coverage, and escalate failed preflight to all-pair diagnostics. Retain the RTT, reply and confirmation thresholds. |
| Post-M3 T1 development preset | Use replication window 16 and the pilot's resource and queue caps for development. The controlled 4/8/16/32/64 pilot is a closed-loop comparison on one leader placement. Freeze the primary window in M7. |
| M4 GeoLM pilot policy | Use shared Raft timers for reachability freshness, abort and cooldown. During benchmark setup verify the requested initial leader before releasing GeoLM's native optimization at the workload start barrier. Freeze the transfer policy in M7. |
| Project review — linearizability | Require pinned Go Porcupine as the sole search engine. Retain the Python history adapter and immutable evidence. Preserve previous verdicts and store each offline recheck with engine version, limits and history hash. |

| Benchmark readiness scope | Use the revised controlled slices. Keep leader/owner crash on T1 only so S6 stays at 175 runs and the overall ceiling at 725. |
| M7 final workload and calibration | Use 1,000 deterministic initial values and lazy WPaxos ownership. Retain the five algorithms and suite matrix. Use 35 seconds of warm-up for normal primary and calibration trials, 30 seconds for exploratory closed-loop measurements, and 60 seconds for definitive measurements. Use 10% rate steps and independently confirm the highest passing rate. Keep existing failure and recovery windows. |
| Five-entry benchmark scope | The owner approved retaining Raft, Raft + GeoLM, Multi-Paxos, Flexible Multi-Paxos and WPaxos and retiring EPaxos* and SwiftPaxos C2. The smaller matrix focuses implementation and validation on geographic leader placement, quorum design and adaptive ownership. This decision supersedes the earlier selections of those two entries and their protocol-specific policies. Preserve M1–M4 evidence, the remaining experiment parameters and correctness gates. M5 covers the Multi-Paxos variants, M6 WPaxos, M7 full validation and M8 experiments and analysis. |
| M5 Paxos controlled startup | Nonpreferred replicas participate in Phase 1 and Phase 2 during setup and wait for workload release to initiate campaigns. This preserves the requested starting placement during JVM startup while keeping the ordinary election and quorum rules. Validate timer and restart behavior on measured WAN topologies in M7. |
| M6 WPaxos development policy | Use a seed-shuffled balanced initial nomination, with Q1 required for every key. Observe up to 64 distinct recent requests per object over 15 seconds, require at least eight, and use a 30-second cooldown for adaptive moves. Prefer local and nearest eligible Phase 2 zones, and retry other zones after a stall. Validate the timings, full keyspace setup and policy under measured WAN conditions before the M7 freeze. |
| M7 execution profile | Retain the checked-in measured WAN manifest, G1GC with one active processor per JVM, and the shared resource profile on the 16-logical-CPU, 31 GiB ext4 SSD host. Use 0.42 CPUs, a 256 MiB heap and 448 MiB of memory per replica, and 0.34 CPUs, a 192 MiB heap and 320 MiB of memory per client. Retain the configured queue limits, the 16-entry replication window, opportunistic WAL group commit, and the topology-aware timers and protocol quorum policies. |
| M7 recovery and checking | Keep the 15-second target-selection window, existing fault and recovery windows, and protocol-native frontiers. Retain reduced service and right-censored recovery observations. Use pinned Porcupine with the default 10-second search and 4,096 modeled operations per key, preserving verdicts and append-only rechecks. WPaxos retains its 64-sample, 15-second observation policy, eight-request minimum and 30-second cooldown. |
| M7 corrective fault timing | Use the common 35-second warm-up, 30-second reference, 20-second fault, 90-second post-fault observation and 10-second cooldown. Compare both 15-second baseline halves. The prior schedule remains part of retained attempt identities. |
| Calibration evidence reuse | Keep exact matching by default. Allow an explicit owner approval for one original and current identity pair, covering a validated capacity or selected equivalent trials. Reprocess measurements when required and retain the original evidence and verdicts. |

## Explicitly unresolved / engineering defaults

| Item | Status and resolution |
|---|---|
| Sustainable capacities | Only independently confirmed rates are eligible for plan generation. Keep the 0.05 outstanding requests/s slope alongside success and boundary occupancy. The full 50-cell calibration will provide the rates for the frozen campaign. |
| Experiment counts | Pre-dedup counts verified arithmetically; exact dedup only after rates and effective configs freeze. |
