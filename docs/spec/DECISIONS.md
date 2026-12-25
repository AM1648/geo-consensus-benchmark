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

| Benchmark readiness scope | Use the revised controlled slices and 10,000-key T1 baseline. Keep leader/owner crash on T1 only so S6 stays at 175 runs and the overall ceiling at 725. Pilot the revised configuration before freezing campaign parameters. |
| Readiness follow-up | Separate generator-limited and infrastructure-invalid results from service saturation. The owner approved a 35-second common warm-up for new no-fault primary runs after the 20-second review. Retain the 60-second primary measurement provisionally and keep the existing failure and recovery windows. Evaluate 2,000 keys with paired, 180-second WPaxos diagnostic measurements. The primary keyspace remains 10,000 pending review. |
| Five-entry benchmark scope | The owner approved retaining Raft, Raft + GeoLM, Multi-Paxos, Flexible Multi-Paxos and WPaxos and retiring EPaxos* and SwiftPaxos C2. The smaller matrix focuses implementation and validation on geographic leader placement, quorum design and adaptive ownership. This decision supersedes the earlier selections of those two entries and their protocol-specific policies. Preserve M1–M4 evidence, the remaining experiment parameters and correctness gates. M5 covers the Multi-Paxos variants, M6 WPaxos, M7 full validation and M8 experiments and analysis. |
| M5 Paxos controlled startup | Nonpreferred replicas participate in Phase 1 and Phase 2 during setup and wait for workload release to initiate campaigns. This preserves the requested starting placement during JVM startup while keeping the ordinary election and quorum rules. Validate timer and restart behavior on measured WAN topologies in M7. |
| M6 WPaxos development policy | Use a seed-shuffled balanced initial nomination, with Q1 required for every key. Observe up to 64 distinct recent requests per object over 15 seconds, require at least eight, and use a 30-second cooldown for adaptive moves. Prefer local and nearest eligible Phase 2 zones, and retry other zones after a stall. Validate the timings, full keyspace setup and policy under measured WAN conditions before the M7 freeze. |

## Explicitly unresolved / engineering defaults

| Item | Status and resolution |
|---|---|
| Network data | Seven IPv4 Atlas anchors and T1–T4 assignment recorded for the 2026-11-08 through 2026-12-08 UTC window. The versioned manifest records both directions, sample counts, source URLs and raw hashes. The M3 NetEm pilot audit passed on the physical host. The primary network profile remains subject to M7 validation. |
| Physical host | M3 qualified a bare-metal Linux host with 16 logical CPUs, 31 GiB RAM and an ext4 SSD using 0.42 CPUs and 448 MiB per replica and 0.34 CPUs and 320 MiB per client. These settings are recorded in the T1 pilot configuration. The resource profile for primary experiments remains subject to M7 validation. |
| WPaxos | Variable-zone local-majority quorum proof derived; validate source compatibility and implementation. Adaptive window/threshold/cooldown and balanced ownership genesis procedure require freeze. |
| Snapshots/persistence | Shared WAL v1 and snapshot v1 are recorded in STORE-002 and STORE-003. Each protocol still requires a transition, safe-cut, and serialization audit before implementation. Primary experiments retain the WAL. |
| Retry/dedup | Same-ID conflict handling is conservative safety refinement; test interaction with generalized consensus and replay. |
| Checker | Finalize checker bounds and validate evidence and clock mapping at production scale. Benchmark checks remain configurable. |
| Timers / queue limits | Exact deterministic formulas, maximum outstanding and queue capacities pilot-determined. |
| Calibration | Only valid unsustainable trials set an upper bound. Keep the 10% search steps, 0.05 outstanding requests/s backlog slope and 60-second confirmation as pilot settings. The old Raft stress trials had falling client backlog while timeouts dominated, so assess slope alongside success and boundary occupancy. Review bounded midpoint refinement between valid bounds and an independent-seed confirmation of the highest passing rate before freezing policy. |
| Readiness keyspace and measurement | The matched 2,000-key WPaxos run shortened initialization and showed sparse adaptive moves extending past the first 60-second window. Aggregate throughput and latency were stable across the diagnostic windows. Review adopting 2,000 keys for all five entries. Retain 60 seconds provisionally for primary performance and preserve longer adaptation diagnostics separately. |
| Fault/recovery | Freeze target observation windows, exact recovery timing/censor conventions and protocol-native frontier capture. |
| Experiment counts | Pre-dedup counts verified arithmetically; exact dedup only after rates and effective configs freeze. |
| Network verification | Validate NetEm RTT, jitter and loss with statistically sufficient samples and confirm HTB ceilings are nonbinding. Record reordering as an observation; per-run short probe not loss certification. |

These open items are disclosed rather than filled with invented measurements or protocol rules. Engineering defaults in supporting specs (e.g. WAL format, same-ID ordering, WPaxos adaptive hysteresis, RTT fallback and clock mapping) are proposed concrete refinements of approved policies, not independently user-approved parameter values. Resolve or record before their affected implementation/experiment gates. No protocol code or experimental data is delivered by this package.
