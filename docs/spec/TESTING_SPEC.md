# Testing and acceptance

TEST-001 [F] Five layers: shared infrastructure unit tests; protocol transition unit tests; deterministic simulator; real container integration; benchmark infrastructure validation. Production protocol logic identical in simulation; simulated transport, durable store, monotonic clock/timers and scheduler. Seeded delays, drops, duplication, reordering, partitions, process crash/restart, interrupted writes, unsynchronized state loss and stale completions. Preserve seed, configuration and reproducible event trace for failure. Event bounds and liveness assumptions explicit. Formal verification not mandatory; tests do not prove safety.

TEST-002 [F] At least 1,000 randomized simulation seeds per fundamental protocol, plus extension-specific tests; 3/5/7 replicas where valid, plus geometry/quorum configurations representative of production. Integration across all four production topologies and all supported failure scenarios; >=1 successful smoke benchmark per entry/topology. Include no-fault fast/slow path, high conflicts, pipelining, duplicate GET after intervening PUT, concurrent duplicate PUT, timed-out commit, leader/coordinator crash at each phase, higher ballots/stale messages, restart with partial WAL, snapshot restoration, retry across proxy/owner changes, WPaxos regional quorum failure, recovery of unknown commands, and fairness/instrumentation checks. Ensure protocol invariants and checker run in dedicated tests, histories complete. Assert liveness only under supported assumptions and quorums.

| Gate | Mandatory acceptance |
|---|---|
| G1 functionality | GET/PUT, concurrent requests, forwarding, no local reads |
| G2 safety | Published invariants hold in required tests |
| G3 linearizability | Every mandatory correctness history receives PASS from Porcupine |
| G4 dedup | Logical effect once and cached result correct under retries and crashes |
| G5 durability | Acknowledged operations survive supported crashes; simulated unsynced loss |
| G6 recovery | Interrupted instances recover safely, eventual progress when assumptions hold |
| G7 snapshots | Safe cut, state/hash and metadata restoration, history catch-up |
| G8 fault tolerance | Progress where promised, including any single-region loss for WPaxos |
| G9 integration | Config, gRPC, shaping, orchestrator, metrics and history adapter validated |
| G10 resources | No unintended unbounded queues/threads or memory growth for run duration; no unreported overload |

TEST-003 [F] Protocol-specific invariant checks: Raft election safety/log matching/leader completeness/current-term commit; GeoLM transfer and unavailable target; Paxos per-slot agreement and ballot monotonicity; Flexible cross-phase intersection; EPaxos* conflicting-command ordering and recovery validation; SwiftPaxos fast/slow agreement, ballot recovery, dependency acyclicity; WPaxos per-key agreement, ownership handover and geographic intersection. Check no committed command lost, no duplicate logical effect, executed states consistent with legal order. Use appropriate protocol-specific invariants, not Raft terms for all. Record counterexamples and stop promotion until fixed; rerun regression tests after fixes.

TEST-004 [G] Protocol audit delivers transition table, persistent-state map, snapshot/frontier definitions, implementation-specific adaptations and tests with stable IDs. Infrastructure audit delivers measured host resource profile, network manifest, qdisc validation, scheduler/clock validation, checker adapter validation and calibration policy. Benchmark admission requires all gates and frozen parameters, not just compiling. Validate WPaxos geometry and all single-region outages, Swift C2 fast member loss with slow path available, Flexible Phase 1/2 boundary cases and EPaxos* chosen parameters. Dedicated checker tests include histories that cannot be checked by simple timestamp replay.

## Development-time execution policy

TEST-005 [F] Risk-based testing applies without weakening TEST-001–004 or G1–G10. During ordinary edits run targeted tests; before completing a task run relevant component tests and a fast regression suite. At milestone boundaries run extended applicable simulation and integration suites; before benchmark admission run every applicable mandatory acceptance gate, including TEST-002. Do not execute 1,000 seeds, every production topology or all benchmark suites after unrelated small changes. No mandatory coverage percentage or strict test-first ordering. Regressions with meaningful behavior receive regression tests. Record which commands passed, failed or were not run in task/PR summaries; no separate test report required. See [DEVELOPMENT.md](../DEVELOPMENT.md) for risk and review policy.
