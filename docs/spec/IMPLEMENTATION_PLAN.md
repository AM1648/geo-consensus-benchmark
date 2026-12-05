# Implementation plan

| Milestone | Work and exit condition |
|---|---|
| M1 shared infrastructure | Gradle modules, typed protocol event loop, transport, WAL/snapshots, KV/dedup, clocks, simulator interfaces; infrastructure unit tests pass. |
| M2 Raft | Complete source transition audit; elections, replication, durability, snapshot and recovery; deterministic correctness tests pass. |
| M3 benchmark vertical slice | Java client, Python CLI, Docker Compose, network model, metrics/history, checker; Raft end-to-end smoke and failure tests. Obtain real WAN measurements and validate host. |
| M4 GeoLM | Score, eligible target selection, safe leadership transfer and abort tests. |
| M5 Multi-Paxos / Flexible | Fixed membership, stable leadership, slot recovery, majority and asymmetric quorum validation. |
| M6 EPaxos* | Source audit, chosen variant, dependency/execution/recovery logic, crash-recovery adaptation and checker tests. |
| M7 SwiftPaxos C2 | Source audit, deterministic ballot quorum, votes/dependencies/recovery, proxy/execution response adaptation. |
| M8 WPaxos | Source audit, geographic quorum validation, genesis, adaptive ownership and per-object recovery. |
| M9 full validation | All gates pass; freeze network, timer/ownership policies, host limits, checker, calibration thresholds, fault schedule, experiment schemas. |
| M10 experiments | Calibrate, generate deduplicated frozen plan, execute paired suites, preserve raw evidence, regenerate analysis and report limitations. |

PLAN-001 [F] Each protocol enters benchmark only after its gates pass. Do not substitute simplified versions. If blocked by source ambiguity or unsupported resource profile, record it; do not silently revise research scope. Keep independent implementation code provenance. Freeze all pilot-determined settings before final matrix.

PLAN-002 [G] Immediate next deliverables are the repository/build bootstrap, minimum shared infrastructure for Raft, and the Raft transition map. Network acquisition/validation, exact schemas and checker adapter regression histories are M3 deliverables; later protocol-specific details are required at their respective milestones. This package is not evidence that code, tests, network validation or experiments have run.

PLAN-003 [F] M1–M3 may overlap to deliver the first working Raft vertical slice sooner. Build only infrastructure needed by known requirements and the next concrete consumer. Preserve shared module boundaries and simulation seams; generalize after real reuse demands it. The order below is a working backlog, not a requirement to finish every infrastructure feature before starting Raft. See [DEVELOPMENT.md](../DEVELOPMENT.md).

## Current work — M1 / first Raft vertical slice

The M1-001 bootstrap passed local verification and is available on `origin/m1-001-bootstrap`. The first hosted GitHub Actions run is still pending. Keep this checklist current in the repository. Use short task descriptions in conversation, issues or commits; no mandatory per-task Markdown files. Split or reorder tasks when useful, retaining all milestone exit conditions.

- [ ] M1-001 — Bootstrap public GitHub repository (`main`, owner-authorized remote), Apache-2.0 root LICENSE, `.gitignore`, Gradle wrapper/modules, Java 21, pinned dependencies, one minimal GitHub Actions CI workflow and README; verify local build/test commands and CI when remote access is available. Record unavailable remote checks without claiming success.
- [x] M1-002 — Common IDs, GET/PUT commands/results, typed configuration and validation; test identity and invalid inputs.
- [ ] M1-003 — Deterministic clock/scheduler, timer cancellation, seeded randomness and bounded reproducible event execution.
- [ ] M1-004 — Minimal single-threaded protocol runtime with asynchronous effects/completions, lifecycle and explicit overload behavior.
- [ ] M1-005 — Simulated transport and durable-storage seam; support reproducible failure schedules and loss of unsynchronized state.
- [ ] M1-006 — KV state machine, deterministic genesis, deduplication and state hashes.
- [ ] M1-007 — Shared durable WAL, strict and opportunistic group commit, replay, sync failures and crash tests.
- [ ] M1-008 — Snapshot publication and restore utilities, retaining safety metadata; implement native Raft boundary in M2.
- [ ] M1-009 — Persistent gRPC transport, protobuf messages and message accounting, driven by concrete protocol needs.
- [ ] M1-010 — Validate shared infrastructure with the first Raft integration; complete outstanding M1 requirements without speculative abstractions.

Start the Raft audit early enough to validate runtime/storage interfaces. Bring forward a minimal simulated Raft election and command path as soon as the relevant audit and dependencies permit. Complete real durability, snapshots, recovery and all M2 gates before claiming a complete Raft implementation; M3 then delivers a runnable container benchmark with fault injection, checker and results. Later milestones retain the high-level plan above until implementation approaches them.

Update only the current checklist, material blockers and milestone status; archive completed detail in Git history instead of accumulating progress documents. Record significant approved decisions in the relevant spec and DECISIONS.md.
