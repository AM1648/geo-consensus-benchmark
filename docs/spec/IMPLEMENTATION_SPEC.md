# Benchmarking Consensus Algorithms in Geo-Distributed Systems
## Implementation specification v3 — consolidated decision baseline

Status: Architectural decisions approved through Round 13; lightweight development workflow subsequently approved. Implementation may begin with shared infrastructure and Raft. Protocol transition audits and measured environment manifests remain required gates before final experiments. This is the active consolidated specification; superseded specifications are not part of this package. Requirements are identified by stable IDs; MUST is binding, SHOULD requires a documented justification to deviate, MAY is optional. [F] = frozen; [C] = configurable and recorded per run; [P] = pilot-determined, frozen before primary experiments; [G] = unresolved validation gate, not permission to guess.

## 1. Research goal and scope

CORE-001 [F] Compare client-observed latency, sustainable throughput, communication cost, availability and recovery under geo-distributed WAN conditions. Study workload mix, key popularity, regional data-access locality, topology, leader placement, quorum choices and failures. Separate capacity from equal-load comparisons. Do not claim a universal winner.

CORE-002 [F] Seven primary entries, five fundamental implementations:

| ID | CLI protocol | Definition |
|---|---|---|
| P1 | raft | Fixed-membership Raft |
| P2 | raft-geolm | Raft with mean-delay leadership transfer |
| P3 | multipaxos | Stable-leader majority Multi-Paxos |
| P4 | flexible-multipaxos | Multi-Paxos with Q2=8, Q1=N−7 |
| P5 | epaxos-star | EPaxos* (not original EPaxos) |
| P6 | swiftpaxos-c2 | SwiftPaxos C2 |
| P7 | wpaxos | WPaxos with geographic quorums and adaptive ownership |

CORE-003 [F] Implement consensus logic independently from published specifications; no public consensus implementation code, copied logic, or consensus library. Shared project-owned logic and general-purpose libraries are allowed. Use the external Porcupine linearizability checker. No Raft leases, GeoElect, OptimalLeader, Atlas, SwiftPaxos C1, dynamic membership, Byzantine faults, disk corruption/loss, TLS/security, cross-key transactions or workload migration experiments. Process crash/restart is supported, not permanent disk failure. Do not label the GeoLM-style heuristic as an exact implementation of a published GeoLM system.

CORE-004 [F] All protocols expose the same linearizable GET/PUT register interface. Every logical GET and PUT goes through consensus; no local read shortcut. Success only after protocol-safe durable commitment and execution (including deduplicated results). No all-replica execution barrier. Client routing is local-only; internal routing is protocol-native. Single host, fixed membership, same node resources and transport. All implementations retain full KV state and learn committed commands, including WPaxos non-voting learners. No application-level message batching in primary runs; opportunistic WAL group commit is allowed.

## 2. Architecture

ARCH-001 [F] Java 21 LTS, Gradle multi-module monorepo, pinned dependencies, Gradle wrapper, common node image (one JVM per replica), Java client (one process per region), Go adapter for the pinned Porcupine checker and Python orchestration/analysis. Suggested modules: core/{common,transport,storage,state-machine,metrics}; protocols/{raft,multipaxos,epaxos,swiftpaxos,wpaxos}; applications/{node,client}; checker; orchestrator; deployment; configurations/{topologies,networks,workloads,experiments}; analysis; tests; docs.

ARCH-002 [F] A single protocol event loop owns mutable consensus state per node; network handlers, timers, WAL writer, and ordered KV execution use asynchronous interfaces and post completion events. Many commands may be in flight. No blocking on network or disk in the event loop. Guard stale asynchronous completions by protocol ballot/term and operation generation. Bound queues, measure backlog and do not silently drop work. Same logic runs under simulator and production; inject transport, durable store, clock, timer, scheduler and random generator. Do not force protocols into a global log abstraction.

ARCH-003 [C] Core interfaces: protocol event intake (client, peer, timer, durable completion, execution completion, lifecycle); typed outbound effects; state machine command/result; stable unique request and instance IDs; metric event sink; protocol-owned recovery frontier. Configuration validation precedes startup; protobuf schemas are versioned. Protocol-specific message types and guards follow the references rather than an invented generic consensus RPC.

## 3. Topologies

TOP-001 [F] Four production shapes (R=regions, N=replicas):

| ID | Region sizes | N | R |
|---|---|---:|---:|
| T1 | 5,5,5,5,5 | 25 | 5 |
| T2 | 3,3,3,3,3,3,3 | 21 | 7 |
| T3 | 7,7,7 | 21 | 3 |
| T4 | 3,3,5,7,7 | 25 | 5 |

TOP-002 [G] One canonical seven-region real-world network pool. Candidate regions: US East, US West, Western Europe, East Asia, Southeast Asia, Australia, South America. Exact anchors, region subset and assignment for T1/T3/T4 must be frozen in a versioned manifest before calibration. T3 uses geographically spread regions; T1 and T4 SHOULD share the same region set to isolate placement effects. Stable IDs, static IPs, deterministic mapping. See infrastructure spec.

## 4. Documentation and precedence

| File | Authority |
|---|---|
| PROTOCOL_REFERENCES.md | Publications and deviations |
| PROTOCOL_SPEC.md | Protocol-specific design constraints and audit gates |
| INFRASTRUCTURE_SPEC.md | Transport, durable storage, network and lifecycle |
| WORKLOAD_SPEC.md | Client, KV semantics, calibration and correctness history |
| EXPERIMENT_SPEC.md | Suites, fault targets, metrics, reporting and storage |
| TESTING_SPEC.md | Acceptance criteria and test requirements |
| IMPLEMENTATION_PLAN.md | Ordered milestones and completion gates |
| DECISIONS.md | Decision trace and unresolved engineering choices |
| [DEVELOPMENT.md](../DEVELOPMENT.md) | Development workflow, autonomy, engineering conventions and definition of done |
| [AGENTS.md](../../AGENTS.md) | Concise repository-wide coding-agent instructions |

Published safety conditions override any contradictory engineering convenience. A conflict with an approved research requirement blocks the affected implementation until resolved and recorded; it is not permission to silently change an algorithm. Primary experiment configuration is immutable once frozen. This package is not a line-by-line transcription of protocol pseudocode; complete the per-protocol transition/durability audit before coding the corresponding protocol. Do not fabricate RTT data, measured capacity or experimental results.
