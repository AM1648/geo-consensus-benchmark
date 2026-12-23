# Authoritative protocol references

REF-001 [F] Implement independently from papers; use general-purpose libraries only. Record the exact retrieved revision, source URL, date, hash and relevant algorithm/figure numbers in the protocol implementation notes. The papers, not public implementations, are the normative source for state transitions. Published correctness fixes must be identified, not assumed.

| ID | Source | Application |
|---|---|---|
| R1 | Ongaro & Ousterhout, In Search of an Understandable Consensus Algorithm (extended), 2014. https://raft.github.io/raft.pdf | Fixed membership, elections, replication, commitment, persistence and snapshots; leadership transfer is an explicit project extension. |
| R2 | van Renesse & Altinbuken, Paxos Made Moderately Complex, 2015. https://doi.org/10.1145/2673577 ; https://paxos.systems/how/ | Fixed-membership multi-decree protocol, adoption, acceptor and replica behavior. |
| R3 | Howard, Malkhi & Spiegelman, Flexible Paxos: Quorum Intersection Revisited, OPODIS 2016. https://fpaxos.github.io/ | Cross-phase intersection; asymmetric quorum configuration. |
| R4 | Ryabinin, Gotsman & Sutra, Making Democracy Work: Fixing and Simplifying Egalitarian Paxos, OPODIS 2025. https://drops.dagstuhl.de/entities/document/10.4230/LIPIcs.OPODIS.2025.22 ; extended v1 https://arxiv.org/html/2511.02743v1 | Corrected EPaxos*, especially §3–4 and recovery appendices. |
| R5 | Ryabinin, Gotsman & Sutra, SwiftPaxos: Fast Geo-Replicated State Machines, NSDI 2024. https://www.usenix.org/conference/nsdi24/presentation/ryabinin ; https://www.usenix.org/system/files/nsdi24-ryabinin.pdf | C2 quorum system, dependencies, fast/slow voting and recovery. |
| R6 | Ailijiang et al., WPaxos: Wide Area Network Flexible Consensus, IEEE TPDS 31(1), 2020. https://doi.org/10.1109/TPDS.2019.2929793 ; arXiv v4 https://arxiv.org/html/1703.08905v4 | §III–IV geographic quorums, per-object logs, Phase 1/2; §V-A majority-zone adaptive stealing. |
| R7 | Diego Ongaro, Consensus: Bridging Theory and Practice, Stanford dissertation, August 2014. https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf | §3.10 leadership transfer, with Fig. 3.1 and §§3.4–3.6 supplying the unchanged Raft election, replication and persistence rules. |

## Deviations and configuration choices

- Raft+GeoLM-style: project heuristic weighted by other-region replica counts, not a claim of reproducing an entire published GeoLM framework.
- Multi-Paxos: membership change removed; explicit stable ballot leader and per-slot ordered application. Flexible variant changes quorum predicates, not the agreement logic.
- EPaxos*: use its actual recovery (not original EPaxos Prepare/Accept recovery transplanted into it). Choice of optimized non-thrifty form is a proposed engineering default; verify it at protocol audit.
- SwiftPaxos: clients use regional proxies instead of direct fanout. Benchmark success after durable execution, not early optimistic replies. Preserve published voting/recovery invariants; document the completion-boundary difference when comparing published performance.
- WPaxos: fixed membership, full-state learners, variable-sized zones using the cross-phase proof in PROTOCOL_SPEC; GET is ordered as a command. Adaptive migration uses observed origin counts, not workload-generator knowledge. Initial balanced ownership is an engineering policy, established by valid Phase 1.
- All: shared durable WAL, no network application batching, common client response policy, process restart, local snapshots without compaction. Crash-recovery adaptations of papers that model crash-stop must undergo a persistent-state audit. No claim that these adaptations are formally proven.

## Supporting references

RIPE Atlas anchor mesh: https://atlas.ripe.net/docs/apis/rest-api-manual/anchors/anchor-measurements/ ; results: https://atlas.ripe.net/docs/apis/rest-api-manual/measurements/results-and-latest/ . NetEm: https://man7.org/linux/man-pages/man8/tc-netem.8.html . Porcupine checker: https://github.com/anishathalye/porcupine .
