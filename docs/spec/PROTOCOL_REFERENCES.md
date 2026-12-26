# Authoritative protocol references

REF-001 [F] Implement independently from papers; use general-purpose libraries only. Record the exact retrieved revision, source URL, date, hash and relevant algorithm/figure numbers in the protocol implementation notes. The papers, not public implementations, are the normative source for state transitions. Published correctness fixes must be identified, not assumed.

| ID | Source | Application |
|---|---|---|
| R1 | Ongaro & Ousterhout, In Search of an Understandable Consensus Algorithm (extended), 2014. https://raft.github.io/raft.pdf | Fixed membership, elections, replication, commitment, persistence and snapshots; leadership transfer is an explicit project extension. |
| R2 | van Renesse & Altinbuken, Paxos Made Moderately Complex, 2015. https://doi.org/10.1145/2673577 ; https://paxos.systems/how/ | Fixed-membership multi-decree protocol, adoption, acceptor and replica behavior. |
| R3 | Howard, Malkhi & Spiegelman, Flexible Paxos: Quorum Intersection Revisited, OPODIS 2016. https://fpaxos.github.io/ | Cross-phase intersection; asymmetric quorum configuration. |
| R6 | Ailijiang et al., WPaxos: Wide Area Network Flexible Consensus, IEEE TPDS 31(1), 2020. https://doi.org/10.1109/TPDS.2019.2929793 ; arXiv v4 https://arxiv.org/html/1703.08905v4 | §III–IV geographic quorums, per-object logs, Phase 1/2; §V-A majority-zone adaptive stealing. |
| R7 | Diego Ongaro, Consensus: Bridging Theory and Practice, Stanford dissertation, August 2014. https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf | §3.10 leadership transfer, with Fig. 3.1 and §§3.4–3.6 supplying the unchanged Raft election, replication and persistence rules. |

## Deviations and configuration choices

- Raft+GeoLM-style: project heuristic weighted by other-region replica counts, not a claim of reproducing an entire published GeoLM framework.
- Multi-Paxos: membership change removed; explicit stable ballot leader and per-slot ordered application. Flexible variant changes quorum predicates, not the agreement logic.
- WPaxos: fixed membership, full-state learners, variable-sized zones using the cross-phase proof in PROTOCOL_SPEC; GET is ordered as a command. Adaptive migration uses observed origin counts, not workload-generator knowledge. Use §IV-A first-access Phase 1 from an empty ownership assignment. Preserve Q1 history adoption when a cache miss occurs after restart or concurrent acquisition.
- All: shared durable WAL, no network application batching, common client response policy, process restart, local snapshots without compaction. Crash-recovery adaptations of papers that model crash-stop must undergo a persistent-state audit. No claim that these adaptations are formally proven.

## Supporting references

RIPE Atlas anchor mesh: https://atlas.ripe.net/docs/apis/rest-api-manual/anchors/anchor-measurements/ ; results: https://atlas.ripe.net/docs/apis/rest-api-manual/measurements/results-and-latest/ . NetEm: https://man7.org/linux/man-pages/man8/tc-netem.8.html . Porcupine checker: https://github.com/anishathalye/porcupine .
