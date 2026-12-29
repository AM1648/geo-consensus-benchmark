# Infrastructure specification

## Transport and execution

NET-001 [F] gRPC with persistent HTTP/2 channels for peer pairs and client-to-local-replica paths. Unary application messages (one protocol message per RPC); no application batching, no gRPC automatic retries or hedging. Explicit application retransmissions counted. Each node sends to self as local effect, not WAN RPC. Transport handlers post typed events; successful transport completion does not imply durable agreement. Use bounded asynchronous queues and flow control; reject or retry according to documented policy, never silently drop. Record outbound request and response protobuf payload lengths plus 5-byte gRPC message prefix per actual message, split peer/client and WAN/intra-region. Do not equate this with TCP bytes or count empty transport acknowledgments as consensus messages. No TLS in experiment environment.

The shared transport exposes the versioned KV service and binds protocol-owned unary peer methods. Peer application replies use their own sends. Consensus delivery RPCs return an intake receipt. The Raft forwarding RPC returns the operation result and accounts for both directions as peer traffic. The node caps concurrent command RPCs separately within the total inbound limit so requests awaiting commitment leave capacity for consensus delivery. Call and message limits reject excess work with `RESOURCE_EXHAUSTED`. Accounting records serialized messages at gRPC's outbound callback and reports pre-serialization request failures separately.

## Durable storage

STORE-001 [F] Bind-mounted persistent directory per node, on same SSD/NVMe and filesystem; WAL, snapshots, metadata. No overlay or tmpfs for persistent data. Fresh directories per independent run, preserved across restart. Shared append-only WAL, strict mode and primary opportunistic group commit. Single writer drains currently queued records without intentional wait; append complete records then synchronize once; only after successful sync post completion for records in group. Strict mode synchronizes each durability-dependent operation separately. Failure to sync must fail closed; never acknowledge dependent consensus state. Record queue depth, sync duration, bytes, group size. No network batching.

STORE-002 [C/G] Suggested WAL format: versioned header, length, record type, monotonically increasing sequence number, payload and checksum. Define bounds, corruption detection and replay idempotency; incomplete terminal record can be discarded, corruption within validated prefix fails startup. Handle asynchronous write ordering, truncation records, term/ballot and instance ID persistence. Use file force/fsync and directory synchronization for newly created/replaced files as required. Simulated storage tests lose unsynchronized records; real SIGKILL does not emulate power loss.

WAL v1 uses big-endian fields, a 16 MiB payload limit, a checked length, contiguous sequence numbers, and CRC32C over each record header and payload. On open, the writer validates and syncs the complete prefix before exposing replay. A complete record can survive a process crash before its caller receives a completion. Protocol recovery owns how to apply the replayed records.

STORE-003 [F] Local snapshots required; primary log compaction not required. Snapshot creation outside measurement; immutable consistent cut of applied commands, KV/dedup results and protocol-native execution frontier, with WAL position and metadata. Atomic publish after snapshot fsync and directory sync; retain WAL and recover any remaining protocol metadata and unapplied commands without double applying. Never treat snapshot as agreement evidence. Restart loads durable state then protocol-native catch-up from peers, with WAL/record transfer utilities shared. No periodic snapshots during measurement; test snapshot restore and missing history transfer separately. Protocol-specific cut and replay rules are audit gates.

Snapshot v1 stores the WAL sequence at the cut, up to 16 MiB of opaque protocol metadata containing the execution frontier, and the canonical KV and deduplication state. Publication syncs a same-directory temporary file, atomically replaces the target, and syncs the directory before reporting success. Restore verifies the full CRC32C before decoding. The protocol selects the safe cut and determines which retained WAL records must be replayed.

## Deployment and resource profile

DEP-001 [F] One Linux physical host, Docker Compose, user-defined bridge, static node IPs, NET_ADMIN on node containers only; one node JVM per container and one Java client per region. Common versioned image, fixed Java 21 JVM, heap and GC. Same per-replica CPU/memory limits across all protocols and topologies; separate client profile. Avoid swapping; reserve host CPU/RAM for networking/orchestration. Record image digest, build commit, kernel, tc version, Docker/Compose versions, CPU/memory, filesystem, disk, JVM parameters and clocks. Monitor shared SSD contention and CPU throttling. Use single active benchmark run per host.

DEP-002 [P] Inspect host and size limits against largest topology (25 replicas, also verify seven clients). 70/15/15 resource split for replicas/clients/host is planning guidance only. Freeze absolute node and client limits, heap, GC, thread counts, queue limits and disk headroom before pilots. If host cannot support required topology without unintended infrastructure bottleneck, stop and document; do not lower replica count silently.

## WAN measurements and emulation

WAN-001 [F/G] Primary profile uses real-world RTT, jitter and packet loss, with documented estimates where missing. Public Internet anchor-to-anchor measurements from RIPE Atlas preferred. Freeze a 30-day UTC window, source/target anchor IDs, IPv4/IPv6 family, source selection, region mapping, raw observations/hash and sample counts. Select stable data-center anchors across seven candidate regions; freeze T1–T4 mapping before calibration. Prefer measurements in both directions, combine directions under the symmetric model and disclose directional discrepancies. Exclude missing measurement records from transmitted packet denominator; timeout probe responses count as loss. Document sample sufficiency and outage filtering (no silently removing valid slow observations). Retain per-link successful RTT median, standard deviation, transmitted/replied counts and round-trip loss. Use cited published RTT if Atlas RTT unavailable; no invented RTT. Label each parameter measured, derived or estimated. The [November 2026 Atlas manifest](../../configurations/network/wan-atlas-2026-11.json) covers all 21 inter-region pairs in both directions. The largest directional median difference was 1.26 ms. The raw hashes refer to the uncompressed API responses. The selection and download command are recorded below.

```sh
python3 -m orchestrator.atlas configurations/network/atlas-anchors.json results/atlas-raw results/atlas-summary.json
```

WAN-002 [F] Symmetric independent one-way model: delay=median RTT/2, jitter standard deviation=RTT stddev/sqrt(2), loss probability=1−sqrt(1−round-trip loss probability). Normal delay distribution; independent random loss, no correlation and no bandwidth emulation. Allow natural packet reordering from NetEm delay and jitter. Do not configure an explicit reorder probability or other artificial reordering. These are assumptions, not measurements of one-way paths. Fallback estimates: intra-region RTT 1 ms, RTT SD 0.1 ms, round-trip loss 0.01%; inter-region RTT from documented source, SD=max(1 ms, 0.02*RTT), round-trip loss 0.10%. A measured zero is allowed with sample count, not substituted for missing data. Deterministic lossless network only for debugging; no mandatory separate sensitivity matrix. Keep client-to-local-node traffic unshaped (both directions); node-to-node intra-region traffic shaped. All protocol traffic follows same profile.

WAN-003 [F/G] Egress shaping per destination peer IP using tc (HTB root, per-peer class, netem leaf, u32 filters). Provision HTB ceilings/rates above actual possible link throughput or use validated equivalent classful classifier so no unintended bandwidth cap. Use the default NetEm delay queue without FIFO enforcement or a NetEm rate scheduler. Set queue capacity to cover bandwidth-delay product and bursts; monitor drops beyond configured loss. Reapply on container restart before participation, record impairment seeds where supported, generated script hash and effective qdisc configuration. Include the shaping profile in the run identity so results remain attributable to their configuration. No claims of identical packet-loss realizations across protocols: packet schedules differ. Bidirectional regional partitions block inter-region peer traffic, not intra-region or local client traffic. Restore the exact previous configuration on heal. Apply and verify network before protocol readiness so leadership formation sees the intended network. Clean up after run.

The v2 shaping profile provisions 1 MiB HTB burst and ceiling burst allowances per peer class.
The T2 pilot recorded 1,527 HTB overlimit events with the default buckets. Qualification of
the new bucket sizes uses the post-workload HTB counters under production pilot load.

WAN-004 [F/P] Qualify each host and network configuration initially and after material changes. Run all ordered peer pairs and comprehensive statistical RTT, jitter and loss checks on representative links. Reuse passing qualification evidence keyed by host boot, kernel and networking tool versions, manifest, topology, subnet and shaping settings. Retain the qualification path and hash with each run. Record packet reordering as an observation of the probes.

Check for matching host and profile qualification before starting replicas.
Verify container tooling and live qdiscs during preflight. A missing or
incompatible qualification stops execution with a recoverable prerequisite
status and leaves the infrastructure retry budget intact. Resume with matching
qualification evidence under the same results root.

Before workload, inspect each replica's qdiscs, HTB classes and peer filters in bounded
concurrent batches. Compare the installed settings with the intended layout and
matching qualification. Check every directed regional pair and representative
intra-region paths with coverage of every replica. Send three connectivity probes
per checked path and require at least one valid reply. These probes are not RTT,
jitter or loss qualification. If a path fails, retain both samples and send six
targeted connectivity probes with the same reply floor. Continue only when every
failed path responds and both endpoint configurations still match the initial
verified rules. A persistent failure or shaping mismatch blocks workload. Use
comprehensive verification when needed. Record configuration, connectivity and
conditional diagnosis durations separately.

Full qualification retains its all-pair 20-packet connectivity and RTT gate,
eligible 320-packet RTT confirmations and long statistical RTT, jitter and loss
probes. Algorithm, workload, offered load and workload seed do not enter the
qualification identity. After fault healing, retain the prior short RTT checks on
affected paths, verify restored rules and confirm eligible RTT misses after client drain.

## Timers and orchestration

TIME-001 [F] Use topology-aware timers and seeded election jitter. Derive comparable timers from the same measured WAN profile and apply protocol-specific transfer and recovery rules in PROTOCOL_SPEC. Use monotonic time and verify the host clock origin used for cross-process timestamps.

The runner derives the frozen topology-aware timers from the maximum configured RTT plus four
RTT standard deviations, with a 60 ms floor. Heartbeat is half that budget, election jitter spans
five to nine budgets, and peer RPC timeout is two budgets plus 100 ms. The Compose runner brackets JVM clocks against host
monotonic samples. It releases a shared start epoch after every client has initialized.
The host and each scheduled client use the narrowest of five monotonic brackets around a wall
clock sample and require a width of at most 1 ms. The artifacts retain the selected host bracket
and each client's sample and width. The history checker requires projected client epochs to
agree with the host mapping within 5 ms.

ORCH-001 [F] Python CLI: validate, calibrate, run, run-suite, resume, check, report. Lifecycle: validate configs/quorums; create directories/network; start nodes with shaping; verify preflight and genesis/leadership readiness; start clients at shared epoch; warmup; measurement and faults; stop new arrivals; drain; collect artifacts; configured correctness check; cleanup. Immutable run/attempt IDs; resumable plan, atomic status transitions and artifact writes. Infrastructure failures retried by explicit attempt policy, retained as evidence. Protocol safety failure quarantines protocol, does not get discarded or rerun into a pass. Log collection outside measurement where possible, record overhead.
