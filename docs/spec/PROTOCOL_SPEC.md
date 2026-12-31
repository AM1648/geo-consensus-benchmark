# Protocol specification

## Shared semantics

PROT-001 [F] All replicas are voters unless the protocol defines a particular quorum role. Quorum votes counted once per distinct eligible node and correct term/ballot/instance. Local vote counts only after required durable transition. A transport receipt is not a consensus acknowledgment. Reject stale or inconsistent votes; revalidate asynchronous completions. No assumption of message arrival order or perfect delivery. Eventual progress assumes eventual synchrony, reachable required quorums, fair retransmission and adequate resources.

PROT-002 [F] Unique logical request ID separate from protocol instance IDs. Retried requests may enter more than one instance, but execute once; original result returned. The application conflict predicate is same key and at least one PUT. Duplicate IDs must be recognized as the same logical operation; conservatively order distinct instances of the same ID when necessary to preserve cached GET results and deduplication semantics. Validate this interaction under all generalized protocols; do not assume GET duplicates commute merely because both are reads. Different keys are independent; mismatched payload for same ID is invalid. Noop does not modify user data.

## Raft / Raft+GeoLM-style

RAFT-001 [F] Majority M=floor(N/2)+1: 11 of 21 or 13 of 25. Implement R1 elections with log freshness, term/vote durability, AppendEntries matching and conflict repair, current-term majority commitment, application in committed prefix order, heartbeat, restart/catch-up. Persist currentTerm, votedFor, log entries and truncations before dependent replies. Retain committed prefix; snapshot includes last included index/term plus KV and dedup state. No membership change. Never apply a merely accepted log entry. One command per application message, including one entry per replication RPC; allow asynchronous pipelining and heartbeat without entries.

RAFT-002 [F] GeoLM-style score: for node in region r, sum over other regions s of n_s * RTT(r,s)/2 divided by sum of n_s over s != r. Stable tie-break by node ID. On startup and after leader change choose lowest-score reachable eligible node; keep current leader when already preferred. Transfer only after target log is caught up and current term/leadership verified; stop admitting new proposals during bounded transfer, drain/reconcile in-flight replication, send a term-scoped TimeoutNow-equivalent trigger. Target must win normal election and obey voting/log freshness rules; no forced leader. Abort when target unavailable, term changes or transfer deadline expires; avoid repeated transfer storms. Exact timeout/cooldown and eligibility freshness [P/G], shared timer policy in infrastructure. Test partition and concurrent election. No GeoElect or leases.

### Fixed-membership Raft core audit (M1-010)

Figure 2 and §5 govern the fixed-membership transitions. Use the prefix proven by each AppendEntries, including the previous index for an empty heartbeat, as the cap on follower commit. Reset the election timer on current-term leader contact even when that prefix fails to match, or when granting a vote. Older messages and denied votes do not refresh it. The §6 removed-member rule is outside fixed membership. The audit uses the [R1 extended version (2014)](https://raft.github.io/raft.pdf), retrieved 2026-12-06, SHA-256 `5a5c679b6a7c88007faeff8c3eef19a77e9e5caa8bd7390922584fe8ecf0ce1f`.

| Input / source | Guard and state change | Durability and dependent outputs | Checks |
|---|---|---|---|
| Startup/replay, Fig. 2 | Rebuild term, vote and retained log in write order. Start as follower. Without a local snapshot, begin at genesis with no known commit. | Wait for replay before elections, replies or execution. A retained entry alone does not establish commitment. | `restartsFromDurableLogAndRebuildsCachedReadResult`, `doesNotVoteDifferentlyAfterRestart` |
| Election timer, Fig. 2 / §5.2 | Ignore obsolete timer generations. Follower/candidate increments term, becomes candidate and votes for self. | Sync term and self-vote before counting it or requesting votes. | `doesNotCampaignBeforeSelfVoteSync` |
| Higher-term request or reply, Fig. 2 / §5.1 | Step down, clear vote and discard previous leader/candidate tracking. Reprocess the triggering message under the new term. | Sync new term before dependent output. An old proposal may still commit. Its waiting client may retry. | `repairsConflictingSuffixAfterPartition`, `doesNotVoteDifferentlyAfterRestart` |
| RequestVote, Fig. 2 / §5.4.1 | Reject stale term, different existing vote or stale log. Compare last term first, then last index. Repeat grants to the same candidate. | Sync a newly granted vote before replying. | `doesNotVoteDifferentlyAfterRestart`, `rejectsCandidateWithOlderLog` |
| Vote reply, Fig. 2 / §5.2, §8 | Count distinct members only in the active candidacy and term. On majority become leader and initialize follower tracking. | Count self only after sync. Initial heartbeat establishes contact. Append a current-term no-op to establish knowledge of the committed prefix even during idle periods. | `duplicateVotesDoNotElectLeader`, `doesNotCommitEarlierTermByCountingReplicas` |
| Client proposal and heartbeat timer, Fig. 2 / §5.3 and §8 | Leader appends one GET or PUT per entry. A heartbeat retries unanswered replication and advertises only the known commit. | Sync the local entry before sending it or including it in the local match count. A transport receipt carries no agreement evidence. | `electsAndExecutesOnlyAfterDurableMajority` |
| AppendEntries, Fig. 2 / §5.3 | Reject older terms and missing/mismatched previous entries. Step down from candidacy for a same-term leader. Keep matching entries, replace only conflicting uncommitted suffixes, and cap commit at the prefix matched by this request. | An indexed replacement applies truncate-and-append as one durable record. A heartbeat never truncates. A duplicate succeeds against already-durable state. | `repairsConflictingSuffixAfterPartition`, `heartbeatCannotCommitAnUnmatchedSuffix` |
| Append reply and transport completion, Fig. 2 / §§5.3–5.4 | Correlate replies with the follower’s pending request ID and term. After a successful prefix probe, send up to the configured window of one-entry requests concurrently. A success proves the matching prefix and retires covered requests. A pending rejection clears speculation and resumes probing from the last proven match, or backs up a rejected initial probe. Stale and duplicate replies leave progress unchanged. Count a majority for direct commit only at a current-term entry. | Success replies certify the follower's durable prefix. Transport completion frees its send slot and can schedule unsent entries. Heartbeats retry the oldest pending request. | `pipelinesEntriesWithinTheWindowBeforeReceivingDurableReplies`, `doesNotCommitEarlierTermByCountingReplicas`, `discardsRejectionForAnEarlierTermWithTheSameRequestId`, `repairsConflictingSuffixAfterPartition` |
| Store/execution completions, Fig. 2 / §5.3 and §8 | One ordered durability fence at a time. Consecutive eligible log appends may share that fence. Later inputs wait within the intake bound. Apply the committed prefix in order with one outstanding execution and advance the applied index on completion. | Sync failure stops dependent work. Only a completed KV application can resolve a proposal successfully. Replicated dedup returns the original result. | `failedSyncCannotAcknowledgeAProposal`, `boundsIntakeWhileWaitingForStorage`, `restartsFromDurableLogAndRebuildsCachedReadResult` |

A follower with a short log returns its next index as a rejection hint. The leader
may skip absent positions while probing, and verifies the suggested prefix through
ordinary AppendEntries before counting it toward a commit.

Raft Figure 2 and §5.3 allow an ordered durable prefix to advance together. The leader groups
only adjacent deferred proposals in its current term. A follower groups adjacent deferred appends
from its current leader only when each previous index and term matches the entry immediately
before it in the group. The first append still uses normal suffix validation. Both paths stop at
the first incompatible input. Term, vote, timer and snapshot processing remain behind the fence.
WAL records use their existing format and replay order. The shared writer syncs each queued group
in group mode and each record in strict mode. Raft installs and exposes the prefix only after the
whole fence succeeds. A crash may leave a durable prefix with no dependent reply. A failed fence
fails closed. Replication continues to send one entry per RPC.

The node fallback window is 4 for configurations without an explicit setting. The T1 development
preset uses 16. The window is configurable from 1 to 64. Raft send lanes and completion
capacity scale with the window. Node configuration checks that intake and reserved peer calls
can accommodate the configured window. Controlled pilots delay only the initial election timeout
on fresh nonpreferred replicas and verify the resulting leader before workload. The vote,
quorum and steady-state timer rules remain those of Figure 2 and §5.2.

Term, vote and the indexed log (including suffix replacements) must be durable. Role, election and RPC generations, vote/match counts, waiters and timers are incarnation-local. Commit knowledge is recovered via current-term majority evidence or a leader's matched AppendEntries. Crash before sync can lose the write. Crash after sync and before a reply can leave the write present, so replay and duplicate delivery must tolerate it.

For M2 local snapshot integration, §7 / Fig. 12 supplies the frontier. Persist the applied index with the KV and dedup state at the same completed cut, as clarified by [Ongaro's Fig. 3.1 erratum](https://github.com/ongardie/dissertation/blob/0c10ea1b53d73bf6d163bdde8e4141a1cbd8f36a/README.md#chapter-3-basic-raft-algorithm) (retrieved 2026-12-06, README SHA-256 `4c15ed7597d2251e1c4c36c7e7510764bfe73ba65a2b07e28168c086fa259488`). Store the frontier's term and the WAL sequence at the cut. Replay all retained records to recover term, vote and log, and verify the snapshot index/term against the log. Initialize commit and application at the snapshot frontier and execute subsequent entries only when commitment is learned. Repair missing history through the matching AppendEntries probe from §5.3. The retained log supplies the entire history without the Fig. 13 RPC. Snapshot publication/restore tests, production storage and wire adapters, and client forwarding remain in M2/M3.

| Snapshot input / source | Guard and state change | Durability and dependent outputs | Checks |
|---|---|---|---|
| Capture, §7 / Fig. 12 and Fig. 3.1 erratum | Wait for the current ordered application to complete. Select `lastApplied`, its entry term, and the number of installed WAL records on the event loop. Pause new application until the execution worker has serialized that state. | Publish the immutable KV and deduplication cut with the versioned index/term and WAL sequence. Resolve the request after file and directory sync. A concurrent later WAL append can be outside the cut. | `snapshotsAnAppliedCutAndReplaysLaterEntries` |
| Restore, §7 and Fig. 2 | Load the snapshot before intake. Reconstruct the log through its WAL sequence and confirm the index and term exist there. Set commit and applied indexes to that cut, then replay all later term, vote and log updates, rejecting any replacement of the applied prefix. | Enable participation only after full replay. Relearn later commitment by native AppendEntries or a current-term durable majority. Retain all entries for AppendEntries catch-up. | `rejectsAWalThatDisagreesWithTheSnapshotFrontier`, `publishesASnapshotOnShutdownAndRebuildsLaterStateFromTheWal` |

For M3 forwarding, a replica uses its latest current-term AppendEntries sender as a routing hint and clears the hint when it campaigns or learns of a higher term. The proxy makes one peer RPC within the original attempt deadline, capped at two seconds. The receiving peer submits locally only while leader. Proposal success still requires durable commitment and application. The original request ID survives forwarding and retry. A missing hint or leadership rejection before proposal returns retryable `ABORTED`. Leadership loss after proposal returns `UNAVAILABLE` with an indeterminate outcome. Transport failures and deadlines can also leave the outcome indeterminate.

### GeoLM transfer source audit (M4-001)

The geographic preference comes from RAFT-002. The transfer mechanism comes from
[Ongaro's Stanford dissertation, August 2014, §3.10](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf),
retrieved 2026-12-23, SHA-256 `c9b8a8141b3f3adb1e7299c3edb0f6c344b8519d25c440ae7187b3e0f6d9d0b6`.
R1 Fig. 2 and §5 still govern the election and log. The pinned dissertation errata used
in the Raft audit introduce no correction to §3.10. The Fig. 3.1 snapshot frontier
correction still applies. The fixed-membership implementation uses neither quorum
leases nor the membership-change RequestVote suppression rule.

| Transition | Guard and durability |
|---|---|
| Select and drain | An elected leader with a committed current-term entry considers a better-ranked peer with fresh, correlated, successful current-term AppendEntries evidence. Stop new proposals before capturing the final local log position. The event loop handles this after any pending WAL fence. In-flight replication and committed application continue. |
| Trigger | Wait for the selected peer to acknowledge the entire final prefix under the current leadership, including any previously accepted but uncommitted entries. Send a term- and log-scoped TimeoutNow. An RPC receipt only establishes transport delivery. |
| Receive | Only the intended receiver of the directed RPC acts, as a follower in the exact term with that sender as its known leader and the indicated durable log position. Ignore stale, future, mismatched and duplicate triggers. Enter the ordinary election path, which syncs the next term and self-vote before sending any RequestVote. A normal majority and the usual log comparison still decide leadership. |
| Abort or recover | Continue normal heartbeats during a transfer. End the pause when reachability expires, the deadline passes, or a higher term causes step-down. A delayed trigger after a local abort can at most initiate a normal election if its receiver still accepts the scope. Replicas restart as followers with term, vote and log from the existing WAL. Transfer state, eligibility, timing and telemetry are volatile. |

The development policy uses the shared Raft timers. Recheck at heartbeat intervals, allow
one minimum election timeout for a transfer and for AppendEntries freshness, and wait a maximum
election timeout after election or abort before attempting another transfer. Freeze these choices
after pilot validation in M7. The timeout bounds the admission pause under normal event-loop
and storage progress. It does not impose a new guarantee during a stalled durability fence.

## Multi-Paxos / Flexible Multi-Paxos

PAX-001 [F] R2 fixed-membership stable leader; unique ordered ballots (counter,node ID), durable promise before Phase 1 response, durable accepted ballot/value per slot before Phase 2 acknowledgment. Phase 1 retrieves accepted values; adopt highest accepted ballot per slot, fill required gaps with safe noops. Stable leader pipelines Phase 2; learn decisions, execute only contiguous decided slot prefix, recover/repair holes. Persist ballot generation and adopted metadata as required; never overwrite a decided value. Snapshot safe executed prefix, retained acceptor history and dedup state. Failure detector proposes higher ballots, not authority to bypass Phase 1.

PAX-002 [F] Majority Multi-Paxos Q1=Q2=M. Flexible Multi-Paxos Q2=8, Q1=N−7: for 21 nodes 14/8; 25 nodes 18/8. Any Phase 1 quorum intersects any Phase 2 quorum since Q1+Q2=N+1. Phase 1 tolerates up to seven unavailable replicas by count; stable Phase 2 up to N−8 if the valid leader is reachable. These are quorum availability bounds, not end-to-end availability guarantees. No same-ballot conflicting proposals even when Phase 2 quorums are disjoint. For small simulation configurations use explicitly validated Q1+Q2>N, not the production Q2=8.

### Multi-Paxos transition and durability audit (M5-001)

Sources retrieved 2026-12-23. [R2, ACM Computing Surveys 47(3), Article 42](https://paxos.systems/static/PaxosMMCAltinbukenVanRenesse.pdf),
SHA-256 `d71574471b98a642c96ac4601e2d6092e2795f9c4b15b3706d4893d8277eb140`,
§§2, 3.2–3.5 and 4.1, Figures 1 and 4–7.
[R3, OPODIS 2016, Article 25](https://drops.dagstuhl.de/storage/00lipics/lipics-vol070-opodis2016/LIPIcs.OPODIS.2016.25/LIPIcs.OPODIS.2016.25.pdf),
SHA-256 `546c308aaf585e30a22e7998207e52659a0c01a5f1cd16f47d113d7a1c43eacc`,
§§2–4.2 and 5, especially Figure 2b. R3 refines the quorum-intersection requirement of R2.
This project uses the cross-phase intersection construction and preserves the R2 ballot-equality
guard at acceptors. One ballot owner assigns one value per slot even when Phase 2 quorums may
be disjoint. R2 §4.1 permits retaining only the highest accepted value per slot in memory.

| Input / source | Guard, transition and durable evidence | Regression |
|---|---|---|
| Startup and campaign, R2 §§3.2–3.5 | Recover promise, accepted values and learned decisions before serving. Choose a ballot strictly above both the recovered promise and any observed higher ballot. Persist the local promise before sending Phase 1, so a restart never reuses a campaign ballot. Timers and leader hints confer no voting authority. | Promise crash and higher-ballot tests |
| Prepare and Phase 1 pages, R2 Fig. 4 and scout in §3.3 | Only the ballot owner requests a promise. Persist a strictly higher promise before replying. For an equal ballot, return one accepted value after the supplied slot cursor, or an end marker. Count one acceptor only after its ordered stream reaches the end. Lower ballots receive the durable current promise. While a candidate gathers pages, lower-ballot accepts are fenced at the promising acceptor and the candidate issues no accepts for its own ballot. Ignore stale ballots and cursor mismatches. | Incomplete Phase 1, replay and reordered reply tests |
| Complete Phase 1, R2 Fig. 7; R3 §4.2 | Count distinct members toward Q1. Adopt the highest accepted ballot per undecided slot and use no-ops only for gaps with no accepted value in the collected evidence. Omit the locally durable contiguous decided prefix from requests. Hold a bounded window of immutable Phase 2 proposals, with increasing slots for new commands. | Highest accepted value, gap and quorum-boundary tests |
| Accept and Accepted, R2 Figs. 4 and 6; R3 Fig. 2b | Accept only from the ballot owner at the durable promised ballot. Persist ballot, slot and value before acknowledging, or acknowledge an identical durable duplicate. Reject conflicts with accepted values at the same ballot or learned decisions at any ballot. Count replies only for the active proposal and distinct members. Q2 supplies the decision evidence. | Failed accept sync, duplicate reply and disjoint quorum tests |
| Decision, resend and application, R2 Figs. 1 and 6 | Retain the deciding ballot and Q2 member evidence with the slot/value. Persist the decision before advertising or answering a missing-slot request. Apply only the next decided slot through the shared KV and deduplication state machine. Return the result after application. Retry Phase 1, Phase 2 and missing decisions under the active ballot or with a fresh campaign after timeout. | Chosen-but-unannounced recovery, ordered execution and dedup tests |
| Preemption and async completion, R2 §§3.3–3.5 | Higher ballots deactivate the proposer. Previously assigned client requests can have unknown outcomes. Complete each disk fence before processing later consensus inputs. Fail closed on WAL errors. Transport receipts only free send capacity. | Concurrent campaigns, stale completion and crash tests |
| Local snapshot and replay, R2 Fig. 1 and §4 | Capture the executed contiguous slot, the exact WAL sequence and the KV/dedup state at that cut. Retain the acceptor WAL. Verify the snapshot prefix against the WAL at its sequence and recover later promises, acceptances and decisions. Learn missing decisions by requesting their native per-slot evidence. | Snapshot/replay and real-process restart tests |

Page and missing-decision requests carry slot positions and transfer one value at a time.
Ballots, acceptances and decisions are durable. Phase 1 page cursors, Phase 2 acknowledgment
sets, timers and client waiters last only for the process incarnation. The client intake
permit lasts until the request resolves. The proposal and learner windows extend from
the applied prefix, so later decisions do not reclaim space while a gap blocks execution.
Learners fetch deferred decisions through the existing native repair path. The leader uses the
shared topology timer policy for heartbeat and randomized campaign timing.
In controlled benchmark setup, nonpreferred replicas answer Prepare and Accept normally
and wait for the workload barrier before initiating a campaign. The preferred replica
must obtain Phase 1 normally. After barrier release all replicas use their ordinary timers.

Before raising a ballot on timeout, a replica checks advisory support from a Phase 1
quorum. Nodes with current leader contact withhold support. Probe replies are volatile
and scoped to the current probe. The successful proposer still syncs its own promise
and completes the entire durable Phase 1 scan under a fresh ballot. The advisory
check leaves quorum sizes and accepted-value adoption unchanged.

## WPaxos

WP-001 [F] Each key has a separate Paxos instance stream and ownership ballot, not a separate JVM. All replicas store KV data and learn decisions. No static shard placement or workload locality hints. Use R6 §III–IV and §V-A, fixed membership. An owner can pipeline operations under its ballot; acquisition by a new leader requires valid Phase 1, adoption of previously accepted values, and gap recovery before ordered execution. An ownership hint is not authority to write.

WP-002 [F/G] Proposed explicit generalization of R6 grid quorums to unequal region sizes: Z regions, region i size n_i (odd), f_i=(n_i−1)/2, m_i=f_i+1. Q1: any Z−1 distinct regions, at least m_i voters in each. Q2: any two distinct regions, at least n_i−f_i=m_i voters in each. Phase 2 owner prefers its region and lowest-RTT available other region; if the preferred pair unavailable, select another legal pair; never reduce thresholds. Q1 may use any eligible regions. Send Phase 2 to enough eligible peers for alternate pairs, without requiring full-cluster acceptance. All committed values delivered to all learners. For every Q1/Q2 pair at least one region overlaps (Z−1+2>Z); in it m_i+m_i>n_i guarantees a common voter. If one entire region fails, Z−1 regions remain, enough for Q1 and at least two for Q2 because Z>=3. Each surviving region can also lose up to f_i nodes without invalidating those local thresholds. This is a set-theoretic quorum guarantee, not a full implementation proof.

| Topology | Q1 minimum voters | Q2 minimum voters | Local thresholds |
|---|---:|---:|---|
| T1 | 12 | 6 | 3,3,3,3,3 |
| T2 | 12 | 4 | 2,2,2,2,2,2,2 |
| T3 | 8 | 8 | 4,4,4 |
| T4 | 11–13 | 4–8 | 2,2,3,4,4 |

For T4 Q1 excludes one region from total 15 local-majority votes; Q2 depends on the selected pair. Validate programmatically all region subsets, within-region intersection and each single-region outage. Verify compatibility with R6 recovery and owner changes before benchmark admission. This unequal-zone construction is project-derived, not quoted from R6.

WP-003 [F] Adaptive stealing: current owner observes origin region counts of requests it handles, chooses the highest-demand remote region when preferred, and asks a deterministic node in that region to initiate Phase 1; occasional remote requests are forwarded. No direct reassignment without quorum. Failure-driven takeover cannot depend on owner cooperation. Observe up to 64 distinct requests per key over 15 seconds, require at least eight, and use a 30-second transfer cooldown. Count logical IDs, not retry attempts, for popularity. Record transfer attempts/completions, reasons, owner region and local ownership hits.

WP-004 [F] Every key has a deterministic initial value and starts without assigned ownership. On a request without a usable owner hint, the receiving replica may acquire the key through native Phase 1. The absence of a hint supplies no evidence about earlier ballots or decisions. A failed forward can trigger the same acquisition path. Replay durable state before participation, and keep learner catch-up active after startup.

After an unavailable or timed-out forward, a local fallback rejection cannot
establish non-execution. Preserve uncertainty for the client and checker. A
successful fallback returns the result for the original request ID. A definite
forward rejection allows classification from the fallback alone.

A first campaign with no observed ballot solicits a legal preferred Phase 1 quorum, with voters
rotated across keys. The EXISTING policy widens at the first heartbeat check after
the maximum election interval from campaign start. The EARLY_EXPANSION diagnostic
uses three heartbeats for this preferred path only. Failed forwards, adaptive moves and
subsequent ballots retain their original behavior. Widening keeps the ballot, complete
votes, scan cursors and adopted values. Campaign expiry and backoff remain independent.
Report first-access acquisitions, adaptive transfers, failed-forward failovers and history recovery separately.
First-access telemetry indicates no prior command history seen at acquisition, rather than a
globally unique ownership claim. Learners scan bounded windows of peer decision
inventories, request only missing slots, and advance across positions backed by durable decisions.
Fetched values retain their original Phase 2 certificate and use the same per-key apply path.
Inventory replies have their own bounded admission so incoming probes cannot displace them.
History inventory and durable reads can run while a WAL write is outstanding, and decisions
from the current history peer share WAL turns with ordinary work.
After replay, one peer scan starts near the local journal length to check recent
decisions. The following scan resumes prefix verification because the replay count
can include later decisions while earlier peer positions remain missing.


### WPaxos transition and durability audit (M6-001)

[R6, arXiv v4 dated 2019-04-03](https://arxiv.org/pdf/1703.08905v4), retrieved
2026-12-24, SHA-256 `09c19e153489066e7377fae830a2bd5875044788e9c5540db9c19a46cb8b804a`.
Use §III-A's cross-phase proof and the project thresholds in WP-002. In a shared zone,
two local majorities intersect even when its size differs from the other zones. The
proof uses each intersecting zone's own threshold. Surviving zones retain complete
quorum choices after any one-region loss. If a Phase 2 pair fails, the same owner
may retry the same ballot, slot and value in another legal pair.

R6 §§5.2 and 6.8 permit replication through additional zones. The diagnostic
EXISTING control retains the original per-key retry threshold and heartbeat
retransmissions. The standard EARLY_FALLBACK widens each pending slot
on the first retry tick at least three heartbeats after its initial send, a project
policy. IMMEDIATE_BROADCAST starts with all peers. Skip voters on retries, retire
pending slots on decision or preemption and retain the same WP-002 certificates.

Algorithm 2 shows the highest slot in the reduced Phase 1 reply. A slot number alone
cannot justify recovery. Follow §IV-B's accompanying recovery rule and R2 §3.3 for
the highest previously accepted ballot and value per slot. Likewise, Algorithm 4's
ballot advancement implies that a newly accepting replica must make both its promise
and acceptance durable before the reply. A replica that never participated in Phase 1
may accept a higher-ballot proposal because completing Phase 1 is the owner's obligation.

| Transition / source | Guard, recovery and durability |
|---|---|
| First access or later campaign, §III-B and §IV-A | Choose a fresh ballot per key above the recovered promise and observed ballots. Persist the local promise before soliciting votes. Fresh and returning replicas follow the same Q1 and recovery rules even when their routing cache is empty. |
| Prepare and response, Algorithm 2 and §IV-B | Accept the ballot only from its nominated sender. Fence lower accepts by syncing the higher promise. Report the highest accepted value and ballot per slot, in cursor order, with an explicit end. Count a member toward Q1 only when its matching scan finishes. |
| Activate and accept, Algorithms 3–4 | Count complete streams from local majorities in Z−1 regions. Preserve known decisions, adopt the highest accepted ballot per remaining slot, and fill provably empty gaps. One owner assigns one value per ballot and slot. The acceptor records the promise and value before acknowledging, or returns current evidence to a stale sender. |
| Decide and learn, Algorithm 5 | Match replies to the active key, ballot and slot. Decide after distinct local-majority votes in two legal regions. Keep the deciding ballot and voters with each durable decision and replay them to learners. Apply contiguous decisions per key and reply only after shared KV execution. |
| Timeout, preemption and stealing, §III-B, §IV-C and §V-A | An observed higher ballot retires that key's proposer and can leave assigned requests indeterminate. Gossip, a transfer request and timeout carry no voting authority. The new owner must win Phase 1. Use distinct logical IDs from the receiving proxy's region for bounded demand observations. |
| Restart, snapshot and catch-up, §IV | Replay promises, acceptances and chosen slots before participation. Never resume the prior process's active ballot. Capture KV and dedup state with the executed prefix for each key at the WAL cut. Retain the WAL and recover missing decisions with native per-key certificates. |

Use independent per-key logs in one process. Keep the key and slot with every protocol
transition. A storage outage fails closed. Transport delivery alone supplies no vote.

## Mandatory protocol audit before implementing each module

AUD-001 [G] Produce a transition table linking every incoming message/timer/storage completion to source figure/line, guard, old/new state, required durable writes, dependent outputs and tests. Include duplicate/out-of-order delivery, crash before/after durable completion, higher ballot, retransmission and restart. Identify which state is reconstructible versus must be durable. Define snapshot serialization, recovery frontier and missing-record requests with protocol-native evidence. No generic snapshot overwrite, generic catch-up vote, or fabricated quorum certificate. Source-specific algorithms remain normative; this document specifies choices and gates, not all transitions. Until this audit is complete, the corresponding protocol is not implementation-ready.

AUD-002 [F] Keep this audit focused on safety-relevant behavior. Record the required transition/durability evidence within the relevant protocol section or a concise linked note when necessary; use source references and test identifiers instead of duplicating paper pseudocode or code. Complete the applicable audit before implementing the corresponding protocol logic; unrelated infrastructure work need not wait for audits of later protocols. See [DEVELOPMENT.md](../DEVELOPMENT.md).
