# Workload and client specification

WORK-001 [F] GET(key), PUT(key,value), a configured prefix of deterministic string keys (1,000 in the primary baseline) and exact 1,024-byte values. Deterministic preinitialized genesis on every replica, identical state hash, empty consensus history and dedup table (WPaxos acquires ownership on access). All keys initially exist. Use deterministic value generator including unique write identifier embedded in the payload, not extra bytes. Initial value IDs disjoint from write IDs. No initialization PUT traffic measured. No cross-key transactions or local-read shortcut.

WORK-002 [F] Key home regions are workload-only labels, not storage partitions or protocol hints. Partition key IDs into equal-sized pools (sizes differ by at most one; stable allocation of remainder). At arrival choose target pool: global selects region uniformly; 80% or 95% selects own region with that probability, otherwise uniformly among other regions. Within selected pool choose uniform or Zipf rank with a configured exponent (0.70 in the revised baseline); fixed ranks shared by clients. Global Zipf is a mixture of regional Zipf distributions, not one global Zipf. Equal region weights make global uniform pool-weighted; tiny differences from exactly uniform over all keys when pool sizes differ are documented. Static locality within run; no migration experiments. GET/PUT probabilities 90/10, 50/50, 10/90. Equal offered load per region lambda_global/R independent of replica count. Separate seeded streams for arrivals, keys, op mix, values and initial proxy permutation; deterministic plans shared across protocols. Generate identical scheduled workload for paired runs at same rate and configuration.

CLIENT-001 [F] One Java async client process per region. Independent seeded Poisson scheduling (exponential interarrival), scheduled arrival timestamps independent of responses. Bound outstanding logical requests; scheduler must not block on capacity; record every scheduled request, including client rejection. No hidden queue converting open loop to closed loop. Record actual send time, scheduler lag, queue capacity, logical outcome and attempts. Outstanding cap fixed across protocols and sized by pilot so not constraining healthy runs. Latency from scheduled arrival to successful final response, includes queueing/backoff/proxy hops. For correctness, invocation at actual first submission (not scheduled but unsent). Offered failures include client capacity rejection; differentiate generator infrastructure failures from protocol overload.

CLIENT-002 [F] Seeded round-robin new requests across local healthy nodes (protocol-independent reachability detection, not leader/owner knowledge); persistent channels to every local replica. Retry original if reachable, otherwise another local node. Never fail over to remote region. Clients remain active even if all local replicas fail; continue scheduling, record failures/timeouts and reconnect after restart. Raft and Multi-Paxos variants forward through a proxy to the leader. WPaxos routes by its native owner and steal policy. All internal traffic counted. Responses returned via proxy.

CLIENT-003 [F] Stable (clientId, sequenceNumber) per logical operation, including retries; IDs never reused across restart within run. Attempt timeout 2 s, 4 attempts total, backoff 100/200/400 ms, no backoff jitter, hard logical deadline 9 s from scheduled arrival. Clip attempt timeout to remaining budget; no attempts after deadline. Retry transport failures, timeouts and explicit retryable errors; invalid requests fail immediately. Distinguish definitely not executed from possibly committed; cancellation does not roll back consensus. One logical success at most; late responses recorded separately. Max client drain 10 s after stopping arrivals. Protocol work can still be outstanding after client deadline; capture it for safety/indeterminate checking.

Standalone, fault-free open-loop diagnostics may select `diagnosticRetryPolicy`.
A uses CLIENT-003. B and C allow two attempts with 100 ms and 500 ms backoff
respectively. D allows one attempt. Only the retry count and delays vary.
Record the effective settings with the run and each client. Calibration and
campaigns reject these overrides.

KV-001 [F] Replicated state-machine deduplication retains full logical request ID, command identity and original result for the run, including GETs. Same ID/different command invalid. Cache cannot replace first consensus submission or authorize a stale local read. Apply logical effect once; duplicate consensus instances must return original result, and ordering interaction must be tested. Dedup state included in snapshots/replay. Monitor memory; no eviction without a separately validated safety policy. A simple largest-sequence cache is insufficient with concurrent outstanding requests.

KV-002 [F] Reply success only after durable protocol commitment and safe execution, or safe retrieval of the same previously executed result. GET returns actual observed value; PUT returns OK. No requirement that all replicas execute before response. Failures never treated as successful latency samples.

The regional CLI uses connection readiness to prefer reachable local replicas and continues making
bounded attempts when every local channel is disconnected. It derives request and write identities
from the region, client incarnation and arrival sequence. A resumed client uses the next incarnation
in the same run artifact directory. ZIPF uses the discrete rank weights within each region's pool.

The raw client directory contains the config, clock sample and epoch in `run.properties`,
`operations.csv`, `attempts.csv` and `traffic.csv`. Nanosecond timestamps are relative to the
configured start. One operations row covers each scheduled arrival, including capacity rejection.
Attempt rows record both submission and completion and flag completions observed after the logical
deadline. An indeterminate operation's terminal timestamp is the client's local cutoff. It remains
pending for correctness analysis. Traffic rows record outbound application frame sizes. A bounded
writer queue keeps file I/O off the scheduler. Losing evidence through queue overflow or file I/O
fails the client process.

Optional open-loop diagnostic `workload.rampUpSeconds` sets a linear rise from
zero to the target regional rate within warm-up. It uses a nonhomogeneous
Poisson process with the same seeded operation draws. The rate stays at target
for the rest of warm-up and measurement. Explicit zero selects constant load.
New production-topology no-fault open-loop runs default to 40 seconds of linear
ramp and 50 seconds at full rate before the 60-second measurement. Open-loop
calibration and primary performance require these settings. Retained effective
configurations keep their recorded timeline and any absent ramp stays absent. Warm-up requests
can remain outstanding at the boundary. Their arrivals, outcomes and latency
stay attributed to warm-up, and backlog samples include outstanding work.

Closed-loop calibration starts with one concurrent logical operation per region.
It adds one permit at a time during the first 20 seconds, staggered by region, and
holds target concurrency for the next 40 seconds. Completions continue to refill
available permits throughout the run. Target concurrency one uses a single
permit throughout. Closed-loop schedules do not use an offered-arrival rate.
Record the timing and permit ramp in effective identity and evidence. Use the
existing drain and phase accounting for both schedules.

## Calibration

CAL-001 [F] For each required (protocol, topology, configured keyspace, mix, popularity including Zipf exponent, locality) run closed-loop per-region concurrency sweep 8,16,32,64,128,256,512,1024; 60 s closed-loop warm-up and 30 s exploratory measurement per step, plateau when two successive increases improve throughput by less than 5%; 60 s confirmation. Reaching cap without plateau gives lower bound, not proven saturation. Use identical resource profile; fresh state for each independent run. Capture achieved throughput and saturation limitations.

Select the largest healthy, sustainable measured throughput. If confirmation
fails, try the next best healthy measurement at a lower concurrency. Probe
unused lower levels from 1, 2 and 4 if needed. A passing closed-loop
confirmation supplies the starting throughput estimate.

Consecutive zero-throughput steps count as a lack of improvement. If eight per region already
shows overload or the first two increases reveal a plateau, also test one, two and four per region.
Confirm for 60 seconds at the concurrency with the highest measured completion throughput. Break ties in favor
of lower concurrency.

CAL-002 [F] Open-loop validation of estimated capacity for 60 s: at least 99% successes among actual scheduled logical arrivals, zero client-capacity rejections, scheduler p99 delay <=5 ms, no sustained backlog growth. The backlog slope limit is 0.05 outstanding requests/s. Start at half the healthy closed-loop estimate. Multiply the last passing rate by 1.5 until a limiting trial, or halve before the first pass after unsustainable or generator-limited outcomes. Once bracketed, bisect until the gap is within 10% of the passing rate or there is no distinct integer rate. Honor the configured rate limits and one search budget across all refinements, with no duplicate offered rates in the search.

Independently confirm the best passing candidate for 60 s with a separate fixed
workload seed and the same requested initial leader, replica and shaping seeds,
topology and resources. A service failure rejects that candidate and permits
refinement below it. Use at most three confirmations. An inconclusive or
infrastructure-invalid confirmation blocks validation. Record the sustainable
offered rate, original search passes, all rejected confirmations, observed failing
bounds and raw results. No universal p99 SLO. Rates are measured estimates. A
positive independently confirmed result without an observed failing upper bound
is a lower bound. If no valid positive rate, block the affected suite. See
EXPERIMENT_SPEC for primary rate selection.

Report nominal rate, actual scheduled and issued counts, successes, timeouts, rejections, generator delay and unresolved outcomes independently. Classify open-loop trials as sustainable, unsustainable, inconclusive from generator scheduling, inconclusive from missing cohort evidence, or invalid from infrastructure failure. An outstanding-request rejection with healthy scheduling can indicate downstream overload. Only valid unsustainable trials establish a service upper bound. Generator scheduling limitations constrain further probes but do not establish a service bound. Exhausted infrastructure retries block the calibration and preserve previously observed rates. Record both open-loop seeds, confirmation outcomes and timings with the capacity identity.

Calibration reuse defaults to exact identity. The owner may explicitly approve an
original and current identity pair for one protocol cell and select a validated
capacity or specific completed trials. Record the approval reason, scope and
original attempt references. Approvals distinguish execution provenance, search,
measurement semantics and acceptance changes. Equivalent trial execution
settings are required. Reprocess the retained journals for measurement or
acceptance changes, then check the current criteria. A reused capacity must
retain its passing rate, independent confirmation and failing bound, if observed.
Start definitive calibration under the revised timing in a separate results
root. Previous capacities and trial verdicts are historical evidence. Reuse
compatible WAN qualification and retain scoped reuse for future changes with
equivalent execution semantics.

The calibration identity includes timing, workload, image, host, network and
measurement inputs, policy and the reviewed execution and acceptance contracts.
Record complete runner source hashes as provenance for each calibration without
using presentation or export changes as execution changes. Preserve strict
matching by default. Change the relevant contract version when changing its
semantics. Missing required evidence blocks reuse. Preserve original identities, effective
configurations, verdicts and raw evidence.

## Correctness histories

CHECK-001 [F] Mandatory dedicated linearizability checks and protocol invariants before benchmark admission. During benchmarks lightweight invariants mandatory; compact history collection/checking configurable, default enabled and offline after measurement. Online checking supported as separate mode, record overhead. Use a Go adapter with the pinned `github.com/anishathalye/porcupine` dependency as the sole linearizability search engine. Record PASS/FAIL/UNKNOWN/NOT_CHECKED, never conflate. Mandatory correctness gates require PASS; primary analysis must distinguish unchecked/unknown runs, no claim of verified linearizability from them. Invalid histories quarantine affected implementation. Keep complete compressed collected histories, not just counterexamples.

CHECK-002 [G] Model independent registers by key, initial deterministic value, GET returns current value, PUT installs a value ID unique within the run. Use one operation per logical request across retries. Record client, region, invocation at actual first send, any observed response time, local terminal time, command/key, input/output value IDs, status and attempt evidence. Include warmup and drain histories to preserve initial/preceding state. Count definitely unsubmitted operations in performance and exclude them along with definite rejections from the register search. Verify the common monotonic clock across JVMs using host monotonic clock mapping. Timestamp uncertainty must not create spurious ordering. Per-key partitioning is safe for these single-key operations. Retain full verbose logs for failures and the deterministic 1% audit sample.

For Porcupine, a received late success closes the operation at the actual response time. A local
timeout without a success leaves the operation pending. If a completed GET returned a pending PUT's
unique value, include that PUT once with an open-ended interval. Other pending PUTs and incomplete
GETs may be omitted because their removal preserves all completed observations. Validate the adapter
with valid and invalid histories covering overlaps, indeterminate writes, retries and late responses.

Bound checking by time and modeled operations per key. Freeze limits before primary runs. Report
UNKNOWN if capture, clock verification or bounds prevent a verdict. Allow explicit offline checks
with revised limits against retained histories. Record Porcupine version, limits and history hash
with each verification result and preserve prior verdicts and run evidence.
