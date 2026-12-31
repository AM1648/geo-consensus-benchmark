package org.geoconsensus.wpaxos;

import java.util.Set;
import java.util.stream.Collectors;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.time.MonotonicClock;
import org.geoconsensus.paxos.PaxosRecord.Value;
import org.slf4j.LoggerFactory;

/** One replica's replication policy and cumulative counters, confined to its event loop. */
final class PhaseTwo {
  final PhaseTwoStrategy strategy;
  final long fallback;
  final MonotonicClock clock;
  long started;
  long initialSends;
  long sends;
  long retransmits;
  long suppressed;
  long remoteSends;
  long expansions;
  long expansionNanos;
  long completed;
  long completionNanos;
  long alternative;
  long preemptions;

  PhaseTwo(PhaseTwoStrategy strategy, long fallback, MonotonicClock clock) {
    this.strategy = strategy;
    this.fallback = fallback;
    this.clock = clock;
  }

  void expanded(int key, Value value, long now, long elapsed) {
    expansionNanos += elapsed;
    if (++expansions <= WpaxosNode.EVENT_LIMIT) {
      event("expand", key, value, now, elapsed, "-");
    }
  }

  void preempted(int key, Value value, long start) {
    if (++preemptions <= WpaxosNode.EVENT_LIMIT) {
      long now = clock.nanoTime();
      event("preempted", key, value, now, now - start, "-");
    }
  }

  void decided(int key, Value value, long start, Set<NodeId> voters, WpaxosQuorums quorum) {
    long now = clock.nanoTime();
    completed++;
    completionNanos += now - start;
    if (!quorum.preferredCertificate(value.ballot().owner(), voters)
        && ++alternative <= WpaxosNode.EVENT_LIMIT) {
      var pair =
          voters.stream()
              .map(node -> quorum.region(node).value())
              .distinct()
              .sorted()
              .collect(Collectors.joining(","));
      event("alternative", key, value, now, now - start, pair);
    }
  }

  private void event(String event, int key, Value value, long now, long elapsed, String regions) {
    var id = value.command() == null ? null : value.command().requestId();
    LoggerFactory.getLogger(PhaseTwo.class)
        .atInfo()
        .addKeyValue("event", event)
        .addKeyValue("mono", now)
        .addKeyValue("node", value.ballot().owner().value())
        .addKeyValue("key", key)
        .addKeyValue("client", id == null ? "-" : id.clientId().value())
        .addKeyValue("sequence", id == null ? -1 : id.sequenceNumber())
        .addKeyValue("slot", value.slot())
        .addKeyValue("ballot", value.ballot().counter())
        .addKeyValue("elapsedNs", elapsed)
        .addKeyValue("regions", regions)
        .log("wpaxos_phase2");
  }
}
