package org.geoconsensus.wpaxos;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.time.DeterministicScheduler;
import org.geoconsensus.paxos.PaxosMessage;
import org.geoconsensus.paxos.PaxosRecord;
import org.geoconsensus.paxos.PaxosRecord.Decision;
import org.geoconsensus.storage.DurableStore;
import org.geoconsensus.storage.SimulatedDisk;
import org.geoconsensus.transport.SimulatedNetwork;
import org.junit.jupiter.api.Test;

class WpaxosObjectTest {
  @Test
  void earlyFallbackTimesEachPipelinedSlotFromItsFirstAccept() {
    var fixture = new Fixture(PhaseTwoStrategy.EARLY_FALLBACK);
    var leader = fixture.object(0, 0);
    leader.acquire();
    fixture.until(() -> leader.activeBallot() != null);
    fixture.partition(2, true);
    leader.propose(1, put(0, 1));
    fixture.until(() -> fixture.phaseTwo.started == 1);
    long first = fixture.time.nanoTime();
    fixture.advance(15);
    leader.propose(2, put(0, 2));
    fixture.until(() -> fixture.phaseTwo.started == 2);
    long second = fixture.time.nanoTime();
    fixture.advance(first + 29 - second);
    leader.retransmit(true);
    assertThat(fixture.phaseTwo.expansions).isZero();
    fixture.advance(1);
    leader.retransmit(false);
    assertThat(fixture.phaseTwo.expansions).isOne();
    fixture.until(() -> leader.committed() == 1);
    leader.retransmit(true);
    assertThat(fixture.phaseTwo.expansions).isOne();
    fixture.advance(second + 30 - fixture.time.nanoTime());
    leader.retransmit(false);
    fixture.until(() -> leader.committed() == 2);
    assertThat(fixture.phaseTwo.expansionNanos).isEqualTo(60);
    assertThat(fixture.phaseTwo.alternative).isEqualTo(2);
  }

  @Test
  void broadcastCommitsWithAnAlternativePairWithoutWaitingForAllMembers() {
    var fixture = new Fixture(PhaseTwoStrategy.IMMEDIATE_BROADCAST);
    var leader = fixture.object(0, 0);
    leader.acquire();
    fixture.until(() -> leader.activeBallot() != null);
    fixture.partition(2, true);
    leader.propose(1, put(0, 1));
    fixture.until(() -> leader.committed() == 1);
    assertThat(fixture.phaseTwo.initialSends).isEqualTo(8);
    assertThat(fixture.phaseTwo.expansions).isZero();
    assertThat(fixture.phaseTwo.alternative).isOne();
    assertThat(fixture.quorum.isPhaseTwoCertificate(leader.decision(1).voters())).isTrue();
  }

  @Test
  void broadcastSkipsVotersAndStopsWhenPreempted() {
    var fixture = new Fixture(PhaseTwoStrategy.IMMEDIATE_BROADCAST);
    var leader = fixture.object(0, 0);
    leader.acquire();
    fixture.until(() -> leader.activeBallot() != null);
    fixture.dropVotesFor = 0;
    leader.propose(1, put(0, 1));
    fixture.advance(15);
    var ballot = leader.activeBallot();
    leader.receive(id(1), new PaxosMessage.Accepted(ballot, 1));
    leader.retransmit(false);
    assertThat(fixture.phaseTwo.retransmits).isEqualTo(7);
    leader.receive(id(2), new PaxosMessage.Preempted(new PaxosRecord.Ballot(2, id(2))));
    leader.retransmit(true);
    assertThat(fixture.phaseTwo.retransmits).isEqualTo(7);
    assertThat(leader.pending()).isFalse();
    assertThat(leader.decision(1)).isNull();
  }

  @Test
  void initialPhaseOneWidensWhenPreferredZoneCannotRespond() {
    var fixture = new Fixture();
    fixture.partition(2, true);
    var owner = fixture.object(0, 0);
    owner.acquire();
    fixture.advance(20);
    assertThat(owner.activeBallot()).isNull();
    owner.retransmit(true);
    fixture.until(() -> owner.activeBallot() != null);
  }

  @Test
  void alternatePairCommitsAfterTheClosestZoneIsPartitioned() {
    var fixture = new Fixture(PhaseTwoStrategy.EXISTING);
    var leader = fixture.object(0, 0);
    leader.acquire();
    fixture.until(() -> leader.activeBallot() != null);
    fixture.partition(2, true);
    var command = put(0, 1);
    leader.propose(1, command);
    fixture.advance(20);
    assertThat(leader.decision(1)).isNull();
    assertThat(fixture.phaseTwo.initialSends).isEqualTo(5);
    fixture.advance(80);
    leader.retransmit(false);
    assertThat(fixture.phaseTwo.expansions).isZero();
    leader.retransmit(true);
    fixture.until(() -> leader.committed() == 1);
    var certificate = leader.decision(1).voters();
    assertThat(fixture.quorum.isPhaseTwoCertificate(certificate)).isTrue();
    assertThat(certificate).noneMatch(voter -> fixture.quorum.region(voter).value().equals("r2"));
    assertThat(leader.decision(1).value().command()).isEqualTo(command);
    fixture.partition(2, false);
    fixture.object(6, 0).receive(id(0), new PaxosMessage.Heartbeat(leader.activeBallot(), 1));
    fixture.until(() -> fixture.object(6, 0).committed() == 1);
    assertThat(fixture.object(6, 0).decision(1)).isEqualTo(leader.decision(1));
  }

  @Test
  void phaseOneRecoversAChosenValueEvenWhenTheOldOwnerNeverSawEnoughReplies() {
    var fixture = new Fixture();
    var old = fixture.object(0, 0);
    old.acquire();
    fixture.until(() -> old.activeBallot() != null);
    var chosen = put(0, 1);
    fixture.dropVotesFor = 0;
    old.propose(1, chosen);
    fixture.until(() -> {
      var phaseTwo = fixture.quorum.phaseTwoTargets(id(0), fixture.quorum.members());
      return phaseTwo.stream()
          .allMatch(node ->
              fixture.durable(node.value()).stream()
                  .anyMatch(entry ->
                      entry.key() == 0 && entry.record() instanceof PaxosRecord.Acceptance));
    });
    assertThat(old.decision(1)).isNull();
    fixture.crash(0);

    var replacement = fixture.object(3, 0);
    replacement.acquire();
    fixture.until(() -> replacement.activeBallot() != null);
    assertThat(replacement.nextProposalSlot()).isZero();
    replacement.recoverOne();
    fixture.until(() -> replacement.committed() == 1);
    assertThat(replacement.decision(1).value().command()).isEqualTo(chosen);
    fixture.restart(0);
    assertThat(fixture.object(0, 0).activeBallot()).isNull();
    fixture.object(0, 0).receive(id(3), new PaxosMessage.Heartbeat(replacement.activeBallot(), 1));
    fixture.until(() -> fixture.object(0, 0).committed() == 1);
    fixture.assertAgreement(0, 1);
  }

  @Test
  void preemptionAndRetriedRequestsStayInTheirOwnObjectStream() {
    var fixture = new Fixture();
    var first = fixture.object(0, 0);
    var second = fixture.object(3, 1);
    first.acquire();
    second.acquire();
    fixture.until(() -> first.activeBallot() != null && second.activeBallot() != null);
    assertThatIllegalArgumentException().isThrownBy(() -> first.propose(1, put(1, 1)));
    first.propose(1, put(0, 2));
    second.propose(1, put(1, 3));
    fixture.until(() -> first.committed() == 1 && second.committed() == 1);

    var replacement = fixture.object(6, 0);
    fixture.until(() -> replacement.committed() == 1 && !replacement.waiting());
    replacement.acquire();
    fixture.until(() -> replacement.activeBallot() != null && first.activeBallot() == null);
    var unchangedBallot = second.activeBallot();
    fixture.until(() -> replacement.committed() == 1);
    replacement.propose(2, put(0, 4));
    fixture.until(() -> replacement.committed() == 2);
    assertThat(second.activeBallot()).isEqualTo(unchangedBallot);
    assertThat(second.decision(1).value().command()).isEqualTo(put(1, 3));
    fixture.assertAgreement(0, 1);
    fixture.assertAgreement(0, 2);
    fixture.assertAgreement(1, 1);
  }

  @Test
  void failedPromiseAndFailedHigherBallotAcceptanceCannotAcknowledge() {
    var fixture = new Fixture();
    fixture.replicas.get(id(0)).disk.failNextSync();
    fixture.object(0, 0).acquire();
    fixture.advance(12);
    assertThat(fixture.replicas.get(id(0)).failure).isNotNull();
    assertThat(fixture.trace).noneMatch(packet -> packet.from().equals(id(0)));

    var from = id(6);
    var value = new PaxosRecord.Value(new PaxosRecord.Ballot(3, from), 1, put(0, 1));
    fixture.replicas.get(id(3)).disk.failNextSync();
    fixture.object(3, 0).receive(from, new PaxosMessage.Accept(value));
    fixture.advance(12);
    assertThat(fixture.replicas.get(id(3)).failure).isNotNull();
    assertThat(fixture.trace).noneMatch(packet -> packet.from().equals(id(3)));
    fixture.crash(3);
    fixture.restart(3);
    assertThat(fixture.durable(3)).isEmpty();
    fixture.object(3, 0).receive(from, new PaxosMessage.Accept(value));
    fixture.until(() ->
        fixture.durable(3).stream()
            .anyMatch(entry -> entry.record().equals(new PaxosRecord.Acceptance(value))));
    fixture.crash(3);
    fixture.restart(3);
    fixture
        .object(3, 0)
        .receive(
            id(1),
            new PaxosMessage.Accept(
                new PaxosRecord.Value(new PaxosRecord.Ballot(2, id(1)), 1, put(0, 2))));
    fixture.advance(12);
    assertThat(fixture.durable(3))
        .containsExactly(new Stored(0, new PaxosRecord.Acceptance(value)));
    assertThat(fixture.trace)
        .anyMatch(packet ->
            packet.from().equals(id(3))
                && packet.message() instanceof PaxosMessage.Preempted rejection
                && rejection.promised().equals(value.ballot()));
  }

  private static KvCommand put(int key, int index) {
    return new KvCommand.Put(
        new RequestId(new ClientId("wpaxos"), index),
        BenchmarkData.key(key),
        BenchmarkData.writeValue(index));
  }

  private static NodeId id(int value) {
    return new NodeId(value);
  }

  private record Message(int key, PaxosMessage value) {}

  private record Stored(int key, PaxosRecord record) {}

  private record Sent(NodeId from, PaxosMessage message) {}

  private static final class Fixture {
    final WpaxosQuorums quorum = WpaxosQuorumsTest.quorums(new int[] {3, 3, 3});
    final DeterministicScheduler time = new DeterministicScheduler(0, 20_000);
    final Map<NodeId, Replica> replicas = new HashMap<>();
    final List<Sent> trace = new ArrayList<>();
    final SimulatedNetwork<Message> network;
    int dropVotesFor = -1;

    final PhaseTwo phaseTwo;

    Fixture() {
      this(PhaseTwoStrategy.EARLY_FALLBACK);
    }

    Fixture(PhaseTwoStrategy strategy) {
      phaseTwo = new PhaseTwo(strategy, strategy.fallbackNanos(10, 70), time);
      network =
          new SimulatedNetwork<>(
              time,
              quorum.members(),
              (from, to, message) -> {
                trace.add(new Sent(from, message.value()));
                return to.value() == dropVotesFor
                        && message.value() instanceof PaxosMessage.Accepted
                    ? List.of()
                    : List.of(1L);
              });
      for (NodeId member : quorum.members()) {
        replicas.put(member, new Replica());
        restart(member.value());
      }
    }

    WpaxosObject object(int node, int key) {
      return replicas
          .get(id(node))
          .objects
          .computeIfAbsent(
              key,
              k ->
                  new WpaxosObject(
                      k,
                      id(node),
                      quorum,
                      4,
                      phaseTwo,
                      new WpaxosObject.Output() {
                        @Override
                        public void persist(PaxosRecord record, Runnable synced) {
                          var replica = replicas.get(id(node));
                          replica
                              .store
                              .appendAndSync(new Stored(key, record))
                              .whenComplete((ignored, failure) ->
                                  time.schedule(
                                      0,
                                      () -> {
                                        if (replica.stopping) {
                                          return;
                                        }
                                        if (failure != null) {
                                          replica.failure = failure;
                                          return;
                                        }
                                        synced.run();
                                        deliver(replica, key);
                                      }));
                        }

                        @Override
                        public boolean send(NodeId to, PaxosMessage message) {
                          replicas.get(id(node)).endpoint.send(to, new Message(key, message));
                          return true;
                        }

                        @Override
                        public Set<NodeId> available() {
                          return quorum.members();
                        }

                        @Override
                        public void acquired(PaxosRecord.Ballot ballot) {}

                        @Override
                        public void preempted() {}

                        @Override
                        public void learned(Decision decision) {}
                      }));
    }

    void partition(int zoneIndex, boolean blocked) {
      var zone = WpaxosQuorumsTest.regions(3).get(zoneIndex);
      for (var member : quorum.nodes(zone)) {
        for (var remote : quorum.members()) {
          if (!quorum.region(remote).equals(zone)) {
            network.setLinkBlocked(member, remote, blocked);
          }
        }
      }
    }

    void crash(int node) {
      var replica = replicas.get(id(node));
      replica.stopping = true;
      replica.endpoint.close();
      replica.disk.crash();
      replica.objects.clear();
      replica.inbox.clear();
    }

    void restart(int node) {
      var replica = replicas.get(id(node));
      replica.stopping = false;
      replica.failure = null;
      replica.store = replica.disk.open();
      for (Stored entry : durable(node)) {
        object(node, entry.key()).restore(entry.record());
      }
      replica.endpoint =
          network.open(
              id(node),
              (from, message) -> {
                var object = object(node, message.key());
                if (replica.failure != null) {
                  throw new java.io.UncheckedIOException(
                      new IOException("Simulated writer is down"));
                }
                replica
                    .inbox
                    .computeIfAbsent(message.key(), ignored -> new ArrayDeque<>())
                    .addLast(() -> object.receive(from, message.value()));
                deliver(replica, message.key());
              });
    }

    void deliver(Replica replica, int key) {
      var queue = replica.inbox.get(key);
      while (queue != null && !queue.isEmpty() && !replica.objects.get(key).waiting()) {
        queue.removeFirst().run();
      }
    }

    List<Stored> durable(int node) {
      return replicas.get(id(node)).store.replay().toCompletableFuture().join();
    }

    void advance(long duration) {
      assertThat(time.runUntil(time.nanoTime() + duration, 20_000).reachedDeadline()).isTrue();
    }

    void until(BooleanSupplier condition) {
      long limit = time.nanoTime() + 200;
      while (!condition.getAsBoolean() && time.nanoTime() < limit) {
        advance(1);
      }
      assertThat(condition.getAsBoolean()).as("condition by simulated time %s", limit).isTrue();
    }

    void assertAgreement(int key, int slot) {
      assertThat(
              replicas.values().stream()
                  .filter(replica -> !replica.stopping)
                  .map(replica -> replica.objects.get(key))
                  .filter(java.util.Objects::nonNull)
                  .map(object -> object.decision(slot))
                  .filter(java.util.Objects::nonNull)
                  .map(decision -> decision.value().command())
                  .distinct()
                  .toList())
          .hasSize(1);
    }

    final class Replica {
      final SimulatedDisk<Stored> disk = new SimulatedDisk<>(time, 32, 1, 2);
      final Map<Integer, WpaxosObject> objects = new HashMap<>();
      final Map<Integer, ArrayDeque<Runnable>> inbox = new HashMap<>();
      DurableStore<Stored> store;
      SimulatedNetwork<Message>.Endpoint endpoint;
      boolean stopping;
      Throwable failure;
    }
  }
}
