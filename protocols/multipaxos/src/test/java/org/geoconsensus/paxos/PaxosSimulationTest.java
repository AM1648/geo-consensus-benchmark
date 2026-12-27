package org.geoconsensus.paxos;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.common.runtime.ProtocolRuntime;
import org.geoconsensus.common.time.DeterministicScheduler;
import org.geoconsensus.paxos.PaxosMessage.Accepted;
import org.geoconsensus.paxos.PaxosMessage.Prepare;
import org.geoconsensus.paxos.PaxosRecord.Acceptance;
import org.geoconsensus.paxos.PaxosRecord.Ballot;
import org.geoconsensus.paxos.PaxosRecord.Decision;
import org.geoconsensus.paxos.PaxosRecord.Promise;
import org.geoconsensus.paxos.PaxosRecord.Value;
import org.geoconsensus.statemachine.KvStateMachine;
import org.geoconsensus.storage.DurableStore;
import org.geoconsensus.storage.SimulatedDisk;
import org.geoconsensus.transport.SimulatedNetwork;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PaxosSimulationTest {
  private static final String KEY = BenchmarkData.key(0);

  @Test
  void exactRetriesReuseThePendingSlotWithoutCancellingItsOperation() {
    var blocked = new AtomicBoolean(true);
    var cluster =
        new Cluster(
            PaxosQuorums.majority(3),
            0,
            (from, to, message) ->
                blocked.get() && message instanceof PaxosMessage.Accept ? List.of() : List.of(1L));
    cluster.startAll();
    cluster.until(() -> id(0).equals(cluster.node(0).leaderHint()), 180);
    var original = cluster.propose(0, put(1));
    cluster.until(() -> cluster.durable(0).stream().anyMatch(Acceptance.class::isInstance), 220);
    assertThat(original.cancel(false)).isTrue();
    var retry = cluster.propose(0, put(1));
    var duplicate = cluster.propose(0, put(1));
    assertThat(retry).isNotDone();
    blocked.set(false);
    cluster.until(() -> retry.isDone() && duplicate.isDone(), 350);
    assertThat(retry).isCompletedWithValue(KvResult.Put.OK);
    assertThat(duplicate).isCompletedWithValue(KvResult.Put.OK);
    assertThat(cluster.node(0).progress().lastIndex()).isOne();
  }

  @Test
  void laterDecisionsDoNotFreeTheWindowWhileItsFirstSlotIsUndecided() {
    var gap = new AtomicBoolean(true);
    var cluster =
        new Cluster(
            PaxosQuorums.majority(3),
            0,
            (from, to, message) ->
                gap.get()
                        && message instanceof PaxosMessage.Accept accept
                        && accept.value().slot() == 1
                    ? List.of()
                    : List.of(1L));
    cluster.startAll();
    cluster.until(() -> id(0).equals(cluster.node(0).leaderHint()), 180);
    var requests =
        IntStream.rangeClosed(1, 8).mapToObj(index -> cluster.propose(0, put(index))).toList();
    cluster.until(() -> cluster.decisions(0).size() == 7, 330);
    assertThat(cluster.node(0).progress().applied()).isZero();
    assertThat(requests).noneMatch(CompletableFuture::isDone);
    var blocked = cluster.propose(0, put(9));
    cluster.until(blocked::isDone, 370);
    assertThat(blocked)
        .failsWithin(java.time.Duration.ZERO)
        .withThrowableOfType(java.util.concurrent.ExecutionException.class)
        .withCauseInstanceOf(RejectedExecutionException.class);
    assertThat(cluster.node(0).progress().lastIndex()).isEqualTo(8);

    gap.set(false);
    cluster.until(() -> requests.stream().allMatch(CompletableFuture::isDone), 550);
    assertThat(requests).allMatch(reply -> reply.join() == KvResult.Put.OK);
    var retry = cluster.propose(0, put(9));
    cluster.until(retry::isDone, 650);
    assertThat(retry).isCompletedWithValue(KvResult.Put.OK);
  }

  @Test
  void laggingLearnerBoundsSparseDecisionsAndFetchesThemAfterTheGapHeals() {
    var gap = new AtomicBoolean(true);
    var cluster =
        new Cluster(
            PaxosQuorums.majority(3),
            0,
            (from, to, message) ->
                gap.get()
                        && (to.equals(id(2))
                                && message instanceof PaxosMessage.Learn learn
                                && learn.decision().value().slot() == 1
                            || from.equals(id(2))
                                && message instanceof PaxosMessage.Fetch fetch
                                && fetch.slot() == 1)
                    ? List.of()
                    : List.of(1L));
    cluster.startAll();
    cluster.until(() -> id(0).equals(cluster.node(0).leaderHint()), 180);
    for (int slot = 1; slot <= 14; slot++) {
      var reply = cluster.propose(0, put(slot));
      cluster.until(reply::isDone, cluster.time.nanoTime() + 120);
      assertThat(reply).isCompletedWithValue(KvResult.Put.OK);
    }
    assertThat(cluster.node(2).progress().applied()).isZero();
    assertThat(cluster.decisions(2))
        .extracting(decision -> decision.value().slot())
        .containsExactly(2, 3, 4, 5, 6, 7, 8);
    gap.set(false);
    cluster.until(() -> cluster.node(2).progress().applied() == 14, cluster.time.nanoTime() + 200);
    cluster.assertAgreed();
  }

  @Test
  void startupGateAllowsPreparingAndReleasesAReplacementCampaign() {
    var cluster = new Cluster(PaxosQuorums.majority(3));
    cluster.allowOtherCampaigns.set(false);
    cluster.startAll();
    cluster.until(() -> id(0).equals(cluster.node(1).leaderHint()), 180);
    assertThat(cluster.durable(1)).contains(new Promise(new Ballot(1, id(0))));
    cluster.crash(0);
    cluster.advance(200);
    assertThat(cluster.sent)
        .noneMatch(packet -> !packet.from().equals(id(0)) && packet.message() instanceof Prepare);
    cluster.allowOtherCampaigns.set(true);
    cluster.until(
        () -> cluster.node(1).leaderHint() != null && !id(0).equals(cluster.node(1).leaderHint()),
        550);
  }

  @Test
  void failedPromiseSyncCannotCampaign() {
    var cluster = new Cluster(PaxosQuorums.majority(3));
    cluster.startAll();
    cluster.disks.get(id(0)).failNextSync();
    cluster.until(() -> cluster.node(0).status().state() == ProtocolRuntime.State.FAILED, 95);
    assertThat(cluster.sent)
        .noneMatch(packet -> packet.from().equals(id(0)) && packet.message() instanceof Prepare);
    cluster.crash(0);
    cluster.start(0, cluster.genesis());
    assertThat(cluster.durable(0)).isEmpty();
    cluster.until(() -> cluster.node(1).leaderHint() != null, 300);
    assertThat(cluster.node(1).leaderHint()).isNotNull();
  }

  @Test
  void failedAcceptanceSyncCannotAcknowledgeAndTheRemainingMajorityCanCommit() {
    var cluster = new Cluster(PaxosQuorums.majority(3));
    cluster.startAll();
    cluster.until(() -> id(0).equals(cluster.node(1).leaderHint()), 180);
    cluster.disks.get(id(1)).failNextSync();
    var reply = cluster.propose(0, put(1));
    cluster.until(reply::isDone, 300);
    assertThat(reply).isCompletedWithValue(KvResult.Put.OK);
    assertThat(cluster.node(1).status().state()).isEqualTo(ProtocolRuntime.State.FAILED);
    assertThat(cluster.sent)
        .noneMatch(packet -> packet.from().equals(id(1)) && packet.message() instanceof Accepted);
    cluster.crash(1);
    cluster.start(1, cluster.genesis());
    assertThat(cluster.durable(1)).noneMatch(Acceptance.class::isInstance);
    cluster.until(() -> cluster.node(1).progress().applied() == 1, 450);
    cluster.assertAgreed();
  }

  @Test
  void adoptsHighestAcceptedBallotAndFillsGapsBeforeApplication() {
    var cluster = new Cluster(PaxosQuorums.majority(3));
    cluster.seed(
        0,
        new Promise(new Ballot(1, id(2))),
        new Acceptance(new Value(new Ballot(1, id(2)), 3, put(1))),
        new Promise(new Ballot(3, id(0))));
    cluster.seed(
        1,
        new Promise(new Ballot(2, id(1))),
        new Acceptance(new Value(new Ballot(2, id(1)), 3, put(2))));
    cluster.start(0, cluster.genesis());
    cluster.start(1, cluster.genesis());
    cluster.until(() -> cluster.node(0).progress().applied() == 3, 300);
    assertThat(cluster.decisions(0)).extracting(d -> d.value().slot()).containsExactly(1, 2, 3);
    assertThat(cluster.decisions(0))
        .extracting(d -> d.value().command())
        .containsExactly(null, null, put(2));
    cluster.assertAgreed();
  }

  @Test
  void delayedAcceptAtTheDurablePromiseCannotDisturbALaterDecision() {
    var cluster = new Cluster(PaxosQuorums.majority(3));
    var original = new Ballot(1, id(1));
    var later = new Ballot(2, id(2));
    cluster.seed(0, new Promise(original));
    cluster.start(0, cluster.genesis());
    var chosen = new Decision(new Value(later, 1, put(2)), Set.of(id(1), id(2)));
    assertThat(cluster.node(0).receive(id(2), new PaxosMessage.Learn(chosen)))
        .isEqualTo(ProtocolRuntime.Submission.ACCEPTED);
    cluster.until(() -> cluster.node(0).progress().applied() == 1, 38);
    assertThat(
            cluster.node(0).receive(id(1), new PaxosMessage.Accept(new Value(original, 1, put(1)))))
        .isEqualTo(ProtocolRuntime.Submission.ACCEPTED);
    cluster.advance(8);
    assertThat(cluster.durable(0)).containsExactly(new Promise(original), chosen);
    cluster.assertAgreed();
  }

  @Test
  void chosenValueSurvivesLeaderCrashBeforeItReceivesVotes() {
    var blockVotes = new AtomicBoolean(true);
    var cluster =
        new Cluster(
            PaxosQuorums.majority(3),
            0,
            (from, to, message) ->
                blockVotes.get() && message instanceof Accepted ? List.of() : List.of(1L));
    cluster.startAll();
    cluster.until(() -> id(0).equals(cluster.node(0).leaderHint()), 160);
    var original = cluster.propose(0, put(1));
    cluster.until(() -> cluster.durable(1).stream().anyMatch(Acceptance.class::isInstance), 230);
    assertThat(original).isNotDone();
    assertThat(cluster.decisions(0)).isEmpty();
    cluster.crash(0);
    blockVotes.set(false);
    cluster.until(
        () ->
            cluster.node(1).progress().applied() == 1 && cluster.node(2).progress().applied() == 1,
        500);
    assertThat(cluster.decisions(1).getFirst().value().command()).isEqualTo(put(1));
    cluster.start(0, cluster.genesis());
    cluster.until(() -> cluster.node(0).progress().applied() == 1, 700);
    cluster.assertAgreed();
  }

  @Test
  void partitionWithoutPhaseOneQuorumCannotDisplaceTheWorkingLeaderOnHeal() {
    var cluster = new Cluster(new PaxosQuorums(5, 4, 2));
    cluster.startAll();
    cluster.until(
        () ->
            cluster.members.stream()
                .allMatch(n -> id(0).equals(cluster.node(n.value()).leaderHint())),
        180);
    for (int a : List.of(0, 1)) {
      for (int b : List.of(2, 3, 4)) {
        cluster.network.setLinkBlocked(id(a), id(b), true);
      }
    }
    for (int request = 1; request <= 24; request++) {
      var write = cluster.propose(0, put(request));
      cluster.advance(25);
      assertThat(write).isCompletedWithValue(KvResult.Put.OK);
    }
    for (int b : List.of(2, 3, 4)) {
      assertThat(cluster.durable(b)).containsOnly(new Promise(new Ballot(1, id(0))));
      for (int a : List.of(0, 1)) {
        cluster.network.setLinkBlocked(id(a), id(b), false);
      }
    }
    cluster.advance(300);
    var write = cluster.propose(0, put(25));
    cluster.advance(60);
    assertThat(write).isCompletedWithValue(KvResult.Put.OK);
    assertThat(cluster.members).allMatch(n -> id(0).equals(cluster.node(n.value()).leaderHint()));
    assertThat(cluster.members).allMatch(n -> cluster.node(n.value()).progress().applied() == 25);
    cluster.assertAgreed();
  }

  @Test
  void flexibleCanReplicateWithoutPhaseOneQuorumButCannotElectUntilHealing() {
    var cluster = new Cluster(new PaxosQuorums(5, 4, 2));
    cluster.startAll();
    cluster.until(
        () ->
            cluster.members.stream()
                .allMatch(n -> id(0).equals(cluster.node(n.value()).leaderHint())),
        160);
    for (int a : List.of(0, 1)) {
      for (int b : List.of(2, 3, 4)) {
        cluster.network.setLinkBlocked(id(a), id(b), true);
      }
    }
    var write = cluster.propose(0, put(1));
    cluster.until(write::isDone, 300);
    assertThat(write).isCompletedWithValue(KvResult.Put.OK);
    assertThat(cluster.decisions(0).getFirst().voters()).containsExactlyInAnyOrder(id(0), id(1));
    cluster.crash(0);
    cluster.advance(400);
    for (int peer : List.of(1, 2, 3, 4)) {
      assertThat(cluster.node(peer).leaderHint()).isNull();
    }
    for (int peer : List.of(2, 3, 4)) {
      cluster.network.setLinkBlocked(id(1), id(peer), false);
    }
    cluster.until(() -> cluster.node(4).progress().applied() == 1, 1300);
    assertThat(cluster.decisions(4).getFirst().value().command()).isEqualTo(put(1));
    cluster.assertAgreed();
  }

  @Test
  void snapshotRetainsDedupAndReplaysLaterDecisions(@TempDir Path directory) throws Exception {
    var cluster = new Cluster(PaxosQuorums.majority(1));
    cluster.startAll();
    cluster.until(() -> id(0).equals(cluster.node(0).leaderHint()), 160);
    var get = new KvCommand.Get(request(10), KEY);
    var original = cluster.propose(0, get);
    cluster.until(original::isDone, 210);
    var path = directory.resolve("snapshot");
    var saved = cluster.node(0).snapshot(path).toCompletableFuture();
    cluster.until(saved::isDone, 250);
    assertThat(saved).isCompleted();
    var write = cluster.propose(0, put(11));
    cluster.until(write::isDone, 300);
    cluster.crash(0);
    cluster.start(0, PaxosSnapshot.loadOrGenesis(path));
    cluster.until(() -> id(0).equals(cluster.node(0).leaderHint()), 450);
    var retry = cluster.propose(0, get);
    var newer = cluster.propose(0, new KvCommand.Get(request(12), KEY));
    cluster.until(() -> retry.isDone() && newer.isDone(), 550);
    assertThat(retry).isCompletedWithValue(original.join());
    assertThat(newer).isCompletedWithValue(new KvResult.Get(BenchmarkData.writeValue(11)));
  }

  @Test
  void seededReorderingLossDuplicateRepliesAndConcurrentElectionsPreserveDecisions() {
    for (int seed = 0; seed < Integer.getInteger("paxos.simulationSeeds", 24); seed++) {
      var random = new SplittableRandom(seed);
      var disturbed = new AtomicBoolean();
      int members = 3 + 2 * (seed % 3);
      var quorums =
          seed % 2 == 0
              ? PaxosQuorums.majority(members)
              : new PaxosQuorums(members, members - 1, 2);
      var cluster =
          new Cluster(
              quorums,
              seed,
              (from, to, message) -> {
                if (!disturbed.get()) {
                  return List.of(1L);
                }
                return switch (random.nextInt(5)) {
                  case 0 -> List.of();
                  case 1 -> List.of(1L, 19L);
                  default -> List.of(random.nextLong(1, 14));
                };
              });
      cluster.startAll();
      cluster.until(() -> id(0).equals(cluster.node(0).leaderHint()), 190);
      var write = cluster.propose(0, put(1));
      cluster.until(write::isDone, 300);
      assertThat(write).isCompletedWithValue(KvResult.Put.OK);
      disturbed.set(true);
      var requests =
          IntStream.rangeClosed(2, 5).mapToObj(index -> cluster.propose(0, put(index))).toList();
      cluster.advance(6);
      cluster.crash(0);
      cluster.advance(300);
      cluster.start(0, cluster.genesis());
      disturbed.set(false);
      cluster.advance(900);
      var leaders =
          cluster.members.stream()
              .map(n -> cluster.node(n.value()).leaderHint())
              .distinct()
              .toList();
      assertThat(leaders).as("seed %s", seed).hasSize(1).doesNotContainNull();
      int leader = leaders.getFirst().value();
      var barrier = cluster.propose(leader, put(20));
      cluster.until(barrier::isDone, cluster.time.nanoTime() + 200);
      assertThat(barrier).as("seed %s", seed).isCompletedWithValue(KvResult.Put.OK);
      cluster.advance(100);
      assertThat(requests).allMatch(CompletableFuture::isDone);
      cluster.assertAgreed();
      assertThat(
              cluster.machines.values().stream().map(KvStateMachine::stateHash).distinct().toList())
          .hasSize(1);
    }
  }

  private static RequestId request(int index) {
    return new RequestId(new ClientId("paxos-test"), index);
  }

  private static KvCommand.Put put(int index) {
    return new KvCommand.Put(request(index), KEY, BenchmarkData.writeValue(index));
  }

  private static NodeId id(int index) {
    return new NodeId(index);
  }

  private record Packet(NodeId from, PaxosMessage message) {}

  private static final class Cluster {
    private final long seed;
    private final DeterministicScheduler time;
    private final SimulatedNetwork<PaxosMessage> network;
    private final List<NodeId> members;
    private final PaxosQuorums quorums;
    private final Map<NodeId, PaxosNode> nodes = new HashMap<>();
    private final Map<NodeId, SimulatedDisk<PaxosRecord>> disks = new HashMap<>();
    private final Map<NodeId, DurableStore<PaxosRecord>> stores = new HashMap<>();
    private final Map<NodeId, KvStateMachine> machines = new HashMap<>();
    private final Map<NodeId, SimulatedNetwork<PaxosMessage>.Endpoint> endpoints = new HashMap<>();
    private final List<Packet> sent = new ArrayList<>();
    private final AtomicBoolean allowOtherCampaigns = new AtomicBoolean(true);

    Cluster(PaxosQuorums quorums) {
      this(quorums, 0, (a, b, message) -> List.of(1L));
    }

    Cluster(PaxosQuorums quorums, long seed, SimulatedNetwork.DeliveryPlan<PaxosMessage> plan) {
      this.quorums = quorums;
      this.seed = seed;
      time = new DeterministicScheduler(seed, 20000);
      members = IntStream.range(0, quorums.members()).mapToObj(PaxosSimulationTest::id).toList();
      network =
          new SimulatedNetwork<>(
              time,
              Set.copyOf(members),
              (from, to, message) -> {
                sent.add(new Packet(from, message));
                return plan.delays(from, to, message);
              });
      members.forEach(member -> disks.put(member, new SimulatedDisk<>(time, 16, 2, 4)));
    }

    PaxosSnapshot.Restored genesis() {
      return new PaxosSnapshot.Restored(
          new PaxosSnapshot.Frontier(0, 0), KvStateMachine.withGenesisPrefix(4));
    }

    void startAll() {
      members.forEach(member -> start(member.value(), genesis()));
    }

    void start(int value, PaxosSnapshot.Restored restored) {
      var member = id(value);
      var store = disks.get(member).open();
      stores.put(member, store);
      machines.put(member, restored.machine);
      var endpoint =
          network.open(
              member,
              (from, message) -> {
                if (nodes.get(member).receive(from, message)
                    != ProtocolRuntime.Submission.ACCEPTED) {
                  throw new RejectedExecutionException("Replica unavailable");
                }
              });
      endpoints.put(member, endpoint);
      var node =
          new PaxosNode(
              member,
              members,
              quorums,
              task -> time.schedule(0, task),
              task -> time.schedule(5, task),
              time,
              time,
              time.newRandomStream(),
              new PaxosNode.Timing(12, 73, 139, 55 + value * 40L),
              store,
              endpoint,
              restored,
              128,
              8,
              () -> value == 0 || allowOtherCampaigns.get());
      nodes.put(member, node);
      node.start();
    }

    void seed(int node, PaxosRecord... records) {
      var disk = disks.get(id(node));
      var store = disk.open();
      for (PaxosRecord record : records) {
        var write = store.appendAndSync(record).toCompletableFuture();
        advance(6);
        assertThat(write).isCompleted();
      }
      disk.crash();
    }

    void crash(int node) {
      var member = id(node);
      nodes.remove(member).abort(new IOException("Simulated crash"));
      endpoints.remove(member).close();
      disks.get(member).crash();
      stores.remove(member);
    }

    PaxosNode node(int index) {
      return nodes.get(id(index));
    }

    List<PaxosRecord> durable(int index) {
      return stores.get(id(index)).replay().toCompletableFuture().join();
    }

    List<Decision> decisions(int index) {
      return durable(index).stream()
          .filter(Decision.class::isInstance)
          .map(Decision.class::cast)
          .toList();
    }

    CompletableFuture<KvResult> propose(int index, KvCommand command) {
      return node(index).propose(command).toCompletableFuture();
    }

    void assertAgreed() {
      var values = new HashMap<Integer, Value>();
      for (NodeId member : nodes.keySet()) {
        assertThat(nodes.get(member).status().state())
            .as("seed %s, node %s", seed, member)
            .isEqualTo(ProtocolRuntime.State.RUNNING);
        for (Decision decision : decisions(member.value())) {
          Value value = decision.value();
          Value existing = values.putIfAbsent(value.slot(), value);
          if (existing != null) {
            assertThat(value.command())
                .as("seed %s slot %s", seed, value.slot())
                .isEqualTo(existing.command());
          }
        }
      }
    }

    void advance(long duration) {
      assertThat(time.runUntil(time.nanoTime() + duration, 100000).reachedDeadline()).isTrue();
    }

    void until(BooleanSupplier test, long deadline) {
      while (!test.getAsBoolean() && time.nanoTime() < deadline) {
        advance(1);
      }
      assertThat(test.getAsBoolean())
          .as(
              "seed %s deadline %s progress %s",
              seed, deadline, nodes.values().stream().map(PaxosNode::progress).toList())
          .isTrue();
    }
  }
}
