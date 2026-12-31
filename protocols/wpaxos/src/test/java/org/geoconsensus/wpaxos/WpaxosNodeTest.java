package org.geoconsensus.wpaxos;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.common.runtime.ProtocolRuntime;
import org.geoconsensus.common.time.DeterministicScheduler;
import org.geoconsensus.paxos.PaxosMessage;
import org.geoconsensus.paxos.PaxosRecord;
import org.geoconsensus.statemachine.KvStateMachine;
import org.geoconsensus.storage.SimulatedDisk;
import org.geoconsensus.transport.SimulatedNetwork;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class WpaxosNodeTest {
  @Test
  void simultaneousStealsWithDuplicateAndReorderedMessagesPreserveTheChosenPrefix() {
    for (int seed = 0; seed < Integer.getInteger("wpaxos.simulationSeeds", 24); seed++) {
      var disturbed = new AtomicBoolean();
      var random = new SplittableRandom(seed);
      var cluster =
          new Cluster((from, to, packet) ->
              !disturbed.get()
                  ? List.of(1L)
                  : switch (random.nextInt(5)) {
                    case 0 -> List.of(12L, 2L);
                    case 1 -> List.of();
                    default -> List.of(random.nextLong(1, 10));
                  });
      cluster.startAll();
      cluster.until(() -> cluster.nodes.stream().allMatch(node -> node.progress().ready()));
      int lost = seed % 3;
      var old = cluster.nodes.get(lost);
      var initial =
          old.propose(
                  new KvCommand.Put(
                      new RequestId(new ClientId("test"), 4),
                      BenchmarkData.key(0),
                      BenchmarkData.writeValue(7)))
              .toCompletableFuture();
      cluster.await(initial);
      assertThat(initial).isCompletedWithValue(KvResult.Put.OK);
      cluster.crash(lost);
      disturbed.set(true);
      var left = cluster.nodes.get((lost + 1) % 3);
      var right = cluster.nodes.get((lost + 2) % 3);
      var first = left.propose(get(0, 5)).toCompletableFuture();
      var second = right.propose(get(0, 6)).toCompletableFuture();
      cluster.advance(60);
      disturbed.set(false);
      cluster.until(() -> first.isDone() && second.isDone());
      var expected = new KvResult.Get(BenchmarkData.writeValue(7));
      for (var completed : List.of(first, second)) {
        if (!completed.isCompletedExceptionally()) {
          assertThat(completed).as("seed %s", seed).isCompletedWithValue(expected);
        }
      }
      var live = left.progress().keysOwned() > 0 ? left : right;
      var finalRead = live.propose(get(0, 7)).toCompletableFuture();
      cluster.await(finalRead);
      assertThat(finalRead).as("seed %s", seed).isCompletedWithValue(expected);
    }
  }

  @ParameterizedTest
  @EnumSource(PhaseOnePolicy.class)
  void wideningRetainsCompletedScansAndAdoptsPriorValues(PhaseOnePolicy policy) {
    var contacted = new ArrayList<Integer>();
    var cluster =
        new Cluster(
            (from, to, packet) -> {
              if (packet instanceof WpaxosPacket.ObjectMessage object
                  && object.message() instanceof PaxosMessage.Prepare prepare) {
                assertThat(prepare.ballot()).isEqualTo(new PaxosRecord.Ballot(1, new NodeId(3)));
                contacted.add(to.value());
                if (to.value() == 1) return List.of();
              }
              return List.of(1L);
            },
            2,
            new int[] {1, 1, 1, 1});
    cluster.policy = policy;
    cluster.startAll();
    cluster.until(() -> cluster.nodes.stream().allMatch(node -> node.progress().ready()));
    // Only the preferred voter in zone 2 has this earlier acceptance.
    var old =
        new KvCommand.Put(
            new RequestId(new ClientId("test"), 8),
            BenchmarkData.key(0),
            BenchmarkData.writeValue(8));
    var value = new PaxosRecord.Value(new PaxosRecord.Ballot(1, new NodeId(0)), 1, old);
    cluster
        .nodes
        .get(2)
        .receive(new NodeId(0), new WpaxosPacket.ObjectMessage(0, new PaxosMessage.Accept(value)));
    cluster.advance(6);
    var candidate = cluster.nodes.get(3);
    var read = candidate.propose(get(0, 9)).toCompletableFuture();
    int delay = policy == PhaseOnePolicy.EARLY_EXPANSION ? 30 : 120;
    cluster.advance(delay - 1);
    assertThat(contacted).containsOnly(1, 2);
    assertThat(candidate.progress().keysOwned()).isZero();
    int pages = java.util.Collections.frequency(contacted, 2);
    cluster.until(() -> candidate.progress().p1Expansions() == 1);
    assertThat(candidate.progress().p1ExpansionNanos()).isBetween((long) delay, delay + 9L);
    cluster.await(read);
    assertThat(contacted).contains(0);
    assertThat(java.util.Collections.frequency(contacted, 2)).isEqualTo(pages);
    assertThat(read).isCompletedWithValue(new KvResult.Get(old.value()));
    assertThat(candidate.progress().p1ExpandedCompleted()).isOne();
    assertThat(candidate.progress().p1HistoryRecovery()).isOne();
    assertThat(candidate.progress().p1FirstAccess()).isZero();
  }

  @Test
  void preemptionRetriesWithAllPeersAndDoesNotCarryAnInitialTimer() {
    var peers = new ArrayList<Integer>();
    var cluster =
        new Cluster((from, to, packet) -> {
          if (packet instanceof WpaxosPacket.ObjectMessage object
              && object.message() instanceof PaxosMessage.Prepare prepare) {
            if (prepare.ballot().counter() > 1) peers.add(to.value());
            return List.of();
          }
          return List.of(1L);
        });
    cluster.policy = PhaseOnePolicy.EARLY_EXPANSION;
    cluster.startAll();
    var node = cluster.nodes.getFirst();
    node.propose(get(0, 11));
    cluster.until(() -> node.progress().p1Prepares() > 0);
    node.receive(
        new NodeId(1),
        new WpaxosPacket.ObjectMessage(
            0, new PaxosMessage.Preempted(new PaxosRecord.Ballot(2, new NodeId(1)))));
    cluster.until(() -> !peers.isEmpty());
    assertThat(peers).containsExactlyInAnyOrder(1, 2);
    cluster.until(() -> node.progress().p1Abandoned() == 1);
    assertThat(node.progress().p1Preempted()).isOne();
    assertThat(node.progress().p1Retries()).isOne();
    assertThat(node.progress().p1PreferredStarts()).isOne();
    assertThat(node.progress().p1Expansions()).isZero();
    assertThat(node.progress().keysOwned()).isZero();
  }

  @Test
  void failedForwardDoesNotUseEarlyExpansionEvenWithNoLocalBallot() {
    var cluster = new Cluster();
    cluster.policy = PhaseOnePolicy.EARLY_EXPANSION;
    cluster.startAll();
    cluster.until(() -> cluster.nodes.stream().allMatch(node -> node.progress().ready()));
    cluster.crash(2);
    var node = cluster.nodes.getFirst();
    var read = node.proposeAfterForwardFailure(get(0, 9), new NodeId(2)).toCompletableFuture();
    cluster.await(read);
    assertThat(node.progress().p1ExpansionNanos()).isBetween(120L, 129L);
    assertThat(node.progress().p1Failover()).isOne();
  }

  @ParameterizedTest
  @EnumSource(PhaseOnePolicy.class)
  void simultaneousFirstAccessAndRestartPreserveTheChosenWrites(PhaseOnePolicy policy) {
    var cluster = new Cluster();
    cluster.policy = policy;
    cluster.startAll();
    cluster.until(() -> cluster.nodes.stream().allMatch(node -> node.progress().ready()));
    var firstWrite =
        new KvCommand.Put(
            new RequestId(new ClientId("test"), 55),
            BenchmarkData.key(0),
            BenchmarkData.writeValue(55));
    var secondWrite =
        new KvCommand.Put(
            new RequestId(new ClientId("test"), 56),
            BenchmarkData.key(0),
            BenchmarkData.writeValue(56));
    var left = cluster.nodes.get(0);
    var right = cluster.nodes.get(1);
    assertThat(left.ownerHint(firstWrite)).isNull();
    assertThat(right.ownerHint(secondWrite)).isNull();
    var first = left.propose(firstWrite).toCompletableFuture();
    var second = right.propose(secondWrite).toCompletableFuture();
    cluster.until(() -> first.isDone() && second.isDone());
    assertThat(List.of(first, second)).anyMatch(result -> !result.isCompletedExceptionally());
    cluster.until(() -> cluster.nodes.stream().allMatch(node -> node.progress().applied() > 0));

    var learner = cluster.nodes.get(2);
    var frontier = learner.frontier().toCompletableFuture();
    cluster.await(frontier);
    assertThat(frontier.join().get(0)).contains(1);
    cluster.crash(2);
    cluster.start(
        2, new WpaxosSnapshot.Restored(new int[3], 0, KvStateMachine.withGenesisPrefix(3)));
    var restarted = cluster.nodes.get(2);
    var read = restarted.propose(get(0, 57)).toCompletableFuture();
    cluster.await(read);
    assertThat(restarted.progress().p1PreferredStarts()).isZero();
    assertThat(read.join())
        .isIn(new KvResult.Get(firstWrite.value()), new KvResult.Get(secondWrite.value()));
  }

  @Test
  void acquiresOnFirstGetThenMovesTheKeyAfterDistinctForwardedDemand() {
    var cluster = new Cluster();
    cluster.startAll();
    cluster.until(() -> cluster.nodes.stream().allMatch(node -> node.progress().ready()));
    assertThat(cluster.nodes).allMatch(node -> node.progress().keysOwned() == 0);

    var initialOwner = new NodeId(0);
    var remote = new NodeId((initialOwner.value() + 1) % 3);
    var original = cluster.nodes.get(initialOwner.value());
    var replacement = cluster.nodes.get(remote.value());
    var same = get(0, 1);
    assertThat(original.ownerHint(same)).isNull();
    var firstRead = original.propose(same).toCompletableFuture();
    cluster.await(firstRead);
    assertThat(firstRead).isCompletedWithValue(new KvResult.Get(BenchmarkData.initialValue(0)));
    KvResult previous = firstRead.join();
    for (int retry = 0; retry < 5; retry++) {
      var read = original.propose(same, remote, false).toCompletableFuture();
      cluster.await(read);
      assertThat(read.join()).isInstanceOf(KvResult.Get.class);
      previous = read.join();
    }
    assertThat(original.progress().moves()).isZero();

    var second = original.propose(get(0, 2), remote, false).toCompletableFuture();
    var third = original.propose(get(0, 3), remote, false).toCompletableFuture();
    cluster.await(second);
    cluster.await(third);
    cluster.until(
        () -> replacement.progress().keysOwned() == 1 && original.progress().keysOwned() == 0);
    assertThat(replacement.ownerHint(get(0, 4))).isEqualTo(remote);
    var changed =
        new KvCommand.Put(
            new RequestId(new ClientId("test"), 4),
            BenchmarkData.key(0),
            BenchmarkData.writeValue(8));
    cluster.await(replacement.propose(changed).toCompletableFuture());
    var read = replacement.propose(same).toCompletableFuture();
    cluster.await(read);
    assertThat(read).isCompletedWithValue(previous);
    assertThat(original.progress().moves()).isOne();
  }

  @Test
  void survivingZonesAcquireAfterOwnerCrashAndRecoverLearnerFromSnapshot(@TempDir Path temp)
      throws Exception {
    var cluster = new Cluster();
    cluster.startAll();
    cluster.until(() -> cluster.nodes.stream().allMatch(node -> node.progress().ready()));
    int target = 0;
    var first = cluster.nodes.get(target);
    var old = get(0, 1);
    var value = first.propose(old).toCompletableFuture();
    cluster.await(value);
    var snapshot = temp.resolve("snap");
    cluster.await(first.snapshot(snapshot).toCompletableFuture());
    cluster.crash(target);

    int newOwner = (target + 1) % 3;
    var write =
        new KvCommand.Put(
            new RequestId(new ClientId("test"), 2),
            BenchmarkData.key(0),
            BenchmarkData.writeValue(3));
    var written = cluster.nodes.get(newOwner).propose(write).toCompletableFuture();
    cluster.await(written);
    assertThat(written).isCompletedWithValue(KvResult.Put.OK);

    cluster.start(target, WpaxosSnapshot.loadOrGenesis(snapshot, 3));
    cluster.until(() -> cluster.nodes.get(target).progress().applied() >= 2);
    assertThat(cluster.nodes.get(target).progress().keysOwned()).isZero();
    var retry = cluster.nodes.get(newOwner).propose(old).toCompletableFuture();
    cluster.await(retry);
    assertThat(retry).isCompletedWithValue(value.join());
    var latest = cluster.nodes.get(newOwner).propose(get(0, 3)).toCompletableFuture();
    cluster.await(latest);
    assertThat(latest).isCompletedWithValue(new KvResult.Get(write.value()));
  }

  @Test
  void lazyOwnershipRecoversThroughEverySingleRegionOutageInProductionGeometries() {
    for (int[] shape :
        List.of(
            new int[] {5, 5, 5, 5, 5},
            new int[] {3, 3, 3, 3, 3, 3, 3},
            new int[] {7, 7, 7},
            new int[] {3, 3, 5, 7, 7})) {
      int first = 0;
      for (int regionSize : shape) {
        var cluster = new Cluster((a, b, message) -> List.of(1L), 2, shape);
        cluster.startAll();
        var write =
            new KvCommand.Put(
                new RequestId(new ClientId("test"), 101),
                BenchmarkData.key(0),
                BenchmarkData.writeValue(101));
        var owner = cluster.nodes.get(first);
        var written = owner.propose(write).toCompletableFuture();
        cluster.await(written);
        assertThat(written).isCompletedWithValue(KvResult.Put.OK);
        for (int replica = first; replica < first + regionSize; replica++) {
          cluster.crash(replica);
        }
        var replacement = cluster.nodes.get(first == 0 ? regionSize : 0);
        var read =
            replacement
                .proposeAfterForwardFailure(get(0, 102), new NodeId(first))
                .toCompletableFuture();
        cluster.await(read);
        assertThat(read).isCompletedWithValue(new KvResult.Get(write.value()));
        first += regionSize;
      }
    }
  }

  @Test
  void servesDurableHistoryAndObservesAppliedStateWhileAnotherPromiseIsSyncing() {
    var replies = new ArrayList<WpaxosPacket>();
    var cluster =
        new Cluster(
            (from, to, packet) -> {
              if (from.value() == 0 && to.value() == 1) {
                replies.add(packet);
              }
              return List.of(1L);
            },
            40);
    cluster.startAll();
    cluster.until(() -> cluster.nodes.stream().allMatch(node -> node.progress().ready()));
    int key = 0;
    var receiver = cluster.nodes.get(0);
    var written = receiver.propose(get(key, 1)).toCompletableFuture();
    cluster.await(written);
    cluster.until(() -> receiver.progress().applied() == 1);
    var peer = new NodeId(1);
    replies.clear();

    assertThat(
            receiver.receive(
                peer,
                new WpaxosPacket.ObjectMessage(
                    1, new PaxosMessage.Prepare(new PaxosRecord.Ballot(20, peer), 0))))
        .isEqualTo(ProtocolRuntime.Submission.ACCEPTED);
    cluster.advance(1);
    var ordinary = receiver.frontier().toCompletableFuture();
    var observed = receiver.appliedThrough(Map.of(key, 1)).toCompletableFuture();
    receiver.receive(peer, new WpaxosPacket.ReadHistory(0));
    receiver.receive(peer, new WpaxosPacket.ObjectMessage(key, new PaxosMessage.Fetch(1)));
    cluster.advance(5);

    assertThat(ordinary).isNotDone();
    assertThat(observed).isCompletedWithValue(true);
    assertThat(replies).contains(new WpaxosPacket.History(0, new WpaxosPacket.Slot(key, 1)));
    assertThat(replies)
        .anyMatch(packet ->
            packet instanceof WpaxosPacket.ObjectMessage reply
                && reply.key() == key
                && reply.message() instanceof PaxosMessage.Learn);
    cluster.await(ordinary);
  }

  @Test
  void restartChecksTheOlderPrefixAfterProbingTheJournalSuffix() {
    var laterReads = 12;
    var recovering = new AtomicBoolean();
    var holdOldLearn = new AtomicBoolean(true);
    var scans = new ArrayList<Integer>();
    var firstProbeByPeer = new java.util.LinkedHashMap<NodeId, Integer>();
    var learner = new NodeId(2);
    int older = 0;
    int later = 1;
    var cluster =
        new Cluster((from, to, packet) -> {
          if (recovering.get()
              && from.equals(learner)
              && packet instanceof WpaxosPacket.ReadHistory read) {
            scans.add(read.after());
            firstProbeByPeer.putIfAbsent(to, read.after());
          }
          if (to.equals(learner)
              && packet instanceof WpaxosPacket.ObjectMessage object
              && object.key() == older
              && (object.message() instanceof PaxosMessage.Heartbeat
                  || holdOldLearn.get() && object.message() instanceof PaxosMessage.Learn)) {
            return List.of();
          }
          return List.of(1L);
        });
    cluster.startAll();
    cluster.until(() -> cluster.nodes.stream().allMatch(node -> node.progress().ready()));
    cluster.await(cluster.nodes.get(0).propose(get(older, 1)).toCompletableFuture());
    for (int slot = 1; slot <= laterReads; slot++) {
      cluster.await(cluster.nodes.get(1).propose(get(later, slot + 1)).toCompletableFuture());
    }
    cluster.until(() -> cluster.nodes.get(2).progress().applied() == laterReads);
    cluster.crash(2);
    recovering.set(true);
    holdOldLearn.set(false);
    cluster.start(
        2, new WpaxosSnapshot.Restored(new int[3], 0, KvStateMachine.withGenesisPrefix(3)));
    cluster.until(() -> cluster.nodes.get(2).progress().applied() == laterReads + 1);
    assertThat(scans).isNotEmpty().first().isEqualTo(laterReads);
    assertThat(scans).contains(0);
    assertThat(firstProbeByPeer.values()).containsExactly(laterReads, 0);
  }

  @Test
  void targetedActivityDeduplicatesAdmissionsAndExcludesLostOwnership() {
    for (boolean preempt : List.of(false, true)) {
      var cluster = new Cluster();
      cluster.trackOwnerRequests = true;
      cluster.startAll();
      cluster.until(() -> cluster.nodes.stream().allMatch(node -> node.progress().ready()));
      int key = 0;
      var owner = new NodeId(0);
      var replica = cluster.nodes.get(owner.value());
      var forwarded = new NodeId((owner.value() + 1) % 3);
      var command = get(key, 51);
      cluster.await(replica.propose(command).toCompletableFuture());
      cluster.await(replica.propose(command, forwarded, false).toCompletableFuture());
      cluster.await(replica.propose(get(key, 52)).toCompletableFuture());
      if (preempt) {
        replica.receive(
            forwarded,
            new WpaxosPacket.ObjectMessage(
                key, new PaxosMessage.Prepare(new PaxosRecord.Ballot(50, forwarded), 0)));
        cluster.until(() -> replica.progress().keysOwned() == 0);
      }
      var activity = replica.ownerActivity(cluster.time.nanoTime()).toCompletableFuture();
      cluster.await(activity);
      assertThat(activity.join().distinctRequests()).isEqualTo(preempt ? 0 : 2);
      assertThat(activity.join().ownedKeys())
          .containsExactlyElementsOf(preempt ? List.of() : List.of(key));
      var peer = cluster.nodes.get(forwarded.value());
      var proxy = peer.ownerActivity(cluster.time.nanoTime()).toCompletableFuture();
      cluster.await(proxy);
      assertThat(proxy.join().distinctRequests()).isZero();
    }
  }

  private static KvCommand get(int key, int index) {
    return new KvCommand.Get(new RequestId(new ClientId("test"), index), BenchmarkData.key(key));
  }

  private static final class Cluster {
    boolean trackOwnerRequests;
    PhaseOnePolicy policy = PhaseOnePolicy.EXISTING;
    final WpaxosQuorums quorum;
    final DeterministicScheduler time = new DeterministicScheduler(1, 20000);
    final SimulatedNetwork<WpaxosPacket> network;
    final List<WpaxosNode> nodes = new ArrayList<>();
    final List<SimulatedDisk<WpaxosStored>> disks = new ArrayList<>();
    final List<SimulatedNetwork<WpaxosPacket>.Endpoint> endpoints = new ArrayList<>();

    Cluster() {
      this((a, b, message) -> List.of(1L));
    }

    Cluster(SimulatedNetwork.DeliveryPlan<WpaxosPacket> delivery) {
      this(delivery, 2);
    }

    Cluster(SimulatedNetwork.DeliveryPlan<WpaxosPacket> delivery, long syncDelay) {
      this(delivery, syncDelay, new int[] {1, 1, 1});
    }

    Cluster(SimulatedNetwork.DeliveryPlan<WpaxosPacket> delivery, long syncDelay, int[] shape) {
      quorum = WpaxosQuorumsTest.quorums(shape);
      network = new SimulatedNetwork<>(time, quorum.members(), delivery);
      for (int index = 0; index < quorum.members().size(); index++) {
        nodes.add(null);
        endpoints.add(null);
        disks.add(new SimulatedDisk<>(time, 32, 1, syncDelay));
      }
    }

    void startAll() {
      for (int index = 0; index < quorum.members().size(); index++) {
        start(
            index, new WpaxosSnapshot.Restored(new int[3], 0, KvStateMachine.withGenesisPrefix(3)));
      }
    }

    void start(int at, WpaxosSnapshot.Restored snapshot) {
      NodeId id = new NodeId(at);
      var endpoint =
          network.open(
              id,
              (from, packet) -> {
                if (nodes.get(at).receive(from, packet) != ProtocolRuntime.Submission.ACCEPTED) {
                  throw new RejectedExecutionException("Replica unavailable");
                }
              });
      endpoints.set(at, endpoint);
      var node =
          new WpaxosNode(
              id,
              quorum,
              3,
              new WpaxosNode.Settings(
                  10, 70, 120, 128, 4, 12, 3, 1000, 1000, PhaseTwoStrategy.EARLY_FALLBACK, policy),
              task -> time.schedule(0, task),
              task -> time.schedule(2, task),
              time,
              time,
              time.newRandomStream(),
              disks.get(at).open(),
              endpoint,
              snapshot);
      if (trackOwnerRequests) {
        node.trackOwnerRequests();
      }
      nodes.set(at, node);
      node.start();
    }

    void crash(int at) {
      nodes.get(at).abort(new IOException("Simulated crash"));
      endpoints.get(at).close();
      disks.get(at).crash();
    }

    void await(CompletableFuture<?> value) {
      until(value::isDone);
    }

    void advance(long duration) {
      assertThat(time.runUntil(time.nanoTime() + duration, 10000).reachedDeadline()).isTrue();
    }

    void until(BooleanSupplier test) {
      long limit = time.nanoTime() + 1500;
      while (!test.getAsBoolean() && time.nanoTime() < limit) {
        advance(1);
      }
      assertThat(test.getAsBoolean())
          .as(
              "deadline %s, replicas %s",
              limit, nodes.stream().map(node -> List.of(node.progress(), node.status())).toList())
          .isTrue();
    }
  }
}
