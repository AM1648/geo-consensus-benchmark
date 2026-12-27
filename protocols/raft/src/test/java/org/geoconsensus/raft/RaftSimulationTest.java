package org.geoconsensus.raft;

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
import org.geoconsensus.common.runtime.ProtocolRuntime.Submission;
import org.geoconsensus.common.time.DeterministicScheduler;
import org.geoconsensus.raft.RaftMessage.Append;
import org.geoconsensus.raft.RaftMessage.Appended;
import org.geoconsensus.raft.RaftMessage.RequestVote;
import org.geoconsensus.raft.RaftMessage.TimeoutNow;
import org.geoconsensus.raft.RaftMessage.Vote;
import org.geoconsensus.raft.RaftRecord.Entry;
import org.geoconsensus.statemachine.KvStateMachine;
import org.geoconsensus.storage.DurableStore;
import org.geoconsensus.storage.SimulatedDisk;
import org.geoconsensus.transport.SimulatedNetwork;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RaftSimulationTest {
  private static final String KEY = BenchmarkData.key(0);
  private static final int SEEDS = Integer.getInteger("raft.simulationSeeds", 24);

  @Test
  void drainsAcceptedProposalsBeforeTransferAndDurablyElectsTheBestPeer() {
    var holdTarget = new AtomicBoolean();
    var cluster =
        new Cluster(
            3,
            0,
            (from, to, message) ->
                holdTarget.get()
                        && to.equals(id(2))
                        && message instanceof Append append
                        && append.entry() != null
                    ? List.of()
                    : List.of(1L));
    var enabled = new AtomicBoolean();
    // Both peers have the same score. The lower node ID wins the tie.
    cluster.geographic =
        new RaftNode.GeographicLeadership(
            Map.of(id(1), 10.0, id(2), 5.0, id(3), 5.0), enabled::get);
    cluster.startAll();
    cluster.runTo(170);
    holdTarget.set(true);
    var accepted = cluster.propose(1, put(1));
    cluster.runTo(178);
    enabled.set(true);
    cluster.runTo(192);
    var rejected = cluster.propose(1, put(2));
    cluster.runTo(193);
    assertThat(rejected)
        .failsWithin(java.time.Duration.ZERO)
        .withThrowableOfType(java.util.concurrent.ExecutionException.class)
        .withCauseInstanceOf(RaftNode.LeadershipException.class);
    assertThat(cluster.sent).noneMatch(packet -> packet.message() instanceof TimeoutNow);

    holdTarget.set(false);
    cluster.until(
        () -> cluster.sent.stream().anyMatch(p -> p.message() instanceof TimeoutNow), 220);
    long triggered = cluster.time.nanoTime();
    assertThat(cluster.stored(2, put(1))).isTrue();
    assertThat(accepted).isCompleted();
    cluster.runTo(triggered + 6);
    assertThat(cluster.sent).noneMatch(p -> p.from() == 2 && p.message() instanceof RequestVote);
    cluster.runTo(triggered + 7);
    assertThat(cluster.durable(2)).last().isEqualTo(new RaftRecord(2, id(2), 0, null));
    cluster.runTo(330);
    assertThat(cluster.lastSendingLeader()).isEqualTo(2);
    assertThat(cluster.sent)
        .filteredOn(p -> p.message() instanceof TimeoutNow)
        .singleElement()
        .satisfies(p -> assertThat(p.to()).isEqualTo(2));
    var retried = cluster.propose(2, put(1));
    cluster.runTo(400);
    assertThat(retried).isCompletedWithValue(accepted.join());
    assertThat(cluster.hashes()).hasSize(1);
    cluster.assertElectionSafetyAndLogMatching();
  }

  @Test
  void skipsUnreachableBestPeerAndCanOptimizeAgainAfterHealing() {
    var cluster = new Cluster(3);
    cluster.geographic =
        new RaftNode.GeographicLeadership(Map.of(id(1), 10.0, id(2), 5.0, id(3), 1.0), () -> true);
    cluster.network.setLinkBlocked(id(1), id(3), true);
    cluster.network.setLinkBlocked(id(2), id(3), true);
    cluster.startAll();
    cluster.runTo(200);
    assertThat(cluster.lastSendingLeader()).isEqualTo(2);
    assertThat(cluster.sent)
        .filteredOn(p -> p.message() instanceof TimeoutNow)
        .singleElement()
        .satisfies(p -> assertThat(p.to()).isEqualTo(2));
    cluster.network.setLinkBlocked(id(1), id(3), false);
    cluster.network.setLinkBlocked(id(2), id(3), false);
    cluster.runTo(500);
    assertThat(cluster.lastSendingLeader()).isEqualTo(3);
    cluster.assertElectionSafetyAndLogMatching();
  }

  @Test
  void lostPromptAbortsThePauseAndObservesCooldown() {
    var cluster =
        new Cluster(
            3, 0, (from, to, message) -> message instanceof TimeoutNow ? List.of() : List.of(1L));
    cluster.geographic =
        new RaftNode.GeographicLeadership(Map.of(id(1), 10.0, id(2), 5.0, id(3), 15.0), () -> true);
    cluster.startAll();
    cluster.until(
        () -> cluster.sent.stream().anyMatch(p -> p.message() instanceof TimeoutNow), 160);
    long triggered = cluster.time.nanoTime();
    var paused = cluster.propose(1, put(1));
    cluster.runTo(triggered + 1);
    assertThat(paused).isCompletedExceptionally();
    cluster.runTo(triggered + 66);
    var resumed = cluster.propose(1, put(2));
    cluster.runTo(triggered + 100);
    assertThat(resumed).isCompleted();
    assertThat(cluster.sent).filteredOn(p -> p.message() instanceof TimeoutNow).hasSize(1);
    cluster.assertElectionSafetyAndLogMatching();
  }

  @Test
  void failedTransferSelfVoteSyncCannotCampaignAndRestartCanCatchUp() {
    var enabled = new AtomicBoolean();
    var cluster = new Cluster(3);
    cluster.geographic =
        new RaftNode.GeographicLeadership(
            Map.of(id(1), 10.0, id(2), 5.0, id(3), 15.0), enabled::get);
    cluster.startAll();
    cluster.runTo(170);
    cluster.nodes.get(2).disk.failNextSync();
    enabled.set(true);
    cluster.runTo(250);
    assertThat(cluster.node(2).status().state()).isEqualTo(ProtocolRuntime.State.FAILED);
    assertThat(cluster.sent).noneMatch(p -> p.from() == 2 && p.message() instanceof RequestVote);
    enabled.set(false);
    cluster.crash(2);
    cluster.start(2);
    cluster.runTo(251);
    assertThat(cluster.durable(2)).allMatch(record -> record.term() == 1);
    var result = cluster.propose(1, put(1));
    cluster.runTo(350);
    assertThat(result).isCompleted();
    assertThat(cluster.hashes()).hasSize(1);
    cluster.assertElectionSafetyAndLogMatching();
  }

  @Test
  void staleAndUnscopedPromptsCannotInterfereWithAConcurrentElection() {
    var cluster = new Cluster(3);
    cluster.geographic =
        new RaftNode.GeographicLeadership(
            Map.of(id(1), 10.0, id(2), 5.0, id(3), 15.0), () -> false);
    cluster.start(2);
    cluster.listen(1);
    cluster.listen(3);
    cluster.deliver(1, 2, new Append(1, 1, 0, 0, new Entry(1, null), 1));
    cluster.runTo(30);
    cluster.deliver(3, 2, new TimeoutNow(1, 1, 1));
    cluster.deliver(1, 2, new TimeoutNow(1, 2, 1));
    cluster.deliver(1, 2, new TimeoutNow(9, 1, 9));
    cluster.runTo(40);
    assertThat(cluster.durable(2)).allMatch(record -> record.term() == 1);

    cluster.deliver(1, 2, new TimeoutNow(1, 1, 1));
    cluster.deliver(1, 2, new TimeoutNow(1, 1, 1));
    cluster.deliver(3, 2, new RequestVote(2, 1, 1));
    cluster.runTo(65);
    assertThat(cluster.durable(2)).last().isEqualTo(new RaftRecord(2, id(2), 0, null));
    assertThat(cluster.sent).filteredOn(p -> p.message() instanceof RequestVote).hasSize(2);
    assertThat(cluster.sent).anyMatch(p -> p.to() == 3 && p.message().equals(new Vote(2, false)));
    cluster.deliver(3, 2, new RequestVote(3, 1, 1));
    cluster.deliver(1, 2, new TimeoutNow(1, 1, 1));
    cluster.runTo(80);
    assertThat(cluster.durable(2)).last().isEqualTo(new RaftRecord(3, id(3), 0, null));
    assertThat(cluster.sent).filteredOn(p -> p.message() instanceof RequestVote).hasSize(2);
  }

  @Test
  void doesNotCampaignBeforeSelfVoteSync() {
    var cluster = new Cluster(3);
    cluster.startAll();

    cluster.runTo(55);
    assertThat(cluster.sent).isEmpty();
    assertThat(cluster.durable(1)).isEmpty();

    cluster.runTo(56);
    assertThat(cluster.durable(1)).containsExactly(new RaftRecord(1, id(1), 0, null));
    assertThat(cluster.sent)
        .hasSize(2)
        .allMatch(packet ->
            packet.from() == 1 && packet.message() instanceof RequestVote vote && vote.term() == 1);
  }

  @Test
  void duplicateVotesDoNotElectLeader() {
    var cluster = new Cluster(5);
    cluster.start(1);
    cluster.listen(2);
    cluster.listen(3);
    cluster.runTo(57);
    cluster.deliver(2, 1, new Vote(1, true));
    cluster.deliver(2, 1, new Vote(1, true));
    cluster.runTo(60);
    assertThat(cluster.sent).noneMatch(packet -> packet.message() instanceof Append);

    cluster.deliver(3, 1, new Vote(1, true));
    cluster.runTo(67);
    assertThat(cluster.sent).anyMatch(packet -> packet.message() instanceof Append);
  }

  @Test
  void doesNotVoteDifferentlyAfterRestart() {
    var cluster = new Cluster(3);
    cluster.start(1);
    cluster.listen(2);
    cluster.listen(3);
    cluster.deliver(2, 1, new RequestVote(7, 0, 0));

    cluster.runTo(11);
    assertThat(cluster.sent).isEmpty();
    cluster.runTo(12);
    assertThat(cluster.sent)
        .anyMatch(packet -> packet.to() == 2 && packet.message().equals(new Vote(7, true)));
    assertThat(cluster.durable(1)).hasSize(2).last().isEqualTo(new RaftRecord(7, id(2), 0, null));

    cluster.crash(1);
    cluster.start(1);
    cluster.deliver(3, 1, new RequestVote(7, 0, 0));
    cluster.deliver(2, 1, new RequestVote(7, 0, 0));
    cluster.runTo(20);
    assertThat(cluster.sent)
        .anyMatch(packet -> packet.to() == 3 && packet.message().equals(new Vote(7, false)));
    assertThat(
            cluster.sent.stream()
                .filter(packet -> packet.to() == 2 && packet.message().equals(new Vote(7, true))))
        .hasSize(2);
    assertThat(cluster.durable(1)).hasSize(2);
  }

  @Test
  void discardsRejectionForAnEarlierTermWithTheSameRequestId() {
    var cluster = new Cluster(3);
    cluster.seed(1, new RaftRecord(1, id(1), 1, new Entry(1, put(1))));
    cluster.start(1);
    cluster.listen(2);
    cluster.runTo(63);
    cluster.deliver(2, 1, new Vote(2, true));
    cluster.runTo(70);
    var probe =
        cluster.sent.stream()
            .filter(packet -> packet.to() == 2 && packet.message() instanceof Append)
            .map(packet -> (Append) packet.message())
            .findFirst()
            .orElseThrow();
    assertThat(probe.previousIndex()).isOne();

    cluster.deliver(2, 1, new Appended(2, 1, probe.requestId(), false));
    cluster.runTo(72);
    assertThat(cluster.sent)
        .noneMatch(
            packet -> packet.message() instanceof Append append && append.previousIndex() == 0);

    cluster.deliver(2, 1, new Appended(2, 2, probe.requestId(), false));
    cluster.runTo(74);
    assertThat(cluster.sent)
        .anyMatch(packet ->
            packet.message() instanceof Append append
                && append.previousIndex() == 0
                && new Entry(1, put(1)).equals(append.entry()));
  }

  @Test
  void failsPendingProposalWhenEventLoopRejectsDelivery() {
    var cluster = new Cluster(3);
    cluster.startAll();
    cluster.runTo(170);
    var result = cluster.propose(1, put(1));
    cluster.runTo(170);
    assertThat(result).isNotDone();

    cluster.nodes.get(1).rejectDelivery = true;
    cluster.runTo(190);

    var status = cluster.node(1).status();
    assertThat(status.failure()).isInstanceOf(RejectedExecutionException.class);
    assertThat(result).isCompletedExceptionally();
    assertThat(cluster.machine(1).appliedRequestCount()).isZero();
  }

  @Test
  void boundsIntakeWhileWaitingForStorage() {
    var cluster = new Cluster(3);
    cluster.start(1);
    cluster.deliver(2, 1, new RequestVote(1, 0, 0));
    cluster.runTo(0);

    for (int i = 0; i < 64; i++) {
      cluster.deliver(3, 1, new Vote(1, false));
    }
    cluster.runTo(0);
    assertThat(cluster.node(1).receive(id(3), new Vote(1, false))).isEqualTo(Submission.OVERLOADED);

    cluster.runTo(12);
    cluster.deliver(3, 1, new Vote(1, false));
    assertThat(cluster.node(1).status().state()).isEqualTo(ProtocolRuntime.State.RUNNING);
  }

  @Test
  void rejectsCandidateWithOlderLog() {
    var cluster = new Cluster(3);
    cluster.seed(1, new RaftRecord(4, id(1), 1, new Entry(4, put(1))));
    cluster.start(1);
    cluster.listen(2);
    cluster.listen(3);

    cluster.deliver(2, 1, new RequestVote(5, 10, 3));
    cluster.runTo(20);
    assertThat(cluster.sent)
        .anyMatch(packet -> packet.to() == 2 && packet.message().equals(new Vote(5, false)));
    cluster.deliver(3, 1, new RequestVote(5, 1, 4));
    cluster.runTo(30);
    assertThat(cluster.sent)
        .anyMatch(packet -> packet.to() == 3 && packet.message().equals(new Vote(5, true)));
    assertThat(cluster.machine(1).appliedRequestCount()).isZero();
  }

  @Test
  void electsAndExecutesOnlyAfterDurableMajority() {
    var cluster = new Cluster(3);
    cluster.startAll();
    cluster.runTo(170);
    KvCommand put = put(1);
    var result = cluster.propose(1, put);

    cluster.runTo(175);
    assertThat(cluster.stored(1, put)).isFalse();
    assertThat(cluster.sent)
        .noneMatch(packet ->
            packet.message() instanceof Append append
                && append.entry() != null
                && put.equals(append.entry().command()));

    cluster.until(() -> cluster.stored(1, put), 190);
    assertThat(result).isNotDone();
    assertThat(cluster.stored(2, put) || cluster.stored(3, put)).isFalse();

    cluster.until(() -> cluster.stored(2, put) || cluster.stored(3, put), 215);
    assertThat(result).isNotDone();
    assertThat(cluster.machine(1).appliedRequestCount()).isZero();

    cluster.until(result::isDone, 250);
    assertThat(result).isCompletedWithValue(KvResult.Put.OK);
    assertThat(cluster.machine(1).appliedRequestCount()).isOne();
    cluster.runTo(300);
    var timing = cluster.node(1).progress();
    assertThat(timing.proposalCommitCount()).isOne();
    assertThat(timing.commitExecutionCount()).isOne();
    assertThat(timing.proposalCommitNanos()).isPositive();
    assertThat(timing.commitExecutionNanos()).isPositive();
    assertThat(cluster.hashes()).hasSize(1);
  }

  @Test
  void exactRetriesShareOneDurableProposalWhileCallerCancellationRemainsLocal() {
    var delayed = new AtomicBoolean();
    var cluster =
        new Cluster(
            3,
            0,
            (source, destination, message) ->
                delayed.get() && destination.equals(id(1)) && message instanceof Appended
                    ? List.of(20L)
                    : List.of(1L));
    cluster.startAll();
    cluster.runTo(170);
    int before = cluster.node(1).progress().lastIndex();
    delayed.set(true);

    var original = cluster.propose(1, put(1));
    cluster.until(() -> cluster.stored(1, put(1)), 190);
    assertThat(original.cancel(false)).isTrue();
    var retry = cluster.propose(1, put(1));
    var duplicate = cluster.propose(1, put(1));
    assertThat(retry).isNotDone();

    cluster.until(retry::isDone, 250);
    assertThat(retry).isCompletedWithValue(KvResult.Put.OK);
    assertThat(duplicate).isCompletedWithValue(KvResult.Put.OK);
    assertThat(cluster.node(1).progress().lastIndex()).isEqualTo(before + 1);
    assertThat(cluster.machine(1).appliedRequestCount()).isOne();
  }

  @Test
  void pipelinesEntriesWithinTheWindowBeforeReceivingDurableReplies() {
    var delayReplies = new AtomicBoolean();
    var cluster =
        new Cluster(
            3,
            0,
            (source, destination, message) ->
                List.of(delayReplies.get() && message instanceof Appended ? 40L : 1L));
    cluster.startAll();
    cluster.runTo(200);
    delayReplies.set(true);
    var proposals =
        IntStream.rangeClosed(1, 6).mapToObj(index -> cluster.propose(1, put(index))).toList();
    cluster.runTo(238);

    assertThat(
            cluster.sent.stream()
                .filter(packet ->
                    packet.to() == 2
                        && packet.message() instanceof Append append
                        && append.entry() != null
                        && append.entry().command() != null)
                .map(Packet::message)
                .distinct())
        .hasSize(RaftNode.REPLICATION_WINDOW);
    assertThat(proposals).allSatisfy(proposal -> assertThat(proposal).isNotDone());

    cluster.runTo(410);
    assertThat(proposals)
        .allSatisfy(proposal -> assertThat(proposal).isCompletedWithValue(KvResult.Put.OK));
    assertThat(cluster.hashes()).hasSize(1);
  }

  @Test
  void leaderExposesAnOrderedGroupOnlyAfterTheWholeFenceIsDurable() {
    var cluster = new Cluster(3);
    cluster.startAll();
    cluster.runTo(200);
    cluster.propose(1, put(1));
    var second = cluster.propose(1, put(2));
    var third = cluster.propose(1, put(3));

    cluster.runTo(214);
    assertThat(cluster.stored(1, put(2))).isTrue();
    assertThat(cluster.stored(1, put(3))).isFalse();
    assertThat(cluster.node(1).progress().lastIndex()).isEqualTo(2);
    assertThat(second).isNotDone();
    assertThat(third).isNotDone();

    cluster.runTo(300);
    assertThat(second).isCompletedWithValue(KvResult.Put.OK);
    assertThat(third).isCompletedWithValue(KvResult.Put.OK);
    assertThat(cluster.hashes()).hasSize(1);
  }

  @ParameterizedTest
  @ValueSource(ints = {4, 8, 16, 32, 64})
  void followerDoesNotAcknowledgeAQueuedPrefixAfterItsSyncFails(int window) {
    var cluster = new Cluster(3);
    cluster.window = window;
    cluster.start(2);
    cluster.listen(1);
    var first = new Append(1, 1, 0, 0, new Entry(1, put(1)), 0);
    var second = new Append(1, 2, 1, 1, new Entry(1, put(2)), 0);
    var third = new Append(1, 3, 2, 1, new Entry(1, put(3)), 0);
    cluster.deliver(1, 2, first);
    cluster.deliver(1, 2, second);
    cluster.deliver(1, 2, third);
    cluster.runTo(16);
    cluster.nodes.get(2).disk.failNextSync();
    cluster.runTo(35);
    assertThat(cluster.sent)
        .noneMatch(packet ->
            packet.message() instanceof Appended ack && ack.success() && ack.requestId() >= 2);
    assertThat(cluster.node(2).status().state()).isEqualTo(ProtocolRuntime.State.FAILED);
    cluster.crash(2);
    assertThat(cluster.nodes.get(2).disk.open().replay().toCompletableFuture().join())
        .extracting(RaftRecord::index)
        .containsExactly(0, 1);
  }

  @Test
  void repairsConflictingSuffixAfterPartition() {
    var cluster = new Cluster(3);
    cluster.startAll();
    cluster.runTo(200);
    cluster.isolateFirst(true);

    var isolated = cluster.propose(1, put(1));
    cluster.runTo(260);
    assertThat(cluster.stored(1, put(1))).isTrue();
    assertThat(isolated).isNotDone();

    cluster.runTo(400);
    var replacement = cluster.propose(2, put(2));
    cluster.until(replacement::isDone, 500);
    assertThat(replacement).isCompletedWithValue(KvResult.Put.OK);
    assertThat(isolated).isNotDone();

    cluster.isolateFirst(false);
    cluster.runTo(650);
    assertThat(isolated).isCompletedExceptionally();
    assertThat(cluster.hashes()).hasSize(1);
    assertThat(cluster.machine(1).appliedRequestCount()).isOne();
    assertThat(cluster.durable(1))
        .anyMatch(record -> record.index() == 2 && record.entry().term() > 1);
    var read = cluster.propose(2, get(3));
    cluster.until(read::isDone, 800);
    assertThat(read).isCompletedWithValue(new KvResult.Get(BenchmarkData.writeValue(2)));
  }

  @Test
  void skipsMissingSuffixWhenAReplicaReturnsWithAShortLog() {
    var cluster = new Cluster(3);
    var records =
        java.util.stream.IntStream.rangeClosed(1, 45)
            .mapToObj(index -> new RaftRecord(1, id(1), index, new Entry(1, put(index))))
            .toArray(RaftRecord[]::new);
    cluster.seed(1, records);
    cluster.seed(2, records);
    cluster.seed(3, records[0], records[1]);
    cluster.startAll();
    cluster.until(
        () ->
            cluster.sent.stream()
                .anyMatch(packet ->
                    packet.to() == 3
                        && packet.message() instanceof Append append
                        && append.previousIndex() == 2
                        && append.entry() != null),
        cluster.time.nanoTime() + 180);
    assertThat(cluster.sent)
        .anyMatch(packet ->
            packet.from() == 3
                && packet.message() instanceof Appended reply
                && reply.nextIndexHint() == 3
                && !reply.success());
    cluster.until(
        () -> cluster.node(3).progress().applied() >= records.length,
        cluster.time.nanoTime() + 600);
    assertThat(cluster.machine(3).appliedRequestCount()).isEqualTo(records.length);
  }

  @Test
  void heartbeatCannotCommitAnUnmatchedSuffix() {
    var cluster = new Cluster(3);
    cluster.seed(
        1,
        new RaftRecord(1, id(1), 1, new Entry(1, put(1))),
        new RaftRecord(1, id(1), 2, new Entry(1, put(2))));
    cluster.start(1);
    cluster.listen(2);

    cluster.deliver(2, 1, new Append(2, 1, 1, 1, null, 2));
    cluster.runTo(30);
    assertThat(cluster.machine(1).appliedRequestCount()).isOne();
    assertThat(cluster.durable(1)).hasSize(3);
    assertThat(cluster.sent)
        .anyMatch(packet -> packet.message().equals(new Appended(2, 2, 1, true)));

    cluster.deliver(2, 1, new Append(2, 2, 1, 1, new Entry(2, put(3)), 2));
    cluster.runTo(36);
    assertThat(cluster.machine(1).appliedRequestCount()).isOne();
    cluster.runTo(45);
    assertThat(cluster.machine(1).appliedRequestCount()).isEqualTo(2);
    assertThat(cluster.durable(1))
        .last()
        .isEqualTo(new RaftRecord(2, null, 2, new Entry(2, put(3))));
  }

  @Test
  void doesNotCommitEarlierTermByCountingReplicas() {
    var dropCurrentTerm = new AtomicBoolean(true);
    var cluster =
        new Cluster(
            3,
            0,
            (source, destination, message) ->
                dropCurrentTerm.get()
                        && message instanceof Append append
                        && append.entry() != null
                        && append.entry().term() == append.term()
                    ? List.of()
                    : List.of(1L));
    cluster.seed(1, new RaftRecord(1, id(1), 1, new Entry(1, put(1))));
    cluster.startAll();
    cluster.runTo(160);

    assertThat(cluster.stored(2, put(1))).isTrue();
    assertThat(cluster.stored(3, put(1))).isTrue();
    for (int i = 1; i <= 3; i++) {
      assertThat(cluster.machine(i).appliedRequestCount()).isZero();
    }

    dropCurrentTerm.set(false);
    cluster.runTo(275);
    assertThat(cluster.hashes()).hasSize(1);
    assertThat(cluster.machine(1).appliedRequestCount()).isOne();
  }

  @ParameterizedTest
  @ValueSource(ints = {4, 8, 16, 32, 64})
  void failedSyncCannotAcknowledgeAProposal(int window) {
    var cluster = new Cluster(3);
    cluster.window = window;
    cluster.startAll();
    cluster.runTo(170);
    cluster.network.setLinkBlocked(id(1), id(3), true);
    cluster.nodes.get(2).disk.failNextSync();

    var first = cluster.propose(1, put(1));
    cluster.runTo(210);
    assertThat(cluster.node(2).status().state()).isEqualTo(ProtocolRuntime.State.FAILED);
    assertThat(cluster.stored(1, put(1))).isTrue();
    assertThat(first).isNotDone();
    assertThat(cluster.machine(1).appliedRequestCount()).isZero();

    var retry = cluster.propose(1, put(1));
    cluster.nodes.get(1).disk.failNextSync();
    var second = cluster.propose(1, put(2));
    cluster.runTo(225);
    assertThat(cluster.node(1).status().state()).isEqualTo(ProtocolRuntime.State.FAILED);
    assertThat(first).isCompletedExceptionally();
    assertThat(retry).isCompletedExceptionally();
    assertThat(second).isCompletedExceptionally();
    assertThat(cluster.machine(1).appliedRequestCount()).isZero();
  }

  @Test
  void restartsFromDurableLogAndRebuildsCachedReadResult() {
    var cluster = new Cluster(3);
    cluster.startAll();
    cluster.runTo(170);
    var original = get(2);
    var writesAndRead =
        List.of(
            cluster.propose(1, put(1)), cluster.propose(1, original), cluster.propose(1, put(3)));
    cluster.until(() -> writesAndRead.stream().allMatch(CompletableFuture::isDone), 450);
    assertThat(writesAndRead.get(1))
        .isCompletedWithValue(new KvResult.Get(BenchmarkData.writeValue(1)));
    cluster.runTo(500);
    String expected = cluster.machine(1).stateHash();
    assertThat(cluster.hashes()).containsExactly(expected);

    for (int i = 1; i <= 3; i++) {
      cluster.crash(i);
    }
    cluster.startAll();
    cluster.runTo(530);
    assertThat(cluster.machine(1).appliedRequestCount()).isZero();
    cluster.runTo(725);
    assertThat(cluster.hashes()).containsExactly(expected);
    var retry = cluster.propose(1, original);
    cluster.until(retry::isDone, 900);
    assertThat(retry).isCompletedWithValue(new KvResult.Get(BenchmarkData.writeValue(1)));
    assertThat(cluster.machine(1).appliedRequestCount()).isEqualTo(3);
  }

  @Test
  void snapshotsAnAppliedCutAndReplaysLaterEntries(@TempDir Path directory) throws Exception {
    var cluster = new Cluster(1);
    cluster.startAll();
    cluster.runTo(170);
    var first = cluster.propose(1, put(1));
    cluster.until(first::isDone, 200);

    var historical = get(2);
    var firstRead = cluster.propose(1, historical);
    cluster.until(() -> cluster.stored(1, historical), 230);
    assertThat(firstRead).isNotDone();
    Path file = directory.resolve("raft.snapshot");
    var snapshot = cluster.node(1).snapshot(file).toCompletableFuture();
    var later = cluster.propose(1, put(3));
    cluster.until(() -> snapshot.isDone() && later.isDone(), 320);
    assertThat(snapshot).isCompletedWithValue(null);
    assertThat(later).isCompletedWithValue(KvResult.Put.OK);

    var restored = RaftSnapshot.loadOrGenesis(file);
    assertThat(restored.machine.appliedRequestCount()).isEqualTo(2);
    assertThat(restored.frontier.index()).isEqualTo(3); // no-op, PUT, GET
    assertThat(restored.frontier.sequence()).isGreaterThanOrEqualTo(restored.frontier.index());
    cluster.crash(1);
    cluster.start(1, restored);
    cluster.runTo(420);
    assertThat(cluster.machine(1).appliedRequestCount()).isEqualTo(3);
    var retry = cluster.propose(1, historical);
    var latest = cluster.propose(1, get(4));
    cluster.until(() -> retry.isDone() && latest.isDone(), 500);
    assertThat(retry).isCompletedWithValue(new KvResult.Get(BenchmarkData.writeValue(1)));
    assertThat(latest).isCompletedWithValue(new KvResult.Get(BenchmarkData.writeValue(3)));
  }

  @Test
  void rejectsAWalThatDisagreesWithTheSnapshotFrontier() {
    var original = new RaftRecord(1, id(1), 1, new Entry(1, put(1)));
    var replacement = new RaftRecord(2, id(1), 1, new Entry(2, put(2)));
    for (var frontier :
        List.of(
            new RaftSnapshot.Frontier(1, 2, 1),
            new RaftSnapshot.Frontier(1, 1, 1),
            new RaftSnapshot.Frontier(1, 1, 3))) {
      var cluster = new Cluster(1);
      cluster.seed(1, original, replacement);
      var machine = KvStateMachine.withGenesisPrefix(2);
      machine.apply(put(1));
      cluster.start(1, new RaftSnapshot.Restored(frontier, machine));
      cluster.runTo(25);
      assertThat(cluster.node(1).ready().toCompletableFuture()).isCompletedExceptionally();
      assertThat(cluster.node(1).status().state()).isEqualTo(ProtocolRuntime.State.FAILED);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {4, 8, 16, 32, 64})
  void catchesUpAcrossSeededLossDuplicateAndReorderedDelivery(int window) {
    for (int seed = 0; seed < (window == 4 ? SEEDS : Math.min(SEEDS, 8)); seed++) {
      var random = new SplittableRandom(seed);
      var lossy = new AtomicBoolean(true);
      int size = 3 + 2 * (seed % 3);
      var cluster =
          new Cluster(
              size,
              seed,
              (source, destination, message) -> {
                if (!lossy.get() || message instanceof RequestVote || message instanceof Vote) {
                  return List.of(1L);
                }
                return switch (random.nextInt(5)) {
                  case 0 -> List.of();
                  case 1 -> List.of(19L, 1L);
                  case 2 -> List.of(25L);
                  default -> List.of(1L);
                };
              });
      cluster.window = window;
      cluster.startAll();
      cluster.runTo(200);
      var results =
          IntStream.rangeClosed(1, window == 4 ? 4 : 12)
              .mapToObj(index -> cluster.propose(1, put(index)))
              .toList();
      cluster.runTo(330);
      lossy.set(false);
      cluster.runTo(700);
      if (window == 4) {
        assertThat(results)
            .as("seed %s, %s members, last packets %s", seed, size, cluster.tail())
            .allSatisfy(result -> assertThat(result).isCompletedWithValue(KvResult.Put.OK));
      } else {
        for (var result : results) {
          assertThat(result).isDone();
          if (result.isCompletedExceptionally()) {
            org.assertj.core.api.Assertions.assertThatThrownBy(result::join)
                .hasCauseInstanceOf(RaftNode.LeadershipException.class);
          } else {
            assertThat(result).isCompletedWithValue(KvResult.Put.OK);
          }
        }
        // An election during the burst may leave a proposal's outcome unknown. Retry the
        // same logical IDs after delivery stabilizes, then check convergence and deduplication.
        int leader = cluster.lastSendingLeader();
        var retries =
            IntStream.rangeClosed(1, 12)
                .mapToObj(index -> cluster.propose(leader, put(index)))
                .toList();
        cluster.until(() -> retries.stream().allMatch(CompletableFuture::isDone), 1400);
        assertThat(retries)
            .allSatisfy(result -> assertThat(result).isCompletedWithValue(KvResult.Put.OK));
        cluster.runTo(1550);
        for (NodeId member : cluster.members) {
          assertThat(cluster.machine(member.value()).appliedRequestCount()).isEqualTo(12);
        }
        cluster.assertElectionSafetyAndLogMatching();
      }
      assertThat(cluster.hashes()).as("seed %s, %s members", seed, size).hasSize(1);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {4, 8, 16, 32, 64})
  void preservesCommittedPrefixAcrossSeededPartitionsAndCrashes(int window) {
    for (int seed = 0; seed < (window == 4 ? SEEDS : Math.min(SEEDS, 8)); seed++) {
      var random = new SplittableRandom(seed);
      var lossy = new AtomicBoolean();
      var cluster =
          new Cluster(
              3 + 2 * (seed % 3),
              seed,
              (source, destination, message) -> {
                if (!lossy.get()) {
                  return List.of(1L);
                }
                return switch (random.nextInt(5)) {
                  case 0 -> List.of();
                  case 1 -> List.of(17L, 1L);
                  default -> List.of(random.nextLong(1, 7));
                };
              });
      cluster.window = window;
      cluster.startAll();
      cluster.runTo(180);
      var first = cluster.propose(1, put(1));
      var originalRead = cluster.propose(1, get(2));
      cluster.until(() -> first.isDone() && originalRead.isDone(), 340);
      assertThat(first)
          .as("seed %s trace %s", seed, cluster.tail())
          .isCompletedWithValue(KvResult.Put.OK);
      assertThat(originalRead).isCompletedWithValue(new KvResult.Get(BenchmarkData.writeValue(1)));

      cluster.isolateFirst(true);
      var uncertain = cluster.propose(1, put(3));
      cluster.runTo(cluster.time.nanoTime() + random.nextInt(2, 14));
      assertThat(uncertain).isNotDone();
      cluster.crash(1);
      lossy.set(true);
      cluster.runTo(500);
      lossy.set(false);
      cluster.runTo(850);
      int newLeader = cluster.lastSendingLeader();
      assertThat(newLeader).isNotEqualTo(1);
      var latest = cluster.propose(newLeader, get(4));
      var replacement = cluster.propose(newLeader, put(5));
      var retry = cluster.propose(newLeader, get(2));
      cluster.until(() -> latest.isDone() && replacement.isDone() && retry.isDone(), 1100);
      assertThat(latest)
          .as("seed %s trace %s", seed, cluster.tail())
          .isCompletedWithValue(new KvResult.Get(BenchmarkData.writeValue(1)));
      assertThat(replacement).isCompletedWithValue(KvResult.Put.OK);
      assertThat(retry).isCompletedWithValue(new KvResult.Get(BenchmarkData.writeValue(1)));

      cluster.start(1);
      cluster.isolateFirst(false);
      cluster.runTo(1400);
      assertThat(cluster.hashes()).as("seed %s trace %s", seed, cluster.tail()).hasSize(1);
      cluster.assertElectionSafetyAndLogMatching();
    }
  }

  private static NodeId id(int value) {
    return new NodeId(value);
  }

  private static RequestId request(long sequence) {
    return new RequestId(new ClientId("test"), sequence);
  }

  private static KvCommand.Put put(long sequence) {
    return new KvCommand.Put(request(sequence), KEY, BenchmarkData.writeValue(sequence));
  }

  private static KvCommand.Get get(long sequence) {
    return new KvCommand.Get(request(sequence), KEY);
  }

  private record Packet(long time, int from, int to, RaftMessage message) {}

  private static final class Replica {
    private final SimulatedDisk<RaftRecord> disk;
    private SimulatedNetwork<RaftMessage>.Endpoint endpoint;
    private DurableStore<RaftRecord> store;
    private KvStateMachine machine;
    private RaftNode node;
    private boolean rejectDelivery;

    Replica(DeterministicScheduler scheduler) {
      disk = new SimulatedDisk<>(scheduler, 16, 2, 4);
    }
  }

  private static final class Cluster {
    private final List<NodeId> members;
    private final DeterministicScheduler time;
    private final Map<Integer, Replica> nodes = new HashMap<>();
    private final List<Packet> sent = new ArrayList<>();
    private final SimulatedNetwork<RaftMessage> network;
    private final long seed;
    private int window = 4;
    private RaftNode.GeographicLeadership geographic;

    Cluster(int size) {
      this(size, 0, (source, destination, message) -> List.of(1L));
    }

    Cluster(int size, long seed, SimulatedNetwork.DeliveryPlan<RaftMessage> delivery) {
      this.seed = seed;
      time = new DeterministicScheduler(seed, 10_000);
      members = IntStream.rangeClosed(1, size).mapToObj(RaftSimulationTest::id).toList();
      for (NodeId member : members) {
        nodes.put(member.value(), new Replica(time));
      }
      network =
          new SimulatedNetwork<>(
              time,
              Set.copyOf(members),
              (from, to, message) -> {
                sent.add(new Packet(time.nanoTime(), from.value(), to.value(), message));
                return delivery.delays(from, to, message);
              });
    }

    void startAll() {
      members.forEach(member -> start(member.value()));
    }

    void start(int value) {
      start(
          value,
          new RaftSnapshot.Restored(
              new RaftSnapshot.Frontier(0, 0, 0), KvStateMachine.withGenesisPrefix(2)));
    }

    void start(int value, RaftSnapshot.Restored restored) {
      Replica replica = nodes.get(value);
      replica.store = replica.disk.open();
      replica.machine = restored.machine;
      replica.endpoint =
          network.open(
              id(value),
              (from, message) -> {
                var submission = replica.node.receive(from, message);
                if (submission != Submission.ACCEPTED) {
                  throw new RejectedExecutionException(submission.toString());
                }
              });
      long election = 50 + (value - 1) * 35L;
      replica.node =
          new RaftNode(
              id(value),
              members,
              task -> {
                if (replica.rejectDelivery) {
                  throw new RejectedExecutionException("Event loop unavailable");
                }
                time.schedule(0, task);
              },
              task -> time.schedule(8, task),
              time,
              time.newRandomStream(),
              new RaftNode.Timing(12, election, election + 1),
              replica.store,
              replica.endpoint,
              restored,
              64,
              time,
              window,
              geographic);
      replica.node.start();
    }

    void crash(int value) {
      Replica replica = nodes.get(value);
      replica.node.abort(new IOException("Simulated crash"));
      replica.endpoint.close();
      replica.disk.crash();
    }

    void seed(int value, RaftRecord... records) {
      Replica replica = nodes.get(value);
      var store = replica.disk.open();
      for (RaftRecord record : records) {
        var write = store.appendAndSync(record).toCompletableFuture();
        runTo(time.nanoTime() + 6);
        assertThat(write).isCompleted();
      }
      replica.disk.crash();
    }

    void listen(int value) {
      network.open(id(value), (from, message) -> {});
    }

    void deliver(int from, int to, RaftMessage message) {
      assertThat(node(to).receive(id(from), message)).isEqualTo(Submission.ACCEPTED);
    }

    void isolateFirst(boolean isolated) {
      for (NodeId member : members) {
        if (!member.equals(id(1))) {
          network.setLinkBlocked(id(1), member, isolated);
        }
      }
    }

    RaftNode node(int value) {
      return nodes.get(value).node;
    }

    KvStateMachine machine(int value) {
      return nodes.get(value).machine;
    }

    CompletableFuture<KvResult> propose(int value, KvCommand command) {
      return node(value).propose(command).toCompletableFuture();
    }

    List<RaftRecord> durable(int value) {
      return nodes.get(value).store.replay().toCompletableFuture().join();
    }

    boolean stored(int value, KvCommand command) {
      return durable(value).stream()
          .anyMatch(record -> record.entry() != null && command.equals(record.entry().command()));
    }

    List<String> hashes() {
      return members.stream()
          .map(member -> machine(member.value()).stateHash())
          .distinct()
          .toList();
    }

    int lastSendingLeader() {
      return sent.reversed().stream()
          .filter(packet -> packet.message() instanceof Append)
          .mapToInt(Packet::from)
          .findFirst()
          .orElseThrow();
    }

    void assertElectionSafetyAndLogMatching() {
      var leaders = new HashMap<Long, Integer>();
      for (Packet packet : sent) {
        if (packet.message() instanceof Append append) {
          Integer previous = leaders.putIfAbsent(append.term(), packet.from());
          assertThat(previous == null || previous == packet.from())
              .as("at most one leader in term %s, seed %s, trace %s", append.term(), seed, tail())
              .isTrue();
        }
      }
      var logs =
          members.stream()
              .map(member -> {
                var entries = new ArrayList<Entry>();
                for (var record : durable(member.value())) {
                  if (record.entry() != null) {
                    entries.subList(record.index() - 1, entries.size()).clear();
                    entries.add(record.entry());
                  }
                }
                return entries;
              })
              .toList();
      for (var first : logs) {
        for (var second : logs) {
          for (int index = 0; index < Math.min(first.size(), second.size()); index++) {
            if (first.get(index).term() == second.get(index).term()) {
              assertThat(first.subList(0, index + 1))
                  .as("log matching at index %s, seed %s, trace %s", index + 1, seed, tail())
                  .isEqualTo(second.subList(0, index + 1));
            }
          }
        }
      }
    }

    void runTo(long deadline) {
      assertThat(time.runUntil(deadline, 10_000).reachedDeadline())
          .as("event budget at seed %s", seed)
          .isTrue();
    }

    void until(BooleanSupplier ready, long deadline) {
      while (!ready.getAsBoolean() && time.nanoTime() < deadline) {
        runTo(time.nanoTime() + 1);
      }
      assertThat(ready.getAsBoolean())
          .as("condition by %s, seed %s, last packets %s", deadline, seed, tail())
          .isTrue();
    }

    List<Packet> tail() {
      return sent.subList(Math.max(0, sent.size() - 12), sent.size());
    }
  }
}
