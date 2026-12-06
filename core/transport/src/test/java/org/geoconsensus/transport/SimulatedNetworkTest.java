package org.geoconsensus.transport;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.time.DeterministicScheduler;
import org.junit.jupiter.api.Test;

class SimulatedNetworkTest {
  private static final NodeId A = new NodeId(0);
  private static final NodeId B = new NodeId(1);

  @Test
  void replaysSeededDelayLossDuplicateAndReorderSchedule() {
    var trace = traceFor(421);

    assertThat(trace).extracting(Arrival::message).containsExactly("fast", "slow", "slow");
    assertThat(trace).extracting(Arrival::source).containsOnly(A);
    assertThat(traceFor(421)).as("delivery trace for seed 421").isEqualTo(trace);
    assertThat(traceFor(422)).isNotEqualTo(trace);
  }

  @Test
  void deliversSelfSendsLocallyAndReportsIntakeFailure() {
    var scheduler = new DeterministicScheduler(0, 1);
    var network =
        new SimulatedNetwork<String>(
            scheduler,
            Set.of(A),
            (from, to, m) -> {
              throw new AssertionError("Unexpected network traffic");
            });
    List<String> messages = new ArrayList<>();
    var endpoint =
        network.open(
            A,
            (from, message) -> {
              assertThat(from).isEqualTo(A);
              if (!messages.isEmpty()) {
                throw new RejectedExecutionException("Intake full");
              }
              messages.add(message);
            });
    assertThat(endpoint.send(A, "local").toCompletableFuture()).isCompletedWithValue(null);
    assertThat(messages).containsExactly("local");
    assertThatThrownBy(() -> endpoint.send(A, "full").toCompletableFuture().join())
        .hasCauseInstanceOf(RejectedExecutionException.class);
    endpoint.close();
    network.open(A, (from, message) -> {});
    assertUnavailable(endpoint.send(A, "stale"));
  }

  @Test
  void appliesBidirectionalPartitionsAndRejectsPacketsForOldEndpoints() {
    var scheduler = new DeterministicScheduler(0, 8);
    var network =
        new SimulatedNetwork<String>(scheduler, Set.of(A, B), (from, to, m) -> List.of(4L));
    List<String> received = new ArrayList<>();
    var a = network.open(A, (from, message) -> received.add(message));
    var oldB = network.open(B, (from, message) -> received.add("old:" + message));

    var partitioned = a.send(B, "in flight during partition");
    scheduler.schedule(1, () -> network.setLinkBlocked(B, A, true));
    scheduler.runUntil(2, 4);
    assertThatThrownBy(
            () -> oldB.send(A, "reverse blocked").toCompletableFuture().get(0, NANOSECONDS))
        .hasCauseInstanceOf(IOException.class);
    scheduler.schedule(3, () -> network.setLinkBlocked(A, B, false));
    scheduler.runUntil(5, 4);
    assertUnavailable(partitioned);

    var stale = a.send(B, "old endpoint");
    var sentBeforeCrash = oldB.send(A, "sent before crash");
    scheduler.schedule(
        1,
        () -> {
          oldB.close();
          network.open(B, (from, message) -> received.add("new:" + message));
        });
    scheduler.runUntil(6, 4);
    assertUnavailable(oldB.send(A, "stale sender"));
    var fresh = a.send(B, "new endpoint");
    scheduler.runUntil(10, 4);

    assertUnavailable(stale);
    assertThat(sentBeforeCrash.toCompletableFuture()).isCompletedWithValue(null);
    assertThat(fresh.toCompletableFuture()).isCompletedWithValue(null);
    assertThat(received).containsExactly("sent before crash", "new:new endpoint");
  }

  @Test
  void reportsSchedulerAndReceiverOverload() {
    var scheduler = new DeterministicScheduler(0, 1);
    var network =
        new SimulatedNetwork<String>(
            scheduler,
            Set.of(A, B),
            (from, to, m) -> m.equals("duplicate") ? List.of(1L, 2L) : List.of(1L));
    var receiverFailure = new RejectedExecutionException("receiver overloaded");
    var a = network.open(A, (from, message) -> {});
    network.open(
        B,
        (from, message) -> {
          throw receiverFailure;
        });

    var unqueued = a.send(B, "duplicate");
    assertThatThrownBy(() -> unqueued.toCompletableFuture().get(0, NANOSECONDS))
        .hasCauseInstanceOf(RejectedExecutionException.class);
    assertThat(scheduler.pendingEvents()).isZero();

    var rejected = a.send(B, "single");
    scheduler.runUntil(1, 1);
    assertThatThrownBy(() -> rejected.toCompletableFuture().get(0, NANOSECONDS))
        .hasCause(receiverFailure);
  }

  private static List<Arrival> traceFor(long seed) {
    var scheduler = new DeterministicScheduler(seed, 8);
    var jitter = scheduler.newRandomStream();
    var network =
        new SimulatedNetwork<String>(
            scheduler,
            Set.of(A, B),
            (from, to, message) ->
                switch (message) {
                  case "drop" -> List.of();
                  case "slow" -> List.of(jitter.nextLong(5, 50), jitter.nextLong(50, 100));
                  default -> List.of(1L);
                });
    List<Arrival> trace = new ArrayList<>();
    var a = network.open(A, (from, message) -> {});
    network.open(B, (from, message) -> trace.add(new Arrival(from, message, scheduler.nanoTime())));
    var slow = a.send(B, "slow");
    var fast = a.send(B, "fast");
    assertUnavailable(a.send(B, "drop"));
    assertThat(slow.toCompletableFuture()).isNotDone();

    scheduler.runUntil(100, 8);
    assertThat(slow.toCompletableFuture()).isCompletedWithValue(null);
    assertThat(fast.toCompletableFuture()).isCompletedWithValue(null);
    return trace;
  }

  private static void assertUnavailable(CompletionStage<Void> result) {
    assertThatThrownBy(() -> result.toCompletableFuture().get(0, NANOSECONDS))
        .hasCauseInstanceOf(IOException.class);
  }

  private record Arrival(NodeId source, String message, long timeNanos) {}
}
