package org.geoconsensus.common.time;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;
import org.geoconsensus.common.time.DeterministicScheduler.RunResult;
import org.junit.jupiter.api.Test;

class DeterministicSchedulerTest {
  @Test
  void runsInDeadlineOrderAndAppendsNewTiesBehindPendingWork() {
    var scheduler = new DeterministicScheduler(0, 4);
    List<String> trace = new ArrayList<>();
    scheduler.schedule(20, () -> trace.add("later@" + scheduler.nanoTime()));
    scheduler.schedule(
        10,
        () -> {
          trace.add("first@" + scheduler.nanoTime());
          scheduler.schedule(0, () -> trace.add("nested@" + scheduler.nanoTime()));
        });
    scheduler.schedule(10, () -> trace.add("second@" + scheduler.nanoTime()));

    assertThat(scheduler.runUntil(10, 3)).isEqualTo(new RunResult(3, true));
    assertThat(trace).containsExactly("first@10", "second@10", "nested@10");
    assertThat(scheduler.pendingEvents()).isEqualTo(1);

    assertThat(scheduler.runUntil(15, 1)).isEqualTo(new RunResult(0, true));
    scheduler.schedule(2, () -> trace.add("relative@" + scheduler.nanoTime()));
    assertThat(scheduler.runUntil(25, 2)).isEqualTo(new RunResult(2, true));
    assertThat(trace)
        .containsExactly("first@10", "second@10", "nested@10", "relative@17", "later@20");
    assertThat(scheduler.nanoTime()).isEqualTo(25);
  }

  @Test
  void stopsAtEventBudgetAndResumesSameTimeWork() {
    var scheduler = new DeterministicScheduler(0, 1);
    List<Long> executedAt = new ArrayList<>();
    class RepeatingTask implements Runnable {
      @Override
      public void run() {
        executedAt.add(scheduler.nanoTime());
        if (executedAt.size() < 5) {
          scheduler.schedule(0, this);
        }
      }
    }
    scheduler.schedule(5, new RepeatingTask());

    assertThat(scheduler.runUntil(50, 2)).isEqualTo(new RunResult(2, false));
    assertThat(scheduler.nanoTime()).isEqualTo(5);
    assertThat(scheduler.runUntil(5, 2)).isEqualTo(new RunResult(2, false));
    assertThat(scheduler.pendingEvents()).isEqualTo(1);
    assertThat(scheduler.runUntil(50, 1)).isEqualTo(new RunResult(1, true));
    assertThat(executedAt).containsExactly(5L, 5L, 5L, 5L, 5L);
    assertThat(scheduler.nanoTime()).isEqualTo(50);
  }

  @Test
  void cancelsPendingWorkAndImmediatelyReleasesQueueCapacity() {
    var scheduler = new DeterministicScheduler(0, 1);
    List<String> trace = new ArrayList<>();
    var cancelled = scheduler.schedule(3, () -> trace.add("cancelled"));

    assertThatExceptionOfType(RejectedExecutionException.class)
        .isThrownBy(() -> scheduler.schedule(1, () -> trace.add("rejected")));
    assertThat(cancelled.cancel()).isTrue();
    assertThat(cancelled.cancel()).isFalse();

    var executed = scheduler.schedule(3, () -> trace.add("executed"));
    assertThat(scheduler.runUntil(3, 1)).isEqualTo(new RunResult(1, true));
    assertThat(trace).containsExactly("executed");
    assertThat(executed.cancel()).isFalse();
    assertThat(scheduler.pendingEvents()).isZero();
  }

  @Test
  void preservesTimeAndPendingWorkWhenACallbackFails() {
    var scheduler = new DeterministicScheduler(0, 2);
    var failure = new IllegalStateException("callback failure");
    scheduler.schedule(
        2,
        () -> {
          assertThatIllegalStateException().isThrownBy(() -> scheduler.runUntil(10, 1));
          throw failure;
        });
    List<Long> executedAt = new ArrayList<>();
    scheduler.schedule(3, () -> executedAt.add(scheduler.nanoTime()));

    assertThatThrownBy(() -> scheduler.runUntil(10, 2)).isSameAs(failure);
    assertThat(scheduler.nanoTime()).isEqualTo(2);
    assertThat(scheduler.pendingEvents()).isEqualTo(1);
    assertThat(scheduler.runUntil(10, 1)).isEqualTo(new RunResult(1, true));
    assertThat(executedAt).containsExactly(3L);
  }

  @Test
  void rejectsInvalidBoundsWithoutAdvancingTime() {
    assertThatIllegalArgumentException().isThrownBy(() -> new DeterministicScheduler(0, 0));
    var scheduler = new DeterministicScheduler(0, 1);
    scheduler.runUntil(7, 1);

    assertThatIllegalArgumentException().isThrownBy(() -> scheduler.schedule(-1, () -> {}));
    assertThatIllegalArgumentException().isThrownBy(() -> scheduler.runUntil(6, 1));
    assertThatIllegalArgumentException().isThrownBy(() -> scheduler.runUntil(8, 0));
    assertThat(scheduler.nanoTime()).isEqualTo(7);
    assertThat(scheduler.pendingEvents()).isZero();
  }

  @Test
  void rejectsDeadlineOverflowWithoutWrappingVirtualTime() {
    var scheduler = new DeterministicScheduler(0, 1);
    scheduler.runUntil(Long.MAX_VALUE, 1);

    assertThatExceptionOfType(ArithmeticException.class)
        .isThrownBy(() -> scheduler.schedule(1, () -> {}));
    List<Long> executedAt = new ArrayList<>();
    scheduler.schedule(0, () -> executedAt.add(scheduler.nanoTime()));
    assertThat(scheduler.runUntil(Long.MAX_VALUE, 1)).isEqualTo(new RunResult(1, true));
    assertThat(executedAt).containsExactly(Long.MAX_VALUE);
  }

  @Test
  void replaysSeededTimingWithoutDependingOnDrawsFromAnotherStream() {
    long seed = 746;
    var baseline = traceForSeed(seed, 0);

    assertThat(baseline).hasSize(8);
    assertThat(traceForSeed(seed, 7)).as("trace for seed %s", seed).isEqualTo(baseline);
    assertThat(traceForSeed(seed + 1, 0)).isNotEqualTo(baseline);
  }

  private static List<Delivery> traceForSeed(long seed, int extraDraws) {
    var scheduler = new DeterministicScheduler(seed, 8);
    var otherStream = scheduler.newRandomStream();
    var timerJitter = scheduler.newRandomStream();
    for (int i = 0; i < extraDraws; i++) {
      otherStream.nextLong();
    }

    List<Delivery> trace = new ArrayList<>();
    for (int i = 0; i < 8; i++) {
      int id = i;
      scheduler.schedule(
          timerJitter.nextLong(16), () -> trace.add(new Delivery(id, scheduler.nanoTime())));
    }
    scheduler.runUntil(15, 8);
    return trace;
  }

  private record Delivery(int id, long nanos) {}
}
