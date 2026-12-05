package org.geoconsensus.common.time;

import java.util.Comparator;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.random.RandomGenerator;

/**
 * Single-threaded virtual clock and timer queue for simulation. Time starts at zero and advances
 * only while driving the scheduler. Tasks with equal deadlines run in submission order.
 */
public final class DeterministicScheduler implements MonotonicClock, TimerScheduler {
  private final int capacity;
  private final SplittableRandom random;
  private final NavigableMap<Deadline, Runnable> pending =
      new TreeMap<>(
          Comparator.comparingLong(Deadline::nanos).thenComparingLong(Deadline::sequence));

  private long nowNanos;
  private long nextSequence;
  private boolean running;

  public DeterministicScheduler(long seed, int capacity) {
    if (capacity <= 0) {
      throw new IllegalArgumentException("Timer queue capacity must be positive");
    }
    this.capacity = capacity;
    this.random = new SplittableRandom(seed);
  }

  @Override
  public long nanoTime() {
    return nowNanos;
  }

  public int pendingEvents() {
    return pending.size();
  }

  /**
   * Derives a stream from the seed in call order. Draws from one stream leave others independent.
   */
  public RandomGenerator newRandomStream() {
    return random.split();
  }

  @Override
  public Timer schedule(long delayNanos, Runnable task) {
    Objects.requireNonNull(task, "task");
    if (delayNanos < 0) {
      throw new IllegalArgumentException("Timer delay must be non-negative");
    }
    if (pending.size() >= capacity) {
      throw new RejectedExecutionException("Timer queue capacity exceeded: " + capacity);
    }

    var deadline = new Deadline(Math.addExact(nowNanos, delayNanos), nextSequence);
    nextSequence = Math.incrementExact(nextSequence);
    pending.put(deadline, task);
    return () -> pending.remove(deadline) != null;
  }

  /**
   * Runs at most the given positive number of callbacks due at or before the specified time.
   * Advances to that time if all due work is drained. When the budget leaves due work queued, the
   * clock stays at the last callback's time. Callback failures propagate with later work pending.
   */
  public RunResult runUntil(long deadlineNanos, int maxEvents) {
    if (running) {
      throw new IllegalStateException("A callback cannot drive the scheduler");
    }
    if (deadlineNanos < nowNanos) {
      throw new IllegalArgumentException("Run deadline precedes the current time");
    }
    if (maxEvents <= 0) {
      throw new IllegalArgumentException("Event budget must be positive");
    }

    running = true;
    try {
      int executed = 0;
      while (!pending.isEmpty() && pending.firstKey().nanos() <= deadlineNanos) {
        if (executed == maxEvents) {
          return new RunResult(executed, false);
        }
        var next = pending.pollFirstEntry();
        nowNanos = next.getKey().nanos();
        next.getValue().run();
        executed++;
      }
      nowNanos = deadlineNanos;
      return new RunResult(executed, true);
    } finally {
      running = false;
    }
  }

  /** Reports the callbacks executed and whether all work through the requested time was drained. */
  public record RunResult(int eventsExecuted, boolean reachedDeadline) {}

  private record Deadline(long nanos, long sequence) {}
}
