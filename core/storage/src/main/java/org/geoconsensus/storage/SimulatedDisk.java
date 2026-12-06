package org.geoconsensus.storage;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import org.geoconsensus.common.time.TimerScheduler;

/**
 * An ordered disk model driven on the simulation thread. Each write has separate append and sync
 * steps. Replay exposes the prefix that has finished syncing, including after a crash and reopen.
 */
public final class SimulatedDisk<R> {
  private final TimerScheduler scheduler;
  private final int capacity;
  private final long appendNanos;
  private final long syncNanos;
  private final List<R> durable = new ArrayList<>();
  private Session active;

  public SimulatedDisk(TimerScheduler scheduler, int capacity, long appendNanos, long syncNanos) {
    this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
    if (capacity <= 0 || appendNanos < 0 || syncNanos < 0) {
      throw new IllegalArgumentException("Requires positive capacity and non-negative delays");
    }
    this.capacity = capacity;
    this.appendNanos = appendNanos;
    this.syncNanos = syncNanos;
  }

  public DurableStore<R> open() {
    if (active != null) {
      throw new IllegalStateException("Disk session already open");
    }
    active = new Session();
    return active;
  }

  /** Invalidates this incarnation and loses the current unsynchronized write and queued writes. */
  public void crash() {
    var previous = active;
    active = null;
    if (previous != null) {
      previous.fail(new IOException("Simulated process crash"));
    }
  }

  /** Fails the next sync in the current incarnation and leaves the writer failed until a crash. */
  public void failNextSync() {
    if (active == null || active.failure != null) {
      throw new IllegalStateException("No healthy disk session");
    }
    active.failSync = true;
  }

  private final class Session implements DurableStore<R> {
    private final ArrayDeque<Write<R>> writes = new ArrayDeque<>();
    private TimerScheduler.Timer timer;
    private Throwable failure;
    private boolean failSync;

    @Override
    public CompletionStage<Void> appendAndSync(R record) {
      Objects.requireNonNull(record, "record");
      if (failure != null) {
        return CompletableFuture.failedStage(failure);
      }
      if (writes.size() == capacity) {
        return CompletableFuture.failedStage(
            new RejectedExecutionException("Simulated disk queue is full"));
      }
      var result = new CompletableFuture<Void>();
      writes.addLast(new Write<>(record, result));
      startNext();
      return result.minimalCompletionStage();
    }

    @Override
    public CompletionStage<List<R>> replay() {
      if (failure != null) {
        return CompletableFuture.failedStage(failure);
      }
      return CompletableFuture.completedStage(List.copyOf(durable));
    }

    private void startNext() {
      if (timer == null && !writes.isEmpty()) {
        schedule(appendNanos, () -> schedule(syncNanos, this::finishSync));
      }
    }

    private void schedule(long delay, Runnable task) {
      try {
        timer = scheduler.schedule(delay, task);
      } catch (RuntimeException cause) {
        fail(cause);
      }
    }

    private void finishSync() {
      timer = null;
      if (failSync) {
        fail(new IOException("Simulated sync failure"));
        return;
      }
      var write = writes.removeFirst();
      durable.add(write.record());
      write.result().complete(null);
      startNext();
    }

    private void fail(Throwable cause) {
      if (failure != null) {
        return;
      }
      failure = cause;
      if (timer != null) {
        timer.cancel();
        timer = null;
      }
      while (!writes.isEmpty()) {
        writes.removeFirst().result().completeExceptionally(cause);
      }
    }
  }

  private record Write<R>(R record, CompletableFuture<Void> result) {}
}
