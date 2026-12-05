package org.geoconsensus.common.time;

/** Schedules one-shot callbacks for delivery after a delay. */
@FunctionalInterface
public interface TimerScheduler {
  /**
   * Schedules a task after a non-negative delay in nanoseconds.
   *
   * @throws java.util.concurrent.RejectedExecutionException if the scheduler is full
   */
  Timer schedule(long delayNanos, Runnable task);

  @FunctionalInterface
  interface Timer {
    /** Returns true if this call cancelled a task that was still pending. */
    boolean cancel();
  }
}
