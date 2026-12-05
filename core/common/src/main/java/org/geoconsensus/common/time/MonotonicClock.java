package org.geoconsensus.common.time;

/** A nanosecond time source with an arbitrary origin, suitable for measuring elapsed time. */
@FunctionalInterface
public interface MonotonicClock {
  long nanoTime();
}
