package org.geoconsensus.wpaxos;

/** Widening threshold for the initial preferred prepare set only. */
public enum PhaseOnePolicy {
  EXISTING,
  EARLY_EXPANSION;

  public long expansionNanos(long heartbeat, long retryMax) {
    return this == EARLY_EXPANSION ? Math.multiplyExact(3, heartbeat) : retryMax;
  }
}
