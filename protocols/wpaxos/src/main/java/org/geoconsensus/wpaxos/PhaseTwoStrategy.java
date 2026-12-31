package org.geoconsensus.wpaxos;

/** Replication destinations only. All variants use the same Phase 2 certificate rule. */
public enum PhaseTwoStrategy {
  EXISTING,
  EARLY_FALLBACK,
  IMMEDIATE_BROADCAST;

  public long fallbackNanos(long heartbeat, long retryMin) {
    return switch (this) {
      case EXISTING -> retryMin;
      case EARLY_FALLBACK -> Math.multiplyExact(3, heartbeat);
      case IMMEDIATE_BROADCAST -> 0;
    };
  }
}
