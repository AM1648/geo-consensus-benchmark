package org.geoconsensus.common;

/** Stable identity of a replica in the fixed membership. */
public record NodeId(int value) {
  public NodeId {
    if (value < 0) {
      throw new IllegalArgumentException("Node ID must be non-negative");
    }
  }
}
