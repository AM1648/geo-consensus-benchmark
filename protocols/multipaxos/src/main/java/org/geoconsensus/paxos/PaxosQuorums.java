package org.geoconsensus.paxos;

/** Cardinality quorums for fixed, equally weighted voting membership. */
public record PaxosQuorums(int members, int phaseOne, int phaseTwo) {
  public PaxosQuorums {
    if (members < 1
        || phaseOne < 1
        || phaseTwo < 1
        || phaseOne > members
        || phaseTwo > members
        || phaseOne <= members - phaseTwo) {
      throw new IllegalArgumentException(
          "Every Phase 1 quorum must intersect every Phase 2 quorum");
    }
  }

  public static PaxosQuorums majority(int members) {
    return new PaxosQuorums(members, members / 2 + 1, members / 2 + 1);
  }

  public static PaxosQuorums productionFlexible(int members) {
    if (members != 21 && members != 25) {
      throw new IllegalArgumentException(
          "Production Flexible Multi-Paxos requires 21 or 25 members");
    }
    return new PaxosQuorums(members, members - 7, 8);
  }
}
