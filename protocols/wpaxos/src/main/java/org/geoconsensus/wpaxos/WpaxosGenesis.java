package org.geoconsensus.wpaxos;

import java.util.Comparator;
import java.util.List;
import java.util.SplittableRandom;
import org.geoconsensus.common.NodeId;

/** A workload-independent nomination for balanced initial Phase 1 campaigns. */
public final class WpaxosGenesis {
  private final NodeId[] nominations;

  public WpaxosGenesis(List<NodeId> members, int keys, long seed) {
    var order = members.stream().distinct().sorted(Comparator.comparingInt(NodeId::value)).toList();
    if (keys < 1 || order.isEmpty() || order.size() != members.size()) {
      throw new IllegalArgumentException("Invalid WPaxos genesis keys or membership");
    }
    nominations = new NodeId[keys];
    for (int key = 0; key < keys; key++) {
      nominations[key] = order.get(key % order.size());
    }
    var random = new SplittableRandom(seed);
    for (int index = keys - 1; index > 0; index--) {
      int other = random.nextInt(index + 1);
      NodeId prior = nominations[index];
      nominations[index] = nominations[other];
      nominations[other] = prior;
    }
  }

  public int keys() {
    return nominations.length;
  }

  public NodeId candidate(int key) {
    return nominations[key];
  }
}
