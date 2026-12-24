package org.geoconsensus.wpaxos;

import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.geoconsensus.common.RegionId;
import org.geoconsensus.common.RequestId;

/** Bounded, time-based samples of distinct logical requests handled by one owner. */
final class WpaxosDemand {
  record Policy(int samples, int minimum, long window, long cooldown) {
    Policy {
      if (minimum < 1 || samples < minimum || window < 1 || cooldown < 1) {
        throw new IllegalArgumentException("Invalid WPaxos demand policy");
      }
    }
  }

  private record Observation(RequestId request, RegionId origin, long at) {}

  private final Policy policy;
  private final ArrayDeque<Observation> observations = new ArrayDeque<>();
  private final Set<RequestId> distinct = new HashSet<>();
  private final Map<RegionId, Integer> counts = new HashMap<>();

  WpaxosDemand(Policy policy) {
    this.policy = policy;
  }

  RegionId observe(RequestId request, RegionId origin, RegionId owner, long now) {
    while (!observations.isEmpty() && now - observations.getFirst().at() >= policy.window()) {
      removeOldest();
    }
    if (distinct.add(request)) {
      if (observations.size() == policy.samples()) {
        removeOldest();
      }
      observations.addLast(new Observation(request, origin, now));
      counts.merge(origin, 1, Integer::sum);
    }
    return observations.size() < policy.minimum()
        ? null
        : counts.entrySet().stream()
            .filter(group ->
                !group.getKey().equals(owner) && group.getValue() > counts.getOrDefault(owner, 0))
            .sorted(
                Map.Entry.<RegionId, Integer>comparingByValue(Comparator.reverseOrder())
                    .thenComparing(entry -> entry.getKey().value()))
            .map(Map.Entry::getKey)
            .findFirst()
            .orElse(null);
  }

  private void removeOldest() {
    var old = observations.removeFirst();
    distinct.remove(old.request());
    counts.compute(old.origin(), (region, count) -> count == 1 ? null : count - 1);
  }
}
