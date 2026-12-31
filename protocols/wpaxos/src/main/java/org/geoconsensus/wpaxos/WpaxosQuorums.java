package org.geoconsensus.wpaxos;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RegionId;
import org.geoconsensus.common.config.ClusterConfig;

/** Fixed WPaxos grid quorums, with independent local majorities for unequal zones. */
public final class WpaxosQuorums {
  private final Map<NodeId, RegionId> membership;
  private final Map<RegionId, List<NodeId>> zones;
  private final Map<RegionId, List<RegionId>> nearby;

  /**
   * Neighbors are ordered by RTT and then region ID for each zone. This order affects selection,
   * never which voter sets constitute valid quorums.
   */
  public WpaxosQuorums(ClusterConfig cluster, Map<RegionId, List<RegionId>> nearestZones) {
    var byNode = new HashMap<NodeId, RegionId>();
    var byZone = new TreeMap<RegionId, List<NodeId>>(Comparator.comparing(RegionId::value));
    for (var member : cluster.nodes()) {
      byNode.put(member.id(), member.regionId());
      byZone.computeIfAbsent(member.regionId(), ignored -> new ArrayList<>()).add(member.id());
    }
    if (byZone.size() < 3 || byZone.values().stream().anyMatch(nodes -> nodes.size() % 2 == 0)) {
      throw new IllegalArgumentException("WPaxos needs at least three odd-sized zones");
    }
    membership = Map.copyOf(byNode);
    byZone.replaceAll(
        (zone, nodes) -> nodes.stream().sorted(Comparator.comparingInt(NodeId::value)).toList());
    zones = Map.copyOf(byZone);
    if (!nearestZones.keySet().equals(zones.keySet())) {
      throw new IllegalArgumentException("WPaxos proximity order must cover every zone");
    }
    var order = new HashMap<RegionId, List<RegionId>>();
    for (RegionId zone : zones.keySet()) {
      var others = List.copyOf(nearestZones.get(zone));
      if (others.size() != zones.size() - 1
          || others.contains(zone)
          || !zones.keySet().containsAll(others)
          || Set.copyOf(others).size() != others.size()) {
        throw new IllegalArgumentException("Invalid WPaxos proximity order for " + zone);
      }
      var preferred = new ArrayList<RegionId>();
      preferred.add(zone);
      preferred.addAll(others);
      order.put(zone, List.copyOf(preferred));
    }
    nearby = Map.copyOf(order);
  }

  public Set<NodeId> members() {
    return membership.keySet();
  }

  public Set<RegionId> regions() {
    return zones.keySet();
  }

  public RegionId region(NodeId replica) {
    var zone = membership.get(replica);
    if (zone == null) {
      throw new IllegalArgumentException("Node is outside WPaxos membership: " + replica);
    }
    return zone;
  }

  public int majority(RegionId zone) {
    return nodes(zone).size() / 2 + 1;
  }

  public List<NodeId> nodes(RegionId zone) {
    var list = zones.get(zone);
    if (list == null) {
      throw new IllegalArgumentException("Unknown WPaxos zone: " + zone);
    }
    return list;
  }

  public boolean hasPhaseOne(Set<NodeId> voters) {
    var counts = count(voters);
    return counts.entrySet().stream()
            .filter(group -> group.getValue() >= majority(group.getKey()))
            .count()
        >= zones.size() - 1;
  }

  public boolean isPhaseTwoCertificate(Set<NodeId> voters) {
    var counts = count(voters);
    return counts.size() == 2
        && counts.entrySet().stream()
            .allMatch(group -> group.getValue() == majority(group.getKey()));
  }

  /**
   * A balanced legal Phase 1 quorum for the first round of an acquisition without a known ballot.
   */
  Set<NodeId> preferredPhaseOneTargets(NodeId owner, int key) {
    var voters = new LinkedHashSet<NodeId>();
    var home = region(owner);
    for (RegionId zone : nearby.get(home).subList(0, zones.size() - 1)) {
      var replicas = nodes(zone);
      int remaining = majority(zone);
      if (zone.equals(home)) {
        voters.add(owner);
        remaining--;
      }
      int start = Math.floorMod(key / nodes(home).size(), replicas.size());
      for (int offset = 0; remaining > 0; offset++) {
        if (voters.add(replicas.get((start + offset) % replicas.size()))) {
          remaining--;
        }
      }
    }
    return voters;
  }

  /** Select the preferred legal pair and all currently eligible replicas in it. */
  public List<NodeId> phaseTwoTargets(NodeId owner, Set<NodeId> available) {
    return preferredPair(owner, available).stream()
        .flatMap(zone -> nodes(zone).stream())
        .filter(available::contains)
        .toList();
  }

  /** Retain one local majority from each of the preferred two zones proven by acknowledgments. */
  public Set<NodeId> phaseTwoCertificate(NodeId owner, Set<NodeId> voters) {
    var certificate = new LinkedHashSet<NodeId>();
    for (RegionId zone : preferredPair(owner, voters)) {
      nodes(zone).stream().filter(voters::contains).limit(majority(zone)).forEach(certificate::add);
    }
    return Set.copyOf(certificate);
  }

  boolean preferredCertificate(NodeId owner, Set<NodeId> certificate) {
    var preferred = nearby.get(region(owner));
    for (var voter : certificate) {
      var zone = region(voter);
      if (!zone.equals(preferred.get(0)) && !zone.equals(preferred.get(1))) {
        return false;
      }
    }
    return true;
  }

  private List<RegionId> preferredPair(NodeId owner, Set<NodeId> eligible) {
    var counts = count(eligible);
    var pair =
        nearby.get(region(owner)).stream()
            .filter(zone -> counts.getOrDefault(zone, 0) >= majority(zone))
            .limit(2)
            .toList();
    return pair.size() == 2 ? pair : List.of();
  }

  private Map<RegionId, Integer> count(Set<NodeId> voters) {
    var counts = new HashMap<RegionId, Integer>();
    for (NodeId voter : voters) {
      counts.merge(region(voter), 1, Integer::sum);
    }
    return counts;
  }
}
