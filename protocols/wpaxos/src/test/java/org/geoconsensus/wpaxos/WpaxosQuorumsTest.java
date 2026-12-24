package org.geoconsensus.wpaxos;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RegionId;
import org.geoconsensus.common.config.ClusterConfig;
import org.geoconsensus.common.config.NodeConfig;
import org.junit.jupiter.api.Test;

class WpaxosQuorumsTest {
  @Test
  void exhaustsRegionalChoicesAndSingleRegionOutagesForProductionSizes() {
    verifyTopology(new int[] {5, 5, 5, 5, 5}, 12, 12, 6, 6);
    verifyTopology(new int[] {3, 3, 3, 3, 3, 3, 3}, 12, 12, 4, 4);
    verifyTopology(new int[] {7, 7, 7}, 8, 8, 8, 8);
    verifyTopology(new int[] {3, 3, 5, 7, 7}, 11, 13, 4, 8);
  }

  @Test
  void bootstrapTargetsAreLegalAndRotateAcrossRemoteReplicas() {
    var quorum = quorums(new int[] {5, 5, 5, 5, 5});
    for (NodeId owner : quorum.members()) {
      var prior = quorum.bootstrapPhaseOneTargets(owner, 0);
      assertThat(prior).hasSize(12).contains(owner);
      assertThat(quorum.hasPhaseOne(prior)).isTrue();
      var rotated = quorum.bootstrapPhaseOneTargets(owner, 5);
      assertThat(rotated).hasSize(12).contains(owner).isNotEqualTo(prior);
      assertThat(quorum.hasPhaseOne(rotated)).isTrue();
    }
  }

  private static void verifyTopology(
      int[] sizes, int phaseOneMin, int phaseOneMax, int phaseTwoMin, int phaseTwoMax) {
    var quorum = quorums(sizes);
    var zones = regions(sizes.length);
    var phaseOneSizes = new ArrayList<Integer>();
    var phaseTwoSizes = new ArrayList<Integer>();
    for (RegionId lost : zones) {
      Set<NodeId> survivors = new HashSet<>();
      for (RegionId zone : zones) {
        List<NodeId> nodes = quorum.nodes(zone);
        int required = quorum.majority(zone);
        // Exhaust the within-region intersection, including opposing endpoint subsets.
        var majorities = new ArrayList<Integer>();
        for (int mask = 1; mask < (1 << nodes.size()); mask++) {
          if (Integer.bitCount(mask) == required) {
            majorities.add(mask);
          }
        }
        for (int first : majorities) {
          for (int second : majorities) {
            assertThat(first & second).isNotZero();
          }
        }
        if (!zone.equals(lost)) {
          survivors.addAll(nodes.subList(0, required));
        }
      }
      assertThat(quorum.hasPhaseOne(survivors)).isTrue();
      phaseOneSizes.add(survivors.size());
      NodeId oneSurvivor = survivors.iterator().next();
      assertThat(
              quorum.hasPhaseOne(
                  survivors.stream()
                      .filter(node -> !node.equals(oneSurvivor))
                      .collect(Collectors.toSet())))
          .isFalse();
      assertThat(quorum.isPhaseTwoCertificate(quorum.phaseTwoCertificate(oneSurvivor, survivors)))
          .isTrue();
      for (int first = 0; first < zones.size(); first++) {
        for (int second = first + 1; second < zones.size(); second++) {
          RegionId left = zones.get(first);
          RegionId right = zones.get(second);
          var pair = new HashSet<>(quorum.nodes(left).subList(0, quorum.majority(left)));
          pair.addAll(quorum.nodes(right).subList(0, quorum.majority(right)));
          assertThat(quorum.isPhaseTwoCertificate(pair)).isTrue();
          assertThat(pair).anyMatch(survivors::contains);
          phaseTwoSizes.add(pair.size());
        }
      }
    }
    assertThat(phaseOneSizes)
        .contains(phaseOneMin, phaseOneMax)
        .allMatch(size -> size >= phaseOneMin && size <= phaseOneMax);
    assertThat(phaseTwoSizes)
        .contains(phaseTwoMin, phaseTwoMax)
        .allMatch(size -> size >= phaseTwoMin && size <= phaseTwoMax);
  }

  @Test
  void prefersLocalAndClosestZoneThenChangesPairsWithoutReducingThresholds() {
    var quorum = quorums(new int[] {3, 3, 5});
    var zones = regions(3);
    var local = zones.get(0);
    var neighbor = zones.get(2);
    NodeId owner = quorum.nodes(local).getFirst();
    assertThat(quorum.phaseTwoTargets(owner, quorum.members()))
        .containsExactlyElementsOf(
            java.util.stream.Stream.concat(
                    quorum.nodes(local).stream(), quorum.nodes(neighbor).stream())
                .toList());
    var available = new HashSet<>(quorum.members());
    available.removeAll(quorum.nodes(neighbor).subList(0, quorum.majority(neighbor)));
    var pair = quorum.phaseTwoCertificate(owner, available);
    assertThat(pair).hasSize(4).noneMatch(voter -> quorum.region(voter).equals(neighbor));
    available.removeAll(quorum.nodes(local));
    assertThat(quorum.phaseTwoCertificate(owner, available)).isEmpty();
    assertThatIllegalArgumentException().isThrownBy(() -> quorums(new int[] {2, 3, 3}));
  }

  @Test
  void genesisBalancesAllKeysIndependentlyOfInputMemberOrdering() {
    var members = IntStream.range(0, 21).mapToObj(NodeId::new).toList();
    var first = new WpaxosGenesis(members, 100_000, 61);
    var reordered = new WpaxosGenesis(members.reversed(), first.keys(), 61);
    var otherSeed = new WpaxosGenesis(members, first.keys(), 62);
    var counts = new int[members.size()];
    boolean seedMatters = false;
    for (int key = 0; key < first.keys(); key++) {
      NodeId candidate = first.candidate(key);
      assertThat(reordered.candidate(key)).isEqualTo(candidate);
      counts[candidate.value()]++;
      seedMatters |= !candidate.equals(otherSeed.candidate(key));
    }
    assertThat(seedMatters).isTrue();
    var low = first.keys() / members.size();
    assertThat(java.util.Arrays.stream(counts).boxed().toList())
        .allMatch(count -> count == low || count == low + 1);
  }

  static List<RegionId> regions(int count) {
    return IntStream.range(0, count).mapToObj(i -> new RegionId("r" + i)).toList();
  }

  static WpaxosQuorums quorums(int[] sizes) {
    var nodes = new ArrayList<NodeConfig>();
    var nearby = new HashMap<RegionId, List<RegionId>>();
    var zones = regions(sizes.length);
    for (int zone = 0; zone < sizes.length; zone++) {
      var region = zones.get(zone);
      for (int count = 0; count < sizes[zone]; count++) {
        int index = nodes.size();
        nodes.add(
            new NodeConfig(
                new NodeId(index), region, new InetSocketAddress("127.0.0.1", 18000 + index)));
      }
      nearby.put(region, zones.reversed().stream().filter(other -> !other.equals(region)).toList());
    }
    return new WpaxosQuorums(new ClusterConfig(nodes), nearby);
  }
}
