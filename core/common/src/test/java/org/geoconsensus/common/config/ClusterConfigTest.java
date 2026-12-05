package org.geoconsensus.common.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RegionId;
import org.junit.jupiter.api.Test;

class ClusterConfigTest {
  private static final RegionId WEST = new RegionId("west");
  private static final RegionId EAST = new RegionId("east");

  @Test
  void preservesAnImmutableMembershipInConfigurationOrder() {
    var west = node(1, WEST, 7_000);
    var east = node(0, EAST, 7_001);
    var source = new ArrayList<>(List.of(west, east));
    var config = new ClusterConfig(source);

    source.clear();

    assertThat(config.nodes()).containsExactly(west, east);
    assertThrows(UnsupportedOperationException.class, config.nodes()::clear);
  }

  @Test
  void rejectsEmptyMembership() {
    assertThrows(IllegalArgumentException.class, () -> new ClusterConfig(List.of()));
  }

  @Test
  void rejectsDuplicateNodeIdsAcrossRegions() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new ClusterConfig(List.of(node(0, WEST, 7_000), node(0, EAST, 7_001))));
  }

  @Test
  void rejectsDuplicatePeerEndpointsAcrossRegions() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new ClusterConfig(List.of(node(0, WEST, 7_000), node(1, EAST, 7_000))));
  }

  @Test
  void rejectsUnusableAdvertisedEndpoints() {
    var id = new NodeId(0);
    assertAll(
        () -> assertThrows(IllegalArgumentException.class, () -> node(0, WEST, 0)),
        () ->
            assertThrows(
                IllegalArgumentException.class,
                () -> new NodeConfig(id, WEST, new InetSocketAddress(7_000))),
        () ->
            assertThrows(
                IllegalArgumentException.class,
                () -> new NodeConfig(id, WEST, new InetSocketAddress("224.0.0.1", 7_000))),
        () ->
            assertThrows(
                IllegalArgumentException.class,
                () ->
                    new NodeConfig(
                        id, WEST, InetSocketAddress.createUnresolved("replica.invalid", 7_000))));
  }

  private static NodeConfig node(int id, RegionId region, int port) {
    return new NodeConfig(
        new NodeId(id), region, new InetSocketAddress(InetAddress.getLoopbackAddress(), port));
  }
}
