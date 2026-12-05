package org.geoconsensus.common.config;

import java.net.InetSocketAddress;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.geoconsensus.common.NodeId;

/** Fixed cluster membership in configuration order. */
public record ClusterConfig(List<NodeConfig> nodes) {
  public ClusterConfig {
    nodes = List.copyOf(nodes);
    if (nodes.isEmpty()) {
      throw new IllegalArgumentException("Cluster must contain at least one node");
    }

    Set<NodeId> ids = new HashSet<>();
    Set<InetSocketAddress> peerAddresses = new HashSet<>();
    for (NodeConfig node : nodes) {
      if (!ids.add(node.id())) {
        throw new IllegalArgumentException("Duplicate node ID: " + node.id());
      }
      if (!peerAddresses.add(node.peerAddress())) {
        throw new IllegalArgumentException("Duplicate peer endpoint: " + node.peerAddress());
      }
    }
  }
}
