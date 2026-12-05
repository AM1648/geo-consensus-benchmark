package org.geoconsensus.common.config;

import java.net.InetSocketAddress;
import java.util.Objects;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RegionId;

/** A member's advertised peer endpoint and topology placement. */
public record NodeConfig(NodeId id, RegionId regionId, InetSocketAddress peerAddress) {
  public NodeConfig {
    Objects.requireNonNull(id, "id");
    Objects.requireNonNull(regionId, "regionId");
    Objects.requireNonNull(peerAddress, "peerAddress");
    if (peerAddress.isUnresolved()
        || peerAddress.getAddress().isAnyLocalAddress()
        || peerAddress.getAddress().isMulticastAddress()
        || peerAddress.getPort() == 0) {
      throw new IllegalArgumentException("Invalid peer endpoint for " + id + ": " + peerAddress);
    }
  }
}
