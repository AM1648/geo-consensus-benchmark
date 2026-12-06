package org.geoconsensus.transport;

import java.util.concurrent.CompletionStage;
import org.geoconsensus.common.NodeId;

/** Asynchronous peer messaging using immutable, protocol-owned messages. */
@FunctionalInterface
public interface PeerTransport<M> {
  /** Sends to another node. Successful delivery carries no consensus or durability guarantee. */
  CompletionStage<Void> send(NodeId destination, M message);
}
