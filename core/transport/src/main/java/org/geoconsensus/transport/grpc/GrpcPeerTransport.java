package org.geoconsensus.transport.grpc;

import com.google.protobuf.Empty;
import com.google.protobuf.MessageLite;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.config.ClusterConfig;
import org.geoconsensus.metrics.MessageMetric;
import org.geoconsensus.metrics.MessageMetric.Kind;
import org.geoconsensus.metrics.MessageMetric.Path;
import org.geoconsensus.transport.PeerTransport;

/** Sends the protocol's protobuf message over persistent peer channels. */
public final class GrpcPeerTransport<M extends MessageLite>
    implements PeerTransport<M>, AutoCloseable {
  private final NodeId local;
  private final MethodDescriptor<M, Empty> method;
  private final BiConsumer<NodeId, M> inbox;
  private final Duration timeout;
  private final Consumer<MessageMetric> metrics;
  private final GrpcChannels channels;
  private volatile boolean closed;

  /** Inbox implementations post to the runtime and throw if it rejects intake. */
  public GrpcPeerTransport(
      NodeId local,
      ClusterConfig cluster,
      MethodDescriptor<M, Empty> method,
      BiConsumer<NodeId, M> inbox,
      Duration timeout,
      GrpcLimits limits,
      Consumer<MessageMetric> metrics) {
    this.local = Objects.requireNonNull(local, "local");
    this.method = Objects.requireNonNull(method, "method");
    if (method.getType() != MethodDescriptor.MethodType.UNARY || timeout.toNanos() <= 0) {
      throw new IllegalArgumentException("Peer RPC must be unary with a positive timeout");
    }
    this.inbox = Objects.requireNonNull(inbox, "inbox");
    this.timeout = timeout;
    this.metrics = metrics;
    var region =
        cluster.nodes().stream()
            .filter(node -> node.id().equals(local))
            .findFirst()
            .orElseThrow(() -> new IllegalArgumentException("Local node is outside the cluster"))
            .regionId();
    channels =
        new GrpcChannels(
            cluster.nodes().stream().filter(node -> !node.id().equals(local)).toList(),
            local,
            region,
            limits,
            metrics);
  }

  @Override
  public CompletionStage<Void> send(NodeId destination, M message) {
    if (local.equals(destination)) {
      if (closed) {
        return CompletableFuture.failedStage(
            Status.UNAVAILABLE.withDescription("Peer transport is closed").asRuntimeException());
      }
      try {
        inbox.accept(local, Objects.requireNonNull(message, "message"));
        metrics.accept(new MessageMetric(Path.SELF, Kind.LOCAL_EFFECT, 0));
        return CompletableFuture.completedStage(null);
      } catch (RuntimeException cause) {
        return CompletableFuture.failedStage(cause);
      }
    }
    return channels.unary(destination, method, message, timeout).thenApply(ignored -> null);
  }

  /** Sends a directed request with an application response over the existing peer channels. */
  public <Q extends MessageLite, R extends MessageLite> CompletionStage<R> request(
      NodeId destination, MethodDescriptor<Q, R> method, Q message, Duration deadline) {
    return channels.unary(destination, method, message, deadline);
  }

  public GrpcServer.Binding<M, Empty> binding() {
    return GrpcServer.peer(method, inbox);
  }

  @Override
  public void close() {
    closed = true;
    channels.close();
  }
}
