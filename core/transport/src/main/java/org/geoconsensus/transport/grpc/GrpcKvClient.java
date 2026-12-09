package org.geoconsensus.transport.grpc;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import java.util.function.Function;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RegionId;
import org.geoconsensus.common.config.ClusterConfig;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.metrics.MessageMetric;
import org.geoconsensus.transport.proto.kv.v1.KvRequest;
import org.geoconsensus.transport.proto.kv.v1.KvResponse;
import org.geoconsensus.transport.proto.kv.v1.KvServiceGrpc;

/** Unary client RPCs over persistent channels to replicas in the client's own region. */
public final class GrpcKvClient implements AutoCloseable {
  private final GrpcChannels channels;

  public GrpcKvClient(
      RegionId region, ClusterConfig cluster, GrpcLimits limits, Consumer<MessageMetric> metrics) {
    var local = cluster.nodes().stream().filter(node -> node.regionId().equals(region)).toList();
    if (local.isEmpty()) {
      throw new IllegalArgumentException("Client region has no replicas");
    }
    KvServiceGrpc
        .getExecuteMethod(); // Initialize the method and protobuf marshallers before arrivals.
    channels = new GrpcChannels(local, null, region, limits, metrics);
  }

  public CompletionStage<KvResult> execute(
      NodeId destination, KvCommand command, Duration timeout) {
    return channels
        .unary(destination, KvServiceGrpc.getExecuteMethod(), KvWire.encode(command), timeout)
        .thenApply(reply -> KvWire.decodeReply(reply, command));
  }

  /** Checks transport reachability and starts connecting an idle local channel. */
  public boolean isReady(NodeId destination) {
    return channels.isReady(destination);
  }

  /** Supplies the ordered protocol path. Resolve success only after durable execution. */
  public static GrpcServer.Binding<KvRequest, KvResponse> binding(
      Function<KvCommand, CompletionStage<KvResult>> submit) {
    Objects.requireNonNull(submit, "submit");
    return new GrpcServer.Binding<>(
        KvServiceGrpc.getExecuteMethod(),
        request -> submit.apply(KvWire.decode(request)).thenApply(KvWire::encodeReply),
        GrpcServer.BindingKind.CLIENT);
  }

  @Override
  public void close() {
    channels.close();
  }
}
