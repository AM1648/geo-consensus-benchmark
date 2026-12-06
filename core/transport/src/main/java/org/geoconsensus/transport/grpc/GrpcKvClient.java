package org.geoconsensus.transport.grpc;

import com.google.protobuf.ByteString;
import com.google.protobuf.Empty;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import java.util.function.Function;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RegionId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.config.ClusterConfig;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.common.kv.KvValue;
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
    channels = new GrpcChannels(local, null, region, limits, metrics);
  }

  public CompletionStage<KvResult> execute(
      NodeId destination, KvCommand command, Duration timeout) {
    var request =
        KvRequest.newBuilder()
            .setClientId(checkedString(command.requestId().clientId().value()))
            .setSequenceNumber(command.requestId().sequenceNumber())
            .setKey(checkedString(command.key()));
    switch (command) {
      case KvCommand.Get ignored -> request.setGet(Empty.getDefaultInstance());
      case KvCommand.Put put -> request.setPutValue(ByteString.copyFrom(put.value().bytes()));
    }
    return channels
        .unary(destination, KvServiceGrpc.getExecuteMethod(), request.build(), timeout)
        .thenApply(reply -> decodeReply(reply, command));
  }

  /** Supplies the ordered protocol path. Resolve success only after durable execution. */
  public static GrpcServer.Binding<KvRequest, KvResponse> binding(
      Function<KvCommand, CompletionStage<KvResult>> submit) {
    Objects.requireNonNull(submit, "submit");
    return new GrpcServer.Binding<>(
        KvServiceGrpc.getExecuteMethod(),
        request -> submit.apply(decodeCommand(request)).thenApply(GrpcKvClient::encodeReply),
        false);
  }

  private static KvCommand decodeCommand(KvRequest request) {
    var id = new RequestId(new ClientId(request.getClientId()), request.getSequenceNumber());
    return switch (request.getOperationCase()) {
      case GET -> new KvCommand.Get(id, request.getKey());
      case PUT_VALUE ->
          new KvCommand.Put(id, request.getKey(), new KvValue(request.getPutValue().toByteArray()));
      case OPERATION_NOT_SET -> throw new IllegalArgumentException("Missing register operation");
    };
  }

  private static KvResponse encodeReply(KvResult result) {
    var reply = KvResponse.newBuilder();
    return switch (result) {
      case KvResult.Get get -> reply.setGetValue(ByteString.copyFrom(get.value().bytes())).build();
      case KvResult.Put ignored -> reply.setPutOk(Empty.getDefaultInstance()).build();
    };
  }

  private static KvResult decodeReply(KvResponse reply, KvCommand command) {
    if (reply.hasGetValue() && command instanceof KvCommand.Get) {
      return new KvResult.Get(new KvValue(reply.getGetValue().toByteArray()));
    }
    if (reply.hasPutOk() && command instanceof KvCommand.Put) {
      return KvResult.Put.OK;
    }
    throw new IllegalArgumentException("Unexpected register response");
  }

  private static String checkedString(String value) {
    if (!StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
      throw new IllegalArgumentException("Protobuf strings must be valid Unicode");
    }
    return value;
  }

  @Override
  public void close() {
    channels.close();
  }
}
