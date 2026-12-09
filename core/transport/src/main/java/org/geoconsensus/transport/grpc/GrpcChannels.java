package org.geoconsensus.transport.grpc;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

import com.google.protobuf.MessageLite;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientInterceptors;
import io.grpc.ClientStreamTracer;
import io.grpc.ConnectivityState;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RegionId;
import org.geoconsensus.common.config.NodeConfig;
import org.geoconsensus.metrics.MessageMetric;
import org.geoconsensus.metrics.MessageMetric.Kind;
import org.geoconsensus.metrics.MessageMetric.Path;

/** One reusable channel and bounded admission per destination. */
final class GrpcChannels implements AutoCloseable {
  static final Metadata.Key<String> SENDER =
      Metadata.Key.of("gcb-peer-id", Metadata.ASCII_STRING_MARSHALLER);

  private final Map<NodeId, Connection> connections = new HashMap<>();
  private final GrpcLimits limits;
  private final Consumer<MessageMetric> metrics;

  GrpcChannels(
      List<NodeConfig> destinations,
      NodeId source,
      RegionId region,
      GrpcLimits limits,
      Consumer<MessageMetric> metrics) {
    this.limits = Objects.requireNonNull(limits, "limits");
    this.metrics = Objects.requireNonNull(metrics, "metrics");
    var headers = new Metadata();
    if (source != null) {
      headers.put(SENDER, Integer.toString(source.value()));
    }
    try {
      for (var destination : destinations) {
        var channel =
            NettyChannelBuilder.forAddress(destination.peerAddress())
                .usePlaintext()
                .disableRetry()
                .disableServiceConfigLookUp()
                .directExecutor()
                .maxInboundMessageSize(limits.messageBytes())
                .build();
        Channel calls =
            source == null
                ? channel
                : ClientInterceptors.intercept(
                    channel, MetadataUtils.newAttachHeadersInterceptor(headers));
        Path path =
            source == null
                ? Path.CLIENT
                : destination.regionId().equals(region) ? Path.PEER_INTRA_REGION : Path.PEER_WAN;
        connections.put(
            destination.id(),
            new Connection(channel, calls, path, new Semaphore(limits.inFlightCalls())));
      }
    } catch (RuntimeException cause) {
      close();
      throw cause;
    }
  }

  <Q extends MessageLite, R extends MessageLite> CompletionStage<R> unary(
      NodeId destination, MethodDescriptor<Q, R> method, Q request, Duration timeout) {
    long timeoutNanos = timeout.toNanos();
    if (timeoutNanos <= 0) {
      throw new IllegalArgumentException("RPC timeout must be positive");
    }
    var connection = connections.get(destination);
    if (connection == null) {
      return CompletableFuture.failedStage(
          Status.INVALID_ARGUMENT
              .withDescription("Unknown or non-local destination")
              .asRuntimeException());
    }
    if (request.getSerializedSize() > limits.messageBytes() || !connection.slots().tryAcquire()) {
      metrics.accept(new MessageMetric(connection.path(), Kind.UNSERIALIZED_REQUEST_FAILURE, 0));
      return CompletableFuture.failedStage(
          Status.RESOURCE_EXHAUSTED
              .withDescription("Outbound gRPC call or message limit")
              .asRuntimeException());
    }

    var attempt = new Attempt<R>(connection);
    try {
      var options =
          CallOptions.DEFAULT
              .withDeadlineAfter(timeoutNanos, NANOSECONDS)
              .withMaxOutboundMessageSize(limits.messageBytes())
              .withStreamTracerFactory(attempt.tracerFactory());
      ClientCalls.asyncUnaryCall(connection.calls().newCall(method, options), request, attempt);
    } catch (RuntimeException cause) {
      attempt.onError(cause);
    }
    return attempt.completion.minimalCompletionStage();
  }

  boolean isReady(NodeId destination) {
    var connection = connections.get(destination);
    return connection != null && connection.channel().getState(true) == ConnectivityState.READY;
  }

  @Override
  public void close() {
    connections.values().forEach(connection -> connection.channel().shutdownNow());
  }

  private record Connection(ManagedChannel channel, Channel calls, Path path, Semaphore slots) {}

  private final class Attempt<R> implements StreamObserver<R> {
    private final Connection connection;
    private final AtomicBoolean serialized = new AtomicBoolean();
    private final AtomicBoolean finished = new AtomicBoolean();
    private final CompletableFuture<R> completion = new CompletableFuture<>();
    private R response;

    private Attempt(Connection connection) {
      this.connection = connection;
    }

    private ClientStreamTracer.Factory tracerFactory() {
      return new ClientStreamTracer.Factory() {
        @Override
        public ClientStreamTracer newClientStreamTracer(
            ClientStreamTracer.StreamInfo info, Metadata headers) {
          return new ClientStreamTracer() {
            @Override
            public void outboundMessageSent(int sequence, long wireBytes, long payloadBytes) {
              serialized.set(true);
              metrics.accept(new MessageMetric(connection.path(), Kind.REQUEST, payloadBytes));
            }
          };
        }
      };
    }

    @Override
    public void onNext(R value) {
      response = value;
    }

    @Override
    public void onError(Throwable cause) {
      if (finished.compareAndSet(false, true)) {
        connection.slots().release();
        if (!serialized.get()) {
          metrics.accept(
              new MessageMetric(connection.path(), Kind.UNSERIALIZED_REQUEST_FAILURE, 0));
        }
        completion.completeExceptionally(cause);
      }
    }

    @Override
    public void onCompleted() {
      if (response == null) {
        onError(Status.INTERNAL.withDescription("Missing unary response").asRuntimeException());
      } else if (finished.compareAndSet(false, true)) {
        connection.slots().release();
        completion.complete(response);
      }
    }
  }
}
