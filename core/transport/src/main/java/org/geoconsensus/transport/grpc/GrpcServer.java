package org.geoconsensus.transport.grpc;

import static java.util.concurrent.TimeUnit.SECONDS;

import com.google.protobuf.Empty;
import com.google.protobuf.MessageLite;
import io.grpc.Context;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerMethodDefinition;
import io.grpc.ServerServiceDefinition;
import io.grpc.ServerStreamTracer;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.metrics.MessageMetric;
import org.geoconsensus.metrics.MessageMetric.Kind;
import org.geoconsensus.metrics.MessageMetric.Path;

/** Persistent, plaintext unary server. Handlers and metric sinks must be nonblocking. */
public final class GrpcServer implements AutoCloseable {
  private static final Context.Key<NodeId> PEER = Context.key("peer");
  private final Server server;

  private GrpcServer(Server server) {
    this.server = server;
  }

  /** Binds one protocol-owned message per RPC. The empty receipt represents transport intake. */
  public static <M extends MessageLite> Binding<M, Empty> peer(
      MethodDescriptor<M, Empty> method, BiConsumer<NodeId, M> inbox) {
    return new Binding<>(
        method,
        message -> {
          var sender = PEER.get();
          if (sender == null) {
            return CompletableFuture.failedStage(
                Status.INVALID_ARGUMENT.withDescription("Unknown peer").asRuntimeException());
          }
          inbox.accept(sender, message);
          return CompletableFuture.completedStage(Empty.getDefaultInstance());
        },
        true);
  }

  public static GrpcServer start(
      InetSocketAddress address,
      Set<NodeId> allowedPeers,
      GrpcLimits limits,
      Consumer<MessageMetric> metrics,
      List<Binding<?, ?>> bindings)
      throws IOException {
    var peers = Set.copyOf(allowedPeers);
    Objects.requireNonNull(metrics, "metrics");
    var slots = new Semaphore(limits.inFlightCalls());
    var builder =
        NettyServerBuilder.forAddress(address)
            .directExecutor()
            .maxConcurrentCallsPerConnection(limits.inFlightCalls())
            .maxInboundMessageSize(limits.messageBytes());
    var services = new HashMap<String, ServerServiceDefinition.Builder>();
    var byMethod = new HashMap<String, Binding<?, ?>>();
    for (var binding : bindings) {
      if (byMethod.putIfAbsent(binding.method.getFullMethodName(), binding) != null) {
        throw new IllegalArgumentException(
            "Duplicate gRPC method: " + binding.method.getFullMethodName());
      }
      services
          .computeIfAbsent(binding.method.getServiceName(), ServerServiceDefinition::builder)
          .addMethod(binding.bind(slots, limits));
    }
    services.values().forEach(service -> builder.addService(service.build()));
    builder.addStreamTracerFactory(
        new ServerStreamTracer.Factory() {
          @Override
          public ServerStreamTracer newServerStreamTracer(String method, Metadata headers) {
            var binding = byMethod.get(method);
            if (binding == null) {
              return new ServerStreamTracer() {};
            }
            if (binding.peer) {
              var sender = knownSender(headers, peers);
              return new ServerStreamTracer() {
                @Override
                public Context filterContext(Context context) {
                  return sender == null ? context : context.withValue(PEER, sender);
                }
              };
            }
            return new ServerStreamTracer() {
              @Override
              public void outboundMessageSent(int sequence, long wireBytes, long payloadBytes) {
                metrics.accept(new MessageMetric(Path.CLIENT, Kind.RESPONSE, payloadBytes));
              }
            };
          }
        });
    return new GrpcServer(builder.build().start());
  }

  public int port() {
    return server.getPort();
  }

  @Override
  public void close() throws InterruptedException {
    if (!server.shutdownNow().awaitTermination(5, SECONDS)) {
      throw new IllegalStateException("gRPC server did not terminate");
    }
  }

  private static NodeId knownSender(Metadata headers, Set<NodeId> peers) {
    try {
      var source = new NodeId(Integer.parseInt(headers.get(GrpcChannels.SENDER)));
      return peers.contains(source) ? source : null;
    } catch (IllegalArgumentException cause) {
      return null;
    }
  }

  public static final class Binding<Q extends MessageLite, R extends MessageLite> {
    private final MethodDescriptor<Q, R> method;
    private final Function<Q, CompletionStage<R>> handler;
    private final boolean peer;

    Binding(MethodDescriptor<Q, R> method, Function<Q, CompletionStage<R>> handler, boolean peer) {
      if (method.getType() != MethodDescriptor.MethodType.UNARY) {
        throw new IllegalArgumentException("gRPC bindings must be unary");
      }
      this.method = method;
      this.handler = Objects.requireNonNull(handler, "handler");
      this.peer = peer;
    }

    private ServerMethodDefinition<Q, R> bind(Semaphore slots, GrpcLimits limits) {
      return ServerMethodDefinition.create(
          method,
          ServerCalls.asyncUnaryCall(
              (request, observer) -> call(request, observer, slots, limits)));
    }

    private void call(Q request, StreamObserver<R> observer, Semaphore slots, GrpcLimits limits) {
      if (!slots.tryAcquire()) {
        observer.onError(
            Status.RESOURCE_EXHAUSTED
                .withDescription("Inbound gRPC call limit")
                .asRuntimeException());
        return;
      }
      try {
        var stage = Objects.requireNonNull(handler.apply(request), "RPC completion stage");
        stage.whenComplete((reply, failure) -> finish(reply, failure, observer, slots, limits));
      } catch (RuntimeException cause) {
        slots.release();
        observer.onError(status(cause));
      }
    }

    private void finish(
        R reply,
        Throwable failure,
        StreamObserver<R> observer,
        Semaphore slots,
        GrpcLimits limits) {
      try {
        if (observer instanceof ServerCallStreamObserver<R> stream && stream.isCancelled()) {
          return;
        }
        if (failure != null) {
          observer.onError(status(failure));
        } else if (reply == null) {
          observer.onError(
              Status.INTERNAL.withDescription("Missing unary reply").asRuntimeException());
        } else if (reply.getSerializedSize() > limits.messageBytes()) {
          observer.onError(
              Status.RESOURCE_EXHAUSTED
                  .withDescription("Outbound gRPC reply limit")
                  .asRuntimeException());
        } else {
          observer.onNext(reply);
          observer.onCompleted();
        }
      } finally {
        slots.release();
      }
    }
  }

  private static RuntimeException status(Throwable cause) {
    if (cause instanceof CompletionException && cause.getCause() != null) {
      cause = cause.getCause();
    }
    if (cause instanceof RejectedExecutionException) {
      return Status.RESOURCE_EXHAUSTED
          .withDescription("Application intake overloaded")
          .asRuntimeException();
    }
    if (cause instanceof IllegalArgumentException) {
      return Status.INVALID_ARGUMENT
          .withDescription("Invalid application message")
          .asRuntimeException();
    }
    var existing = Status.fromThrowable(cause);
    return existing.getCode() == Status.Code.UNKNOWN
        ? Status.INTERNAL.withDescription("Application handler failed").asRuntimeException()
        : existing.asRuntimeException();
  }
}
