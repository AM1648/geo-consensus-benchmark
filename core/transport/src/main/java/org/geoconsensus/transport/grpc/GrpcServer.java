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
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.config.ClusterConfig;
import org.geoconsensus.common.config.NodeConfig;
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
    return peerBinding(
        method,
        (sender, message) -> {
          inbox.accept(sender, message);
          return CompletableFuture.completedStage(Empty.getDefaultInstance());
        },
        BindingKind.PEER_RECEIPT);
  }

  /** Binds a peer RPC that returns an application response. */
  public static <Q extends MessageLite, R extends MessageLite> Binding<Q, R> peerRequest(
      MethodDescriptor<Q, R> method, Function<Q, CompletionStage<R>> handler) {
    Objects.requireNonNull(handler, "handler");
    return peerBinding(
        method, (sender, request) -> handler.apply(request), BindingKind.PEER_REQUEST);
  }

  /** Binds a peer RPC that also needs the receiving context's fixed-membership sender. */
  public static <Q extends MessageLite, R extends MessageLite> Binding<Q, R> peerRequest(
      MethodDescriptor<Q, R> method, BiFunction<NodeId, Q, CompletionStage<R>> handler) {
    return peerBinding(method, Objects.requireNonNull(handler), BindingKind.PEER_REQUEST);
  }

  private static <Q extends MessageLite, R extends MessageLite> Binding<Q, R> peerBinding(
      MethodDescriptor<Q, R> method,
      BiFunction<NodeId, Q, CompletionStage<R>> handler,
      BindingKind kind) {
    return new Binding<>(
        method,
        request -> {
          var sender = PEER.get();
          return sender == null
              ? CompletableFuture.failedStage(
                  Status.INVALID_ARGUMENT.withDescription("Unknown peer").asRuntimeException())
              : handler.apply(sender, request);
        },
        kind);
  }

  public static GrpcServer start(
      InetSocketAddress address,
      Set<NodeId> allowedPeers,
      GrpcLimits limits,
      Consumer<MessageMetric> metrics,
      List<Binding<?, ?>> bindings)
      throws IOException {
    return start(
        address,
        allowedPeers.stream()
            .collect(
                Collectors.toUnmodifiableMap(
                    Function.identity(), ignored -> Path.PEER_INTRA_REGION)),
        limits,
        limits.inFlightCalls(),
        metrics,
        bindings);
  }

  /** Reserves inbound capacity for protocol receipts while commands wait for commitment. */
  public static GrpcServer start(
      NodeConfig local,
      ClusterConfig cluster,
      GrpcLimits limits,
      int commandCalls,
      Consumer<MessageMetric> metrics,
      List<Binding<?, ?>> bindings)
      throws IOException {
    var peers =
        cluster.nodes().stream()
            .filter(member -> !member.id().equals(local.id()))
            .collect(
                Collectors.toUnmodifiableMap(
                    NodeConfig::id,
                    member ->
                        member.regionId().equals(local.regionId())
                            ? Path.PEER_INTRA_REGION
                            : Path.PEER_WAN));
    return start(local.peerAddress(), peers, limits, commandCalls, metrics, bindings);
  }

  static GrpcServer start(
      InetSocketAddress address,
      Map<NodeId, Path> peers,
      GrpcLimits limits,
      int commandCalls,
      Consumer<MessageMetric> metrics,
      List<Binding<?, ?>> bindings)
      throws IOException {
    if (commandCalls <= 0 || commandCalls > limits.inFlightCalls()) {
      throw new IllegalArgumentException("Invalid gRPC command call limit");
    }
    Objects.requireNonNull(metrics, "metrics");
    var slots = new Semaphore(limits.inFlightCalls());
    var commandSlots = new Semaphore(commandCalls);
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
          .addMethod(binding.bind(slots, commandSlots, limits));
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
            var sender =
                binding.kind == BindingKind.CLIENT ? null : knownSender(headers, peers.keySet());
            Path path =
                binding.kind == BindingKind.CLIENT
                    ? Path.CLIENT
                    : (sender == null ? null : peers.get(sender));
            return new ServerStreamTracer() {
              @Override
              public Context filterContext(Context context) {
                return sender == null ? context : context.withValue(PEER, sender);
              }

              @Override
              public void outboundMessageSent(int sequence, long wireBytes, long payloadBytes) {
                if (path != null && binding.kind != BindingKind.PEER_RECEIPT) {
                  metrics.accept(new MessageMetric(path, Kind.RESPONSE, payloadBytes));
                }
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

  enum BindingKind {
    CLIENT,
    PEER_RECEIPT,
    PEER_REQUEST
  }

  public static final class Binding<Q extends MessageLite, R extends MessageLite> {
    private final MethodDescriptor<Q, R> method;
    private final Function<Q, CompletionStage<R>> handler;
    private final BindingKind kind;

    Binding(
        MethodDescriptor<Q, R> method, Function<Q, CompletionStage<R>> handler, BindingKind kind) {
      if (method.getType() != MethodDescriptor.MethodType.UNARY) {
        throw new IllegalArgumentException("gRPC bindings must be unary");
      }
      this.method = method;
      this.handler = Objects.requireNonNull(handler, "handler");
      this.kind = kind;
    }

    private ServerMethodDefinition<Q, R> bind(
        Semaphore slots, Semaphore commandSlots, GrpcLimits limits) {
      return ServerMethodDefinition.create(
          method,
          ServerCalls.asyncUnaryCall(
              (request, observer) -> call(request, observer, slots, commandSlots, limits)));
    }

    private void call(
        Q request,
        StreamObserver<R> observer,
        Semaphore slots,
        Semaphore commandSlots,
        GrpcLimits limits) {
      boolean command = kind != BindingKind.PEER_RECEIPT;
      if (command && !commandSlots.tryAcquire()) {
        reject(observer);
        return;
      }
      if (!slots.tryAcquire()) {
        if (command) {
          commandSlots.release();
        }
        reject(observer);
        return;
      }
      Runnable release =
          () -> {
            slots.release();
            if (command) {
              commandSlots.release();
            }
          };
      try {
        var stage = Objects.requireNonNull(handler.apply(request), "RPC completion stage");
        stage.whenComplete((reply, failure) -> finish(reply, failure, observer, release, limits));
      } catch (RuntimeException cause) {
        release.run();
        observer.onError(status(cause));
      }
    }

    private static void reject(StreamObserver<?> observer) {
      observer.onError(
          Status.RESOURCE_EXHAUSTED
              .withDescription("Inbound gRPC call limit")
              .asRuntimeException());
    }

    private void finish(
        R reply,
        Throwable failure,
        StreamObserver<R> observer,
        Runnable release,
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
        release.run();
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
