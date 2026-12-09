package org.geoconsensus.transport.grpc;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.google.protobuf.Empty;
import com.google.protobuf.StringValue;
import io.grpc.Attributes;
import io.grpc.MethodDescriptor;
import io.grpc.ServerServiceDefinition;
import io.grpc.ServerTransportFilter;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ServerCalls;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RegionId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.config.ClusterConfig;
import org.geoconsensus.common.config.NodeConfig;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.metrics.MessageMetric;
import org.geoconsensus.metrics.MessageMetric.Kind;
import org.geoconsensus.metrics.MessageMetric.Path;
import org.geoconsensus.transport.proto.kv.v1.KvRequest;
import org.geoconsensus.transport.proto.kv.v1.KvResponse;
import org.geoconsensus.transport.proto.kv.v1.KvServiceGrpc;
import org.junit.jupiter.api.Test;

class GrpcTransportTest {
  private static final NodeId A = new NodeId(0);
  private static final NodeId B = new NodeId(1);
  private static final NodeId C = new NodeId(2);
  private static final RegionId WEST = new RegionId("west");
  private static final RegionId EAST = new RegionId("east");
  private static final Duration TIMEOUT = Duration.ofSeconds(5);
  private static final GrpcLimits LIMITS = new GrpcLimits(8, 8_192);
  private static final MethodDescriptor<StringValue, Empty> PEER =
      MethodDescriptor.<StringValue, Empty>newBuilder()
          .setType(MethodDescriptor.MethodType.UNARY)
          .setFullMethodName("geoconsensus.test.v1.Peer/Receive")
          .setRequestMarshaller(ProtoUtils.marshaller(StringValue.getDefaultInstance()))
          .setResponseMarshaller(ProtoUtils.marshaller(Empty.getDefaultInstance()))
          .build();

  @Test
  void sendsTypedPeerMessagesAndAccountsForLocalRegionalAndWanDelivery() throws Exception {
    var metrics = new ConcurrentLinkedQueue<MessageMetric>();
    var received = new ConcurrentLinkedQueue<Delivery>();
    var message = StringValue.of("peer message");
    try (var west = startPeer(B, received, metrics);
        var east = startPeer(C, received, metrics);
        var peers =
            new GrpcPeerTransport<>(
                A,
                cluster(node(A, WEST, 1), node(B, WEST, west.port()), node(C, EAST, east.port())),
                PEER,
                (sender, value) -> received.add(new Delivery(A, sender, value)),
                TIMEOUT,
                LIMITS,
                metrics::add)) {
      await(peers.send(A, message));
      await(peers.send(B, message));
      await(peers.send(B, message)); // Explicit retransmission over the existing channel.
      await(peers.send(C, message));
    }

    assertThat(received)
        .containsExactly(
            new Delivery(A, A, message),
            new Delivery(B, A, message),
            new Delivery(B, A, message),
            new Delivery(C, A, message));
    assertThat(metrics)
        .containsExactly(
            new MessageMetric(Path.SELF, Kind.LOCAL_EFFECT, 0),
            request(Path.PEER_INTRA_REGION, message.getSerializedSize()),
            request(Path.PEER_INTRA_REGION, message.getSerializedSize()),
            request(Path.PEER_WAN, message.getSerializedSize()));
    assertThat(metrics.stream().mapToLong(MessageMetric::framedBytes).sum())
        .isEqualTo(3L * (message.getSerializedSize() + 5));
  }

  @Test
  void reusesOneHttp2ConnectionForRepeatedUnaryCalls() throws Exception {
    var connections = new AtomicInteger();
    var service =
        ServerServiceDefinition.builder(PEER.getServiceName())
            .addMethod(
                PEER,
                ServerCalls.asyncUnaryCall((message, reply) -> {
                  reply.onNext(Empty.getDefaultInstance());
                  reply.onCompleted();
                }))
            .build();
    var server =
        NettyServerBuilder.forAddress(address(0))
            .addService(service)
            .addTransportFilter(
                new ServerTransportFilter() {
                  @Override
                  public Attributes transportReady(Attributes attributes) {
                    connections.incrementAndGet();
                    return attributes;
                  }
                })
            .build()
            .start();
    try (var peers =
        new GrpcPeerTransport<>(
            A,
            cluster(node(A, WEST, 1), node(B, WEST, server.getPort())),
            PEER,
            (sender, message) -> {},
            TIMEOUT,
            LIMITS,
            ignored -> {})) {
      await(peers.send(B, StringValue.of("one")));
      await(peers.send(B, StringValue.of("two")));
      assertThat(connections.get()).isEqualTo(1);
    } finally {
      assertThat(server.shutdownNow().awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  void roundTripsKvCommandsAndCountsRequestAndReplyFrames() throws Exception {
    var metrics = new ConcurrentLinkedQueue<MessageMetric>();
    var received = new ConcurrentLinkedQueue<KvCommand>();
    var readValue = BenchmarkData.initialValue(0);
    var writeValue = BenchmarkData.writeValue(1);
    var get = new KvCommand.Get(id(Long.MAX_VALUE), "key-0");
    var put = new KvCommand.Put(id(2), "key-1", writeValue);
    try (var server =
            startKv(
                GrpcKvClient.binding(command -> {
                  received.add(command);
                  KvResult result =
                      command instanceof KvCommand.Get
                          ? new KvResult.Get(readValue)
                          : KvResult.Put.OK;
                  return CompletableFuture.completedStage(result);
                }),
                LIMITS,
                metrics);
        var client =
            new GrpcKvClient(
                WEST,
                cluster(node(B, WEST, server.port()), node(C, EAST, 1)),
                LIMITS,
                metrics::add)) {
      assertThat(await(client.execute(B, get, TIMEOUT))).isEqualTo(new KvResult.Get(readValue));
      assertThat(await(client.execute(B, put, TIMEOUT))).isEqualTo(KvResult.Put.OK);
      assertStatus(client.execute(C, get, TIMEOUT), Status.Code.INVALID_ARGUMENT);
    }
    assertThat(received).containsExactly(get, put);

    var getRequest =
        KvRequest.newBuilder()
            .setClientId("client")
            .setSequenceNumber(Long.MAX_VALUE)
            .setKey("key-0")
            .setGet(Empty.getDefaultInstance())
            .build();
    var putRequest =
        KvRequest.newBuilder()
            .setClientId("client")
            .setSequenceNumber(2)
            .setKey("key-1")
            .setPutValue(ByteString.copyFrom(writeValue.bytes()))
            .build();
    var getReply =
        KvResponse.newBuilder().setGetValue(ByteString.copyFrom(readValue.bytes())).build();
    var putReply = KvResponse.newBuilder().setPutOk(Empty.getDefaultInstance()).build();
    assertThat(metrics)
        .containsExactly(
            request(Path.CLIENT, getRequest.getSerializedSize()),
            new MessageMetric(Path.CLIENT, Kind.RESPONSE, getReply.getSerializedSize()),
            request(Path.CLIENT, putRequest.getSerializedSize()),
            new MessageMetric(Path.CLIENT, Kind.RESPONSE, putReply.getSerializedSize()));
    assertThat(metrics.stream().mapToLong(MessageMetric::framedBytes).sum())
        .isEqualTo(
            getRequest.getSerializedSize()
                + putRequest.getSerializedSize()
                + getReply.getSerializedSize()
                + putReply.getSerializedSize()
                + 20L);
  }

  @Test
  void rejectsOverloadAtBothEndsAndCountsOnlySerializedRequests() throws Exception {
    var limits = new GrpcLimits(1, 8_192);
    var metrics = new ConcurrentLinkedQueue<MessageMetric>();
    var entered = new CompletableFuture<KvCommand>();
    var result = new CompletableFuture<KvResult>();
    var get = new KvCommand.Get(id(1), "key-0");
    try (var server =
        startKv(
            GrpcKvClient.binding(command -> {
              entered.complete(command);
              return result;
            }),
            limits,
            metrics)) {
      var config = cluster(node(B, WEST, server.port()));
      try (var first = new GrpcKvClient(WEST, config, limits, metrics::add);
          var second = new GrpcKvClient(WEST, config, limits, metrics::add)) {
        var accepted = first.execute(B, get, TIMEOUT);
        assertThat(await(entered)).isEqualTo(get);
        assertThat(accepted.toCompletableFuture()).isNotDone();
        assertStatus(first.execute(B, get, TIMEOUT), Status.Code.RESOURCE_EXHAUSTED);
        assertStatus(second.execute(B, get, TIMEOUT), Status.Code.RESOURCE_EXHAUSTED);
        result.complete(new KvResult.Get(BenchmarkData.initialValue(0)));
        await(accepted);
      }
    }

    assertThat(metrics)
        .extracting(MessageMetric::kind)
        .containsExactly(
            Kind.REQUEST, Kind.UNSERIALIZED_REQUEST_FAILURE, Kind.REQUEST, Kind.RESPONSE);
  }

  @Test
  void surfacesFailedCallsWithoutRetryingOrCountingStatusAsApplicationData() throws Exception {
    var metrics = new ConcurrentLinkedQueue<MessageMetric>();
    var calls = new AtomicInteger();
    var get = new KvCommand.Get(id(1), "key-0");
    try (var server =
        startKv(
            GrpcKvClient.binding(command -> {
              calls.incrementAndGet();
              return CompletableFuture.failedStage(Status.UNAVAILABLE.asRuntimeException());
            }),
            LIMITS,
            metrics)) {
      var target = node(B, WEST, server.port());
      try (var client = new GrpcKvClient(WEST, cluster(target), LIMITS, metrics::add);
          var raw = new GrpcChannels(List.of(target), null, WEST, LIMITS, metrics::add)) {
        assertStatus(client.execute(B, get, TIMEOUT), Status.Code.UNAVAILABLE);
        assertStatus(
            raw.unary(B, KvServiceGrpc.getExecuteMethod(), KvRequest.getDefaultInstance(), TIMEOUT),
            Status.Code.INVALID_ARGUMENT);
        assertStatus(
            client.execute(B, new KvCommand.Get(id(2), "x".repeat(9_000)), TIMEOUT),
            Status.Code.RESOURCE_EXHAUSTED);
      }
    }
    assertThat(calls.get()).isEqualTo(1);
    assertThat(metrics)
        .extracting(MessageMetric::kind)
        .containsExactly(Kind.REQUEST, Kind.REQUEST, Kind.UNSERIALIZED_REQUEST_FAILURE);
    assertThat(List.copyOf(metrics).get(1).framedBytes()).isEqualTo(5);
  }

  @Test
  void countsForwardedPeerRepliesAndReservesCapacityForReplication() throws Exception {
    var limits = new GrpcLimits(2, 8_192);
    var metrics = new ConcurrentLinkedQueue<MessageMetric>();
    var receipts = new ConcurrentLinkedQueue<NodeId>();
    var entered = new CompletableFuture<StringValue>();
    var result = new CompletableFuture<StringValue>();
    var forward =
        MethodDescriptor.<StringValue, StringValue>newBuilder()
            .setType(MethodDescriptor.MethodType.UNARY)
            .setFullMethodName("geoconsensus.test.v1.Peer/Forward")
            .setRequestMarshaller(ProtoUtils.marshaller(StringValue.getDefaultInstance()))
            .setResponseMarshaller(ProtoUtils.marshaller(StringValue.getDefaultInstance()))
            .build();
    try (var server =
            GrpcServer.start(
                address(0),
                Map.of(A, Path.PEER_WAN),
                limits,
                1,
                metrics::add,
                List.of(
                    GrpcServer.peerRequest(
                        forward,
                        request -> {
                          entered.complete(request);
                          return result;
                        }),
                    GrpcServer.peer(PEER, (from, value) -> receipts.add(from))));
        var transport =
            new GrpcPeerTransport<>(
                A,
                cluster(node(A, WEST, 1), node(B, EAST, server.port())),
                PEER,
                (sender, value) -> {},
                TIMEOUT,
                limits,
                metrics::add)) {
      var request = StringValue.of("command");
      var accepted = transport.request(B, forward, request, TIMEOUT);
      assertThat(await(entered)).isEqualTo(request);
      assertStatus(transport.request(B, forward, request, TIMEOUT), Status.Code.RESOURCE_EXHAUSTED);
      await(transport.send(B, StringValue.of("replication")));
      assertThat(receipts).containsExactly(A);
      assertThat(accepted.toCompletableFuture()).isNotDone();
      var reply = StringValue.of("committed");
      result.complete(reply);
      assertThat(await(accepted)).isEqualTo(reply);
      assertThat(metrics.stream().filter(metric -> metric.kind() == Kind.RESPONSE))
          .containsExactly(
              new MessageMetric(Path.PEER_WAN, Kind.RESPONSE, reply.getSerializedSize()));
    } finally {
      result.cancel(false);
    }
  }

  private static GrpcServer startPeer(
      NodeId node,
      ConcurrentLinkedQueue<Delivery> received,
      ConcurrentLinkedQueue<MessageMetric> metrics)
      throws Exception {
    return GrpcServer.start(
        address(0),
        Set.of(A),
        LIMITS,
        metrics::add,
        List.of(
            GrpcServer.peer(
                PEER, (sender, value) -> received.add(new Delivery(node, sender, value)))));
  }

  private static GrpcServer startKv(
      GrpcServer.Binding<KvRequest, KvResponse> binding,
      GrpcLimits limits,
      ConcurrentLinkedQueue<MessageMetric> metrics)
      throws Exception {
    return GrpcServer.start(address(0), Set.of(), limits, metrics::add, List.of(binding));
  }

  private static ClusterConfig cluster(NodeConfig... nodes) {
    return new ClusterConfig(List.of(nodes));
  }

  private static NodeConfig node(NodeId id, RegionId region, int port) {
    return new NodeConfig(id, region, address(port));
  }

  private static InetSocketAddress address(int port) {
    return new InetSocketAddress(InetAddress.getLoopbackAddress(), port);
  }

  private static RequestId id(long sequence) {
    return new RequestId(new ClientId("client"), sequence);
  }

  private static MessageMetric request(Path path, long size) {
    return new MessageMetric(path, Kind.REQUEST, size);
  }

  private static <T> T await(CompletionStage<T> stage) throws Exception {
    return stage.toCompletableFuture().get(6, SECONDS);
  }

  private static void assertStatus(CompletionStage<?> stage, Status.Code code) {
    assertThatThrownBy(() -> await(stage))
        .hasCauseInstanceOf(StatusRuntimeException.class)
        .cause()
        .satisfies(cause -> assertThat(Status.fromThrowable(cause).getCode()).isEqualTo(code));
  }

  private record Delivery(NodeId target, NodeId source, StringValue value) {}
}
