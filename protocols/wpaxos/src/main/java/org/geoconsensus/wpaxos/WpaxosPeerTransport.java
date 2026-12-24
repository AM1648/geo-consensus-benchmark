package org.geoconsensus.wpaxos;

import com.google.protobuf.Empty;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.config.ClusterConfig;
import org.geoconsensus.common.config.NodeConfig;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.metrics.MessageMetric;
import org.geoconsensus.paxos.PaxosMessage;
import org.geoconsensus.paxos.PaxosRecord;
import org.geoconsensus.transport.grpc.GrpcLimits;
import org.geoconsensus.transport.grpc.GrpcPeerTransport;
import org.geoconsensus.transport.grpc.GrpcServer;
import org.geoconsensus.transport.grpc.KvWire;
import org.geoconsensus.transport.grpc.RegisterPeerTransport;
import org.geoconsensus.transport.proto.kv.v1.KvRequest;
import org.geoconsensus.transport.proto.kv.v1.KvResponse;
import org.geoconsensus.wpaxos.proto.v1.Objects;
import org.geoconsensus.wpaxos.proto.v1.WpaxosPeerGrpc;

public final class WpaxosPeerTransport implements RegisterPeerTransport<WpaxosPacket> {
  private final GrpcPeerTransport<Objects.Packet> transport;
  private final NodeId local;
  private final Set<NodeId> members;
  private final int messageBytes;

  public WpaxosPeerTransport(
      NodeId local,
      ClusterConfig cluster,
      BiConsumer<NodeId, WpaxosPacket> inbox,
      Duration timeout,
      GrpcLimits limits,
      Consumer<MessageMetric> metrics) {
    this.local = local;
    members = cluster.nodes().stream().map(NodeConfig::id).collect(Collectors.toUnmodifiableSet());
    messageBytes = limits.messageBytes();
    transport =
        new GrpcPeerTransport<>(
            local,
            cluster,
            WpaxosPeerGrpc.getDeliverMethod(),
            (from, packet) -> inbox.accept(from, WpaxosWire.decode(packet)),
            timeout,
            limits,
            metrics);
  }

  @Override
  public void validateCommandSize(KvCommand command) {
    var ballot = new PaxosRecord.Ballot(Long.MAX_VALUE, new NodeId(Integer.MAX_VALUE));
    var earlier = new PaxosRecord.Ballot(Long.MAX_VALUE - 1, ballot.owner());
    var value = new PaxosRecord.Value(earlier, Integer.MAX_VALUE - 1, command);
    var page =
        new WpaxosPacket.ObjectMessage(
            Integer.MAX_VALUE, new PaxosMessage.Page(ballot, Integer.MAX_VALUE - 2, value));
    var history =
        new WpaxosPacket.History(
            Integer.MAX_VALUE,
            new WpaxosStored.Transition(
                Integer.MAX_VALUE, new PaxosRecord.Decision(value, members)));
    if (Math.max(
            WpaxosWire.encode(page).getSerializedSize(),
            WpaxosWire.encode(history).getSerializedSize())
        > messageBytes) {
      throw new IllegalArgumentException("Command exceeds the WPaxos peer message limit");
    }
  }

  @Override
  public GrpcServer.Binding<Objects.Packet, Empty> binding() {
    return transport.binding();
  }

  @Override
  public GrpcServer.Binding<KvRequest, KvResponse> forwardBinding(
      Function<KvCommand, CompletionStage<KvResult>> submitLocal) {
    return forwardFrom((from, command) -> submitLocal.apply(command));
  }

  public GrpcServer.Binding<KvRequest, KvResponse> forwardFrom(
      BiFunction<NodeId, KvCommand, CompletionStage<KvResult>> submitLocal) {
    return GrpcServer.peerRequest(
        WpaxosPeerGrpc.getForwardMethod(),
        (from, request) ->
            submitLocal.apply(from, KvWire.decode(request)).thenApply(KvWire::encodeReply));
  }

  @Override
  public CompletionStage<KvResult> forward(NodeId leader, KvCommand command, Duration timeout) {
    if (leader.equals(local)) {
      throw new IllegalArgumentException("WPaxos client forwarding needs a remote peer");
    }
    return transport
        .request(leader, WpaxosPeerGrpc.getForwardMethod(), KvWire.encode(command), timeout)
        .thenApply(reply -> KvWire.decodeReply(reply, command));
  }

  @Override
  public CompletionStage<Void> send(NodeId destination, WpaxosPacket message) {
    return transport.send(destination, WpaxosWire.encode(message));
  }

  @Override
  public void close() {
    transport.close();
  }
}
