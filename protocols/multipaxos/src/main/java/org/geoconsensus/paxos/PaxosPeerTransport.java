package org.geoconsensus.paxos;

import com.google.protobuf.Empty;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.config.ClusterConfig;
import org.geoconsensus.common.config.NodeConfig;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.metrics.MessageMetric;
import org.geoconsensus.paxos.proto.v1.PaxosPeerGrpc;
import org.geoconsensus.paxos.proto.v1.Peer;
import org.geoconsensus.transport.grpc.GrpcLimits;
import org.geoconsensus.transport.grpc.GrpcPeerTransport;
import org.geoconsensus.transport.grpc.GrpcServer;
import org.geoconsensus.transport.grpc.KvWire;
import org.geoconsensus.transport.grpc.RegisterPeerTransport;
import org.geoconsensus.transport.proto.kv.v1.KvRequest;
import org.geoconsensus.transport.proto.kv.v1.KvResponse;

public final class PaxosPeerTransport implements RegisterPeerTransport<PaxosMessage> {
  private final GrpcPeerTransport<Peer.Packet> transport;
  private final int messageBytes;
  private final Set<NodeId> members;

  public PaxosPeerTransport(
      NodeId local,
      ClusterConfig cluster,
      BiConsumer<NodeId, PaxosMessage> inbox,
      Duration timeout,
      GrpcLimits limits,
      Consumer<MessageMetric> metrics) {
    messageBytes = limits.messageBytes();
    members = cluster.nodes().stream().map(NodeConfig::id).collect(Collectors.toUnmodifiableSet());
    transport =
        new GrpcPeerTransport<>(
            local,
            cluster,
            PaxosPeerGrpc.getDeliverMethod(),
            (from, packet) -> inbox.accept(from, PaxosWire.decode(packet)),
            timeout,
            limits,
            metrics);
  }

  public void validateCommandSize(KvCommand command) {
    var ballot = new PaxosRecord.Ballot(Long.MAX_VALUE, new NodeId(Integer.MAX_VALUE));
    var value = new PaxosRecord.Value(ballot, Integer.MAX_VALUE - 1, command);
    var largestPage =
        new PaxosMessage.Page(
            ballot,
            Integer.MAX_VALUE - 2,
            new PaxosRecord.Value(
                new PaxosRecord.Ballot(Long.MAX_VALUE - 1, ballot.owner()), value.slot(), command));
    var largestDecision = new PaxosMessage.Learn(new PaxosRecord.Decision(value, members));
    if (Math.max(
            PaxosWire.encode(largestPage).getSerializedSize(),
            PaxosWire.encode(largestDecision).getSerializedSize())
        > messageBytes) {
      throw new IllegalArgumentException("Command exceeds the Paxos peer message limit");
    }
  }

  public GrpcServer.Binding<Peer.Packet, Empty> binding() {
    return transport.binding();
  }

  public GrpcServer.Binding<KvRequest, KvResponse> forwardBinding(
      Function<KvCommand, CompletionStage<KvResult>> submitLocal) {
    return GrpcServer.peerRequest(
        PaxosPeerGrpc.getForwardMethod(),
        request -> submitLocal.apply(KvWire.decode(request)).thenApply(KvWire::encodeReply));
  }

  public CompletionStage<KvResult> forward(NodeId leader, KvCommand command, Duration timeout) {
    return transport
        .request(leader, PaxosPeerGrpc.getForwardMethod(), KvWire.encode(command), timeout)
        .thenApply(reply -> KvWire.decodeReply(reply, command));
  }

  @Override
  public CompletionStage<Void> send(NodeId destination, PaxosMessage message) {
    return transport.send(destination, PaxosWire.encode(message));
  }

  @Override
  public void close() {
    transport.close();
  }
}
