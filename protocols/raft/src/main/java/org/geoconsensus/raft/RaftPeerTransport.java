package org.geoconsensus.raft;

import com.google.protobuf.Empty;
import java.time.Duration;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.config.ClusterConfig;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.metrics.MessageMetric;
import org.geoconsensus.raft.proto.v1.Append;
import org.geoconsensus.raft.proto.v1.Appended;
import org.geoconsensus.raft.proto.v1.Entry;
import org.geoconsensus.raft.proto.v1.Packet;
import org.geoconsensus.raft.proto.v1.RaftPeerGrpc;
import org.geoconsensus.raft.proto.v1.RequestVote;
import org.geoconsensus.raft.proto.v1.Vote;
import org.geoconsensus.transport.grpc.GrpcLimits;
import org.geoconsensus.transport.grpc.GrpcPeerTransport;
import org.geoconsensus.transport.grpc.GrpcServer;
import org.geoconsensus.transport.grpc.KvWire;
import org.geoconsensus.transport.grpc.RegisterPeerTransport;
import org.geoconsensus.transport.proto.kv.v1.KvRequest;
import org.geoconsensus.transport.proto.kv.v1.KvResponse;

/** Protocol-owned encoding over the shared bounded unary transport. */
public final class RaftPeerTransport implements RegisterPeerTransport<RaftMessage> {
  private final GrpcPeerTransport<Packet> transport;
  private final int messageBytes;

  public RaftPeerTransport(
      NodeId local,
      ClusterConfig cluster,
      BiConsumer<NodeId, RaftMessage> inbox,
      Duration timeout,
      GrpcLimits limits,
      Consumer<MessageMetric> metrics) {
    messageBytes = limits.messageBytes();
    transport =
        new GrpcPeerTransport<>(
            local,
            cluster,
            RaftPeerGrpc.getDeliverMethod(),
            (from, packet) -> inbox.accept(from, decode(packet)),
            timeout,
            limits,
            metrics);
  }

  /** Rejects a command that might fit the client RPC but not a subsequent Raft append. */
  public void validateCommandSize(KvCommand command) {
    var largest =
        new RaftMessage.Append(
            Long.MAX_VALUE,
            Long.MAX_VALUE,
            Integer.MAX_VALUE - 1,
            Long.MAX_VALUE,
            new RaftRecord.Entry(Long.MAX_VALUE, command),
            Integer.MAX_VALUE);
    if (encode(largest).getSerializedSize() > messageBytes) {
      throw new IllegalArgumentException("Command exceeds the Raft peer message limit");
    }
  }

  public GrpcServer.Binding<Packet, Empty> binding() {
    return transport.binding();
  }

  public CompletionStage<KvResult> forward(NodeId leader, KvCommand command, Duration timeout) {
    return transport
        .request(leader, RaftPeerGrpc.getForwardMethod(), KvWire.encode(command), timeout)
        .thenApply(reply -> KvWire.decodeReply(reply, command));
  }

  /** The handler submits locally, so an outdated routing hint cannot create a forwarding loop. */
  public GrpcServer.Binding<KvRequest, KvResponse> forwardBinding(
      Function<KvCommand, CompletionStage<KvResult>> submitLocal) {
    return GrpcServer.peerRequest(
        RaftPeerGrpc.getForwardMethod(),
        request -> submitLocal.apply(KvWire.decode(request)).thenApply(KvWire::encodeReply));
  }

  @Override
  public CompletionStage<Void> send(NodeId destination, RaftMessage message) {
    return transport.send(destination, encode(message));
  }

  @Override
  public void close() {
    transport.close();
  }

  static Packet encode(RaftMessage message) {
    var packet = Packet.newBuilder().setTerm(message.term());
    switch (message) {
      case RaftMessage.RequestVote request ->
          packet.setRequestVote(
              RequestVote.newBuilder()
                  .setLastIndex(request.lastIndex())
                  .setLastTerm(request.lastTerm()));
      case RaftMessage.Vote vote -> packet.setVote(Vote.newBuilder().setGranted(vote.granted()));
      case RaftMessage.Append append -> {
        var wire =
            Append.newBuilder()
                .setRequestId(append.requestId())
                .setPreviousIndex(append.previousIndex())
                .setPreviousTerm(append.previousTerm())
                .setLeaderCommit(append.leaderCommit());
        if (append.entry() != null) {
          var entry = Entry.newBuilder().setTerm(append.entry().term());
          if (append.entry().command() == null) {
            entry.setNoOp(Empty.getDefaultInstance());
          } else {
            entry.setCommand(KvWire.encode(append.entry().command()));
          }
          wire.setEntry(entry);
        }
        packet.setAppend(wire);
      }
      case RaftMessage.Appended reply ->
          packet.setAppended(
              Appended.newBuilder()
                  .setRequestTerm(reply.requestTerm())
                  .setRequestId(reply.requestId())
                  .setSuccess(reply.success())
                  .setNextIndexHint(reply.nextIndexHint()));
      case RaftMessage.TimeoutNow trigger ->
          packet.setTimeoutNow(
              org.geoconsensus.raft.proto.v1.TimeoutNow.newBuilder()
                  .setLastIndex(trigger.lastIndex())
                  .setLastTerm(trigger.lastTerm()));
    }
    return packet.build();
  }

  static RaftMessage decode(Packet packet) {
    long term = packet.getTerm();
    return switch (packet.getBodyCase()) {
      case REQUEST_VOTE ->
          new RaftMessage.RequestVote(
              term, packet.getRequestVote().getLastIndex(), packet.getRequestVote().getLastTerm());
      case VOTE -> new RaftMessage.Vote(term, packet.getVote().getGranted());
      case APPEND -> {
        var append = packet.getAppend();
        yield new RaftMessage.Append(
            term,
            append.getRequestId(),
            append.getPreviousIndex(),
            append.getPreviousTerm(),
            append.hasEntry() ? decodeEntry(append.getEntry()) : null,
            append.getLeaderCommit());
      }
      case APPENDED -> {
        var reply = packet.getAppended();
        yield new RaftMessage.Appended(
            term,
            reply.getRequestTerm(),
            reply.getRequestId(),
            reply.getSuccess(),
            reply.getNextIndexHint());
      }
      case TIMEOUT_NOW ->
          new RaftMessage.TimeoutNow(
              term, packet.getTimeoutNow().getLastIndex(), packet.getTimeoutNow().getLastTerm());
      case BODY_NOT_SET -> throw new IllegalArgumentException("Missing Raft message body");
    };
  }

  private static RaftRecord.Entry decodeEntry(Entry entry) {
    return new RaftRecord.Entry(
        entry.getTerm(),
        switch (entry.getBodyCase()) {
          case NO_OP -> null;
          case COMMAND -> KvWire.decode(entry.getCommand());
          case BODY_NOT_SET -> throw new IllegalArgumentException("Missing Raft entry body");
        });
  }
}
