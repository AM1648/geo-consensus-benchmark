package org.geoconsensus.paxos;

import com.google.protobuf.Empty;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Set;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.paxos.proto.v1.Peer;
import org.geoconsensus.transport.grpc.KvWire;

/** Wire encoding shared by the Paxos peer service and its versioned WAL payload. */
public final class PaxosWire {
  private PaxosWire() {}

  public static Peer.Ballot encode(PaxosRecord.Ballot ballot) {
    return Peer.Ballot.newBuilder()
        .setCounter(ballot.counter())
        .setOwner(ballot.owner().value())
        .build();
  }

  public static PaxosRecord.Ballot decode(Peer.Ballot ballot) {
    return new PaxosRecord.Ballot(ballot.getCounter(), new NodeId(ballot.getOwner()));
  }

  private static Peer.Position position(PaxosRecord.Ballot ballot, int slot) {
    return Peer.Position.newBuilder().setBallot(encode(ballot)).setSlot(slot).build();
  }

  public static Peer.Value encode(PaxosRecord.Value value) {
    var wire = Peer.Value.newBuilder().setPosition(position(value.ballot(), value.slot()));
    if (value.command() == null) {
      wire.setNoOp(Empty.getDefaultInstance());
    } else {
      wire.setCommand(KvWire.encode(value.command()));
    }
    return wire.build();
  }

  public static PaxosRecord.Value decode(Peer.Value value) {
    var position = value.getPosition();
    return new PaxosRecord.Value(
        decode(position.getBallot()),
        position.getSlot(),
        switch (value.getBodyCase()) {
          case NO_OP -> null;
          case COMMAND -> KvWire.decode(value.getCommand());
          case BODY_NOT_SET -> throw new IllegalArgumentException("Missing Paxos value");
        });
  }

  public static Peer.Decision encode(PaxosRecord.Decision decision) {
    var voters = new ArrayList<>(decision.voters());
    voters.sort(Comparator.comparingInt(NodeId::value));
    var wire = Peer.Decision.newBuilder().setValue(encode(decision.value()));
    voters.forEach(voter -> wire.addVoters(voter.value()));
    return wire.build();
  }

  public static PaxosRecord.Decision decode(Peer.Decision decision) {
    var voters = Set.copyOf(decision.getVotersList().stream().map(NodeId::new).toList());
    if (voters.size() != decision.getVotersCount()) {
      throw new IllegalArgumentException("Duplicate Paxos decision voter");
    }
    return new PaxosRecord.Decision(decode(decision.getValue()), voters);
  }

  public static Peer.Packet encode(PaxosMessage message) {
    var packet = Peer.Packet.newBuilder();
    switch (message) {
      case PaxosMessage.Prepare prepare ->
          packet.setPrepare(position(prepare.ballot(), prepare.after()));
      case PaxosMessage.Page page -> {
        var wire = Peer.PromisePage.newBuilder().setCursor(position(page.ballot(), page.after()));
        if (page.value() != null) {
          wire.setValue(encode(page.value()));
        }
        packet.setPage(wire);
      }
      case PaxosMessage.Preempted preempted -> packet.setPreempted(encode(preempted.promised()));
      case PaxosMessage.Accept accept -> packet.setAccept(encode(accept.value()));
      case PaxosMessage.Accepted accepted ->
          packet.setAccepted(position(accepted.ballot(), accepted.slot()));
      case PaxosMessage.Learn learn -> packet.setLearn(encode(learn.decision()));
      case PaxosMessage.Heartbeat heartbeat ->
          packet.setHeartbeat(position(heartbeat.ballot(), heartbeat.committed()));
      case PaxosMessage.Fetch fetch -> packet.setFetch(fetch.slot());
      case PaxosMessage.CampaignProbe probe -> packet.setCampaignProbe(probe.nonce());
      case PaxosMessage.CampaignSupport support -> packet.setCampaignSupport(support.nonce());
    }
    return packet.build();
  }

  public static PaxosMessage decode(Peer.Packet packet) {
    return switch (packet.getBodyCase()) {
      case PREPARE ->
          new PaxosMessage.Prepare(
              decode(packet.getPrepare().getBallot()), packet.getPrepare().getSlot());
      case PAGE -> {
        var page = packet.getPage();
        yield new PaxosMessage.Page(
            decode(page.getCursor().getBallot()),
            page.getCursor().getSlot(),
            page.hasValue() ? decode(page.getValue()) : null);
      }
      case PREEMPTED -> new PaxosMessage.Preempted(decode(packet.getPreempted()));
      case ACCEPT -> new PaxosMessage.Accept(decode(packet.getAccept()));
      case ACCEPTED ->
          new PaxosMessage.Accepted(
              decode(packet.getAccepted().getBallot()), packet.getAccepted().getSlot());
      case LEARN -> new PaxosMessage.Learn(decode(packet.getLearn()));
      case HEARTBEAT ->
          new PaxosMessage.Heartbeat(
              decode(packet.getHeartbeat().getBallot()), packet.getHeartbeat().getSlot());
      case FETCH -> new PaxosMessage.Fetch(packet.getFetch());
      case CAMPAIGN_PROBE -> new PaxosMessage.CampaignProbe(packet.getCampaignProbe());
      case CAMPAIGN_SUPPORT -> new PaxosMessage.CampaignSupport(packet.getCampaignSupport());
      case BODY_NOT_SET -> throw new IllegalArgumentException("Missing Paxos peer message");
    };
  }
}
