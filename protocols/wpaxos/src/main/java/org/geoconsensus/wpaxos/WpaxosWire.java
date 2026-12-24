package org.geoconsensus.wpaxos;

import org.geoconsensus.paxos.PaxosRecord;
import org.geoconsensus.paxos.PaxosWire;
import org.geoconsensus.wpaxos.proto.v1.Objects;

final class WpaxosWire {
  private WpaxosWire() {}

  static Objects.Packet encode(WpaxosPacket packet) {
    var wire = Objects.Packet.newBuilder();
    switch (packet) {
      case WpaxosPacket.ObjectMessage message ->
          wire.setObjectMessage(
              Objects.KeyMessage.newBuilder()
                  .setKey(message.key())
                  .setMessage(PaxosWire.encode(message.message())));
      case WpaxosPacket.Move move ->
          wire.setMove(
              Objects.Move.newBuilder()
                  .setKey(move.key())
                  .setOwner(PaxosWire.encode(move.owner())));
      case WpaxosPacket.ReadHistory read -> wire.setReadHistory(read.after());
      case WpaxosPacket.History history -> {
        var entry = Objects.History.newBuilder().setAfter(history.after());
        if (history.slot() != null) {
          entry.setSlot(
              Objects.HistorySlot.newBuilder()
                  .setKey(history.slot().key())
                  .setSlot(history.slot().slot()));
        }
        wire.setHistory(entry);
      }
    }
    return wire.build();
  }

  static WpaxosPacket decode(Objects.Packet packet) {
    return switch (packet.getBodyCase()) {
      case OBJECT_MESSAGE ->
          new WpaxosPacket.ObjectMessage(
              packet.getObjectMessage().getKey(),
              PaxosWire.decode(packet.getObjectMessage().getMessage()));
      case MOVE ->
          new WpaxosPacket.Move(
              packet.getMove().getKey(), PaxosWire.decode(packet.getMove().getOwner()));
      case READ_HISTORY -> new WpaxosPacket.ReadHistory(packet.getReadHistory());
      case HISTORY ->
          new WpaxosPacket.History(
              packet.getHistory().getAfter(),
              packet.getHistory().hasSlot()
                  ? new WpaxosPacket.Slot(
                      packet.getHistory().getSlot().getKey(),
                      packet.getHistory().getSlot().getSlot())
                  : null);
      case BODY_NOT_SET -> throw new IllegalArgumentException("Invalid WPaxos packet");
    };
  }

  static Objects.KeyRecord encode(WpaxosStored.Transition transition) {
    var result = Objects.KeyRecord.newBuilder().setKey(transition.key());
    switch (transition.record()) {
      case PaxosRecord.Promise promise -> result.setPromise(PaxosWire.encode(promise.ballot()));
      case PaxosRecord.Acceptance acceptance ->
          result.setAcceptance(PaxosWire.encode(acceptance.value()));
      case PaxosRecord.Decision decision -> result.setDecision(PaxosWire.encode(decision));
    }
    return result.build();
  }

  static WpaxosStored.Transition decode(Objects.KeyRecord record) {
    return new WpaxosStored.Transition(
        record.getKey(),
        switch (record.getBodyCase()) {
          case PROMISE -> new PaxosRecord.Promise(PaxosWire.decode(record.getPromise()));
          case ACCEPTANCE -> new PaxosRecord.Acceptance(PaxosWire.decode(record.getAcceptance()));
          case DECISION -> PaxosWire.decode(record.getDecision());
          case BODY_NOT_SET -> throw new IllegalArgumentException("Invalid WPaxos WAL entry");
        });
  }
}
