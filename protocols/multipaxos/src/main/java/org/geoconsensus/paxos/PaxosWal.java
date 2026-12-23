package org.geoconsensus.paxos;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import org.geoconsensus.paxos.proto.v1.Peer;
import org.geoconsensus.storage.DurableStore;
import org.geoconsensus.storage.WalRecord;

/** Writes one versioned protocol transition per record to the shared file WAL. */
public final class PaxosWal implements DurableStore<PaxosRecord> {
  private static final int TYPE = 2;
  private static final int VERSION = 1;
  private final DurableStore<WalRecord> wal;

  public PaxosWal(DurableStore<WalRecord> wal) {
    this.wal = Objects.requireNonNull(wal);
  }

  @Override
  public CompletionStage<Void> appendAndSync(PaxosRecord record) {
    return wal.appendAndSync(encode(record));
  }

  @Override
  public CompletionStage<List<PaxosRecord>> replay() {
    return wal.replay().thenApply(records -> records.stream().map(PaxosWal::decode).toList());
  }

  private static WalRecord encode(PaxosRecord record) {
    var entry = Peer.WalEntry.newBuilder().setVersion(VERSION);
    switch (record) {
      case PaxosRecord.Promise promise -> entry.setPromise(PaxosWire.encode(promise.ballot()));
      case PaxosRecord.Acceptance acceptance ->
          entry.setAcceptance(PaxosWire.encode(acceptance.value()));
      case PaxosRecord.Decision decision -> entry.setDecision(PaxosWire.encode(decision));
    }
    return new WalRecord(TYPE, entry.build().toByteArray());
  }

  private static PaxosRecord decode(WalRecord record) {
    try {
      if (record.type() != TYPE) {
        throw new IOException("Unexpected Paxos WAL type");
      }
      var entry = Peer.WalEntry.parseFrom(record.payload());
      if (entry.getVersion() != VERSION) {
        throw new IOException("Unsupported Paxos WAL version");
      }
      return switch (entry.getBodyCase()) {
        case PROMISE -> new PaxosRecord.Promise(PaxosWire.decode(entry.getPromise()));
        case ACCEPTANCE -> new PaxosRecord.Acceptance(PaxosWire.decode(entry.getAcceptance()));
        case DECISION -> PaxosWire.decode(entry.getDecision());
        case BODY_NOT_SET -> throw new IOException("Missing Paxos WAL value");
      };
    } catch (IOException | IllegalArgumentException failure) {
      throw new UncheckedIOException(new IOException("Invalid Paxos WAL record", failure));
    }
  }
}
