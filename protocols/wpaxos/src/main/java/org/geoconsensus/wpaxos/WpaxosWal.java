package org.geoconsensus.wpaxos;

import com.google.protobuf.Empty;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.concurrent.CompletionStage;
import org.geoconsensus.storage.DurableStore;
import org.geoconsensus.storage.WalRecord;
import org.geoconsensus.wpaxos.proto.v1.Objects;

public final class WpaxosWal implements DurableStore<WpaxosStored> {
  private static final int TYPE = 3;
  private static final int VERSION = 1;
  private final DurableStore<WalRecord> wal;

  public WpaxosWal(DurableStore<WalRecord> wal) {
    this.wal = java.util.Objects.requireNonNull(wal);
  }

  @Override
  public CompletionStage<Void> appendAndSync(WpaxosStored record) {
    var entry = Objects.WalEntry.newBuilder().setVersion(VERSION);
    switch (record) {
      case WpaxosStored.Transition transition -> entry.setTransition(WpaxosWire.encode(transition));
      case WpaxosStored.Initialized ignored -> entry.setInitialized(Empty.getDefaultInstance());
    }
    return wal.appendAndSync(new WalRecord(TYPE, entry.build().toByteArray()));
  }

  @Override
  public CompletionStage<List<WpaxosStored>> replay() {
    return wal.replay().thenApply(records -> records.stream().map(WpaxosWal::decode).toList());
  }

  private static WpaxosStored decode(WalRecord record) {
    try {
      if (record.type() != TYPE) {
        throw new IOException("Unexpected WPaxos WAL record type");
      }
      var entry = Objects.WalEntry.parseFrom(record.payload());
      if (entry.getVersion() != VERSION) {
        throw new IOException("Unsupported WPaxos WAL version");
      }
      return switch (entry.getBodyCase()) {
        case TRANSITION -> WpaxosWire.decode(entry.getTransition());
        case INITIALIZED -> new WpaxosStored.Initialized();
        case BODY_NOT_SET -> throw new IOException("Missing WPaxos WAL record");
      };
    } catch (IOException | IllegalArgumentException failure) {
      throw new UncheckedIOException(new IOException("Invalid WPaxos WAL record", failure));
    }
  }
}
