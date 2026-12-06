package org.geoconsensus.raft;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import org.geoconsensus.statemachine.KvStateMachine;
import org.geoconsensus.storage.SnapshotFile;

/** Local Raft snapshot metadata paired with the register state at its applied frontier. */
public final class RaftSnapshot {
  private static final int VERSION = 1;
  private static final int FRONTIER_BYTES = 2 * Integer.BYTES + Long.BYTES;

  private RaftSnapshot() {}

  record Frontier(int index, long term, long sequence) {
    Frontier {
      if (index < 0 || term < 0 || (index == 0) != (term == 0) || sequence < index) {
        throw new IllegalArgumentException("Invalid Raft snapshot frontier");
      }
    }
  }

  public static final class Restored {
    final Frontier frontier;
    final KvStateMachine machine;

    Restored(Frontier frontier, KvStateMachine machine) {
      this.frontier = Objects.requireNonNull(frontier);
      this.machine = Objects.requireNonNull(machine);
    }
  }

  public static Restored loadOrGenesis(Path path) throws IOException {
    if (Files.notExists(path)) {
      return new Restored(new Frontier(0, 0, 0), KvStateMachine.withGenesis());
    }
    var restored = SnapshotFile.restore(path, KvStateMachine.Snapshot::readFrom);
    var metadata = restored.metadata();
    var encoded = ByteBuffer.wrap(metadata.protocolState());
    if (encoded.remaining() != FRONTIER_BYTES || encoded.getInt() != VERSION) {
      throw new IOException("Unsupported Raft snapshot frontier encoding");
    }
    try {
      return new Restored(
          new Frontier(encoded.getInt(), encoded.getLong(), metadata.walSequence()),
          restored.payload().restore());
    } catch (IllegalArgumentException cause) {
      throw new IOException("Invalid Raft snapshot frontier", cause);
    }
  }

  static void publish(Path path, Frontier frontier, KvStateMachine machine) throws IOException {
    byte[] encoded =
        ByteBuffer.allocate(FRONTIER_BYTES)
            .putInt(VERSION)
            .putInt(frontier.index())
            .putLong(frontier.term())
            .array();
    SnapshotFile.publish(
        path, new SnapshotFile.Metadata(frontier.sequence(), encoded), machine.snapshot()::writeTo);
  }
}
