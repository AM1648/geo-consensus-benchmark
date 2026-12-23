package org.geoconsensus.paxos;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import org.geoconsensus.statemachine.KvStateMachine;
import org.geoconsensus.storage.SnapshotFile;

/** Application state paired with its contiguous executed slot and exact Paxos WAL cut. */
public final class PaxosSnapshot {
  private static final int VERSION = 1;

  private PaxosSnapshot() {}

  record Frontier(int slot, long sequence) {
    Frontier {
      if (slot < 0 || slot == Integer.MAX_VALUE || sequence < slot) {
        throw new IllegalArgumentException("Invalid Paxos snapshot frontier");
      }
    }
  }

  public static final class Restored {
    final Frontier frontier;
    final KvStateMachine machine;

    Restored(Frontier frontier, KvStateMachine machine) {
      this.frontier = frontier;
      this.machine = machine;
    }
  }

  public static Restored loadOrGenesis(Path path) throws IOException {
    if (Files.notExists(path)) {
      return new Restored(new Frontier(0, 0), KvStateMachine.withGenesis());
    }
    var restored = SnapshotFile.restore(path, KvStateMachine.Snapshot::readFrom);
    var encoded = ByteBuffer.wrap(restored.metadata().protocolState());
    if (encoded.remaining() != 2 * Integer.BYTES || encoded.getInt() != VERSION) {
      throw new IOException("Unsupported Paxos snapshot frontier");
    }
    try {
      return new Restored(
          new Frontier(encoded.getInt(), restored.metadata().walSequence()),
          restored.payload().restore());
    } catch (IllegalArgumentException failure) {
      throw new IOException("Invalid Paxos snapshot", failure);
    }
  }

  static void publish(Path path, Frontier frontier, KvStateMachine machine) throws IOException {
    byte[] encoded =
        ByteBuffer.allocate(2 * Integer.BYTES).putInt(VERSION).putInt(frontier.slot()).array();
    SnapshotFile.publish(
        path, new SnapshotFile.Metadata(frontier.sequence(), encoded), machine.snapshot()::writeTo);
  }
}
