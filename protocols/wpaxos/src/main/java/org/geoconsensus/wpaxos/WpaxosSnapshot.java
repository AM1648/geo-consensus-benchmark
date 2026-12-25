package org.geoconsensus.wpaxos;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import org.geoconsensus.statemachine.KvStateMachine;
import org.geoconsensus.storage.SnapshotFile;

/** Executed prefixes for each key, recorded at the same cut as the KV and dedup state. */
public final class WpaxosSnapshot {
  private static final int VERSION = 1;

  private WpaxosSnapshot() {}

  public static final class Restored {
    final int[] prefixes;
    final long sequence;
    final KvStateMachine machine;

    Restored(int[] prefixes, long sequence, KvStateMachine machine) {
      this.prefixes = prefixes.clone();
      this.sequence = sequence;
      this.machine = machine;
    }
  }

  public static Restored loadOrGenesis(Path path, int keys) throws IOException {
    if (Files.notExists(path)) {
      return new Restored(new int[keys], 0, KvStateMachine.withGenesisPrefix(keys));
    }
    var snapshot = SnapshotFile.restore(path, KvStateMachine.Snapshot::readFrom);
    var encoded = ByteBuffer.wrap(snapshot.metadata().protocolState());
    if (encoded.remaining() != (keys + 1) * Integer.BYTES || encoded.getInt() != VERSION) {
      throw new IOException("Invalid WPaxos snapshot metadata or key count");
    }
    var prefixes = new int[keys];
    long total = 0;
    for (int key = 0; key < keys; key++) {
      int prefix = encoded.getInt();
      if (prefix < 0 || prefix == Integer.MAX_VALUE) {
        throw new IOException("Invalid WPaxos snapshot prefix");
      }
      prefixes[key] = prefix;
      total += prefix;
    }
    if (total > snapshot.metadata().walSequence()) {
      throw new IOException("WPaxos snapshot exceeds its WAL cut");
    }
    var machine = snapshot.payload().restore();
    if (machine.keyCount() != keys) {
      throw new IOException("Snapshot key count differs from the configured keyspace");
    }
    return new Restored(prefixes, snapshot.metadata().walSequence(), machine);
  }

  static void publish(Path path, int[] prefixes, long sequence, KvStateMachine machine)
      throws IOException {
    var encoded = ByteBuffer.allocate((prefixes.length + 1) * Integer.BYTES).putInt(VERSION);
    for (int prefix : prefixes) {
      encoded.putInt(prefix);
    }
    SnapshotFile.publish(
        path, new SnapshotFile.Metadata(sequence, encoded.array()), machine.snapshot()::writeTo);
  }
}
