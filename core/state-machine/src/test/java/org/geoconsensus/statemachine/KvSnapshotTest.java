package org.geoconsensus.statemachine;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIOException;
import static org.geoconsensus.common.kv.BenchmarkData.key;
import static org.geoconsensus.common.kv.BenchmarkData.writeValue;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.storage.FileWal;
import org.geoconsensus.storage.SnapshotFile;
import org.geoconsensus.storage.SnapshotFile.Metadata;
import org.geoconsensus.storage.WalRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KvSnapshotTest {
  private static final ClientId CLIENT = new ClientId("client");

  @TempDir Path directory;

  @Test
  void restoresTheImmutableCutAndPreservesRetryResultsAfterWalCatchUp() throws Exception {
    Path path = directory.resolve("snapshot");
    Path log = directory.resolve("wal");
    var live = KvStateMachine.withGenesisPrefix(2);
    var first = new KvCommand.Put(id(0), key(0), writeValue(1));
    var read = new KvCommand.Get(id(1), key(0));
    var later = new KvCommand.Put(id(2), key(0), writeValue(2));
    List<KvCommand> commands = List.of(first, read, later);
    var metadata = new Metadata(2, new byte[] {3, 5, 8});
    String cutHash;
    try (var wal = openWal(log)) {
      appendAndApply(wal, live, commands, 0);
      appendAndApply(wal, live, commands, 1);
      cutHash = live.stateHash();
      var cut = live.snapshot();

      appendAndApply(wal, live, commands, 2);
      SnapshotFile.publish(path, metadata, cut::writeTo);
    }

    var loaded = SnapshotFile.restore(path, KvStateMachine.Snapshot::readFrom);
    assertThat(loaded.metadata()).isEqualTo(metadata);
    var recovered = loaded.payload().restore();
    assertThat(recovered.stateHash()).isEqualTo(cutHash);
    assertThat(recovered.appliedRequestCount()).isEqualTo(2);
    try (var wal = openWal(log)) {
      var replay = wal.replay().toCompletableFuture().get(10, SECONDS);
      assertThat(replay).hasSize(3);
      // This ordered fixture uses the saved cut to select the state-machine replay tail.
      replay.stream()
          .skip(loaded.metadata().walSequence())
          .forEach(record -> recovered.apply(commands.get(record.payload()[0])));
    }
    assertThat(recovered.stateHash()).isEqualTo(live.stateHash());
    assertThat(recovered.apply(read)).isEqualTo(new KvResult.Get(writeValue(1)));
    assertThat(recovered.apply(first)).isEqualTo(KvResult.Put.OK);
    assertThat(recovered.apply(new KvCommand.Get(id(3), key(0))))
        .isEqualTo(new KvResult.Get(writeValue(2)));
    assertThat(loaded.payload().restore().stateHash()).isEqualTo(cutHash);
  }

  @Test
  void rejectsInvalidRegisterStateInAnIntactSnapshotEnvelope() throws IOException {
    Path path = directory.resolve("snapshot");
    SnapshotFile.publish(
        path,
        new Metadata(0, new byte[0]),
        output -> {
          output.writeInt(1);
          output.writeInt(0);
        });

    assertThatIOException()
        .isThrownBy(() -> SnapshotFile.restore(path, KvStateMachine.Snapshot::readFrom))
        .withMessageContaining("key count");
  }

  private static FileWal openWal(Path path) throws IOException {
    return FileWal.open(path, FileWal.Mode.STRICT, 4, ignored -> {});
  }

  private static void appendAndApply(
      FileWal wal, KvStateMachine state, List<KvCommand> commands, int index) throws Exception {
    wal.appendAndSync(new WalRecord(1, new byte[] {(byte) index}))
        .toCompletableFuture()
        .get(10, SECONDS);
    state.apply(commands.get(index));
  }

  private static RequestId id(long sequence) {
    return new RequestId(CLIENT, sequence);
  }
}
