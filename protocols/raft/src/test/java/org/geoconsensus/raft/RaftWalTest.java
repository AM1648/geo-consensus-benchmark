package org.geoconsensus.raft;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.CompletionStage;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.storage.FileWal;
import org.geoconsensus.storage.WalRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class RaftWalTest {
  @TempDir Path directory;

  @ParameterizedTest
  @EnumSource(FileWal.Mode.class)
  void retainsTermVoteAndAtomicReplacementAfterReopening(FileWal.Mode mode) throws Exception {
    Path path = directory.resolve("raft.wal");
    var id = new NodeId(0);
    var request = new RequestId(new ClientId("client-雪"), 42);
    String key = BenchmarkData.key(0);
    var records =
        List.of(
            new RaftRecord(1, id, 0, null),
            new RaftRecord(1, id, 1, new RaftRecord.Entry(1, null)),
            new RaftRecord(1, id, 2, new RaftRecord.Entry(1, new KvCommand.Get(request, key))),
            new RaftRecord(
                2,
                null,
                2,
                new RaftRecord.Entry(
                    2, new KvCommand.Put(request, key, BenchmarkData.writeValue(1)))));
    try (var file = FileWal.open(path, mode, 8, ignored -> {})) {
      var wal = new RaftWal(file);
      for (RaftRecord record : records) {
        await(wal.appendAndSync(record));
      }
    }
    long syncedSize = Files.size(path);
    Files.write(path, new byte[] {0, 0, 0}, StandardOpenOption.APPEND);
    try (var file = FileWal.open(path, mode, 8, ignored -> {})) {
      assertThat(await(new RaftWal(file).replay())).containsExactlyElementsOf(records);
      assertThat(Files.size(path)).isEqualTo(syncedSize);
    }
  }

  @Test
  void rejectsAnUnknownRecordVersionInAnIntactWal() throws Exception {
    try (var file =
        FileWal.open(directory.resolve("raft.wal"), FileWal.Mode.STRICT, 8, ignored -> {})) {
      await(file.appendAndSync(new WalRecord(1, new byte[] {2})));
      assertThatThrownBy(() -> await(new RaftWal(file).replay()))
          .hasCauseInstanceOf(UncheckedIOException.class)
          .hasRootCauseMessage("Unsupported Raft WAL record");
    }
  }

  private static <T> T await(CompletionStage<T> stage) throws Exception {
    return stage.toCompletableFuture().get(5, SECONDS);
  }
}
