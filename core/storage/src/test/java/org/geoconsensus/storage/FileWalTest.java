package org.geoconsensus.storage;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.geoconsensus.storage.FileWal.Mode;
import org.geoconsensus.storage.FileWal.SyncSample;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class FileWalTest {
  private static final WalRecord FIRST = record("first");
  private static final WalRecord SECOND = record("second");
  private static final WalRecord THIRD = record("third");
  private static final WalRecord FOURTH = record("fourth");

  @TempDir Path directory;

  @ParameterizedTest
  @EnumSource(Mode.class)
  void batchesOnlyQueuedWritesAndKeepsReplayInFifoOrder(Mode mode) throws Exception {
    var beforeFirstSync = new CountDownLatch(1);
    var releaseFirstSync = new CountDownLatch(1);
    var beforeSecondSync = new CountDownLatch(1);
    var releaseSecondSync = new CountDownLatch(1);
    var syncs = new AtomicInteger();
    List<SyncSample> samples = new ArrayList<>();
    Path path = directory.resolve("wal");
    try (var wal =
        FileWal.open(
            path,
            mode,
            4,
            samples::add,
            channel -> {
              switch (syncs.incrementAndGet()) {
                case 1 -> pauseSync(beforeFirstSync, releaseFirstSync);
                case 2 -> pauseSync(beforeSecondSync, releaseSecondSync);
                default -> {}
              }
              channel.force(true);
            })) {
      try {
        var first = wal.appendAndSync(FIRST).toCompletableFuture();
        assertThat(beforeFirstSync.await(10, SECONDS)).isTrue();
        var second = wal.appendAndSync(SECOND).toCompletableFuture();
        var third = wal.appendAndSync(THIRD).toCompletableFuture();
        var replay = wal.replay();
        var fourth = wal.appendAndSync(FOURTH);
        assertThatThrownBy(() -> await(wal.appendAndSync(FIRST)))
            .hasCauseInstanceOf(RejectedExecutionException.class);
        assertThat(first).isNotDone();

        releaseFirstSync.countDown();
        assertThat(beforeSecondSync.await(10, SECONDS)).isTrue();
        assertThat(first).isCompletedWithValue(null);
        assertThat(second).isNotDone();
        assertThat(third).isNotDone();
        releaseSecondSync.countDown();

        assertThat(await(replay)).containsExactly(FIRST, SECOND, THIRD);
        await(fourth);
      } finally {
        releaseFirstSync.countDown();
        releaseSecondSync.countDown();
      }
    }

    assertThat(samples)
        .extracting(SyncSample::groupSize)
        .isEqualTo(mode == Mode.STRICT ? List.of(1, 1, 1, 1) : List.of(1, 2, 1));
    assertThat(samples.get(1).queueDepth()).isEqualTo(4);
    assertThat(samples).allSatisfy(sample -> assertThat(sample.syncNanos()).isNotNegative());
    assertThat(samples.stream().mapToLong(SyncSample::bytes).sum())
        .isEqualTo(Files.size(path) - WalFile.HEADER_BYTES);
    try (var reopened = open(path)) {
      assertThat(await(reopened.replay())).containsExactly(FIRST, SECOND, THIRD, FOURTH);
    }
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void submitsAnOrderedGroupWithoutExposingAPartialAdmission(Mode mode) throws Exception {
    List<SyncSample> samples = new ArrayList<>();
    try (var wal = FileWal.open(directory.resolve("group"), mode, 3, samples::add)) {
      assertThatThrownBy(() -> await(wal.appendAllAndSync(List.of(FIRST, SECOND, THIRD, FOURTH))))
          .hasCauseInstanceOf(RejectedExecutionException.class);
      await(wal.appendAllAndSync(List.of(FIRST, SECOND, THIRD)));
      assertThat(await(wal.replay())).containsExactly(FIRST, SECOND, THIRD);
    }
    assertThat(samples)
        .extracting(SyncSample::groupSize)
        .isEqualTo(mode == Mode.STRICT ? List.of(1, 1, 1) : List.of(3));
  }

  @Test
  void failsTheInFlightGroupAndQueuedWorkWhenSyncFails() throws Exception {
    var beforeFirstSync = new CountDownLatch(1);
    var releaseFirstSync = new CountDownLatch(1);
    var failingSync = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var syncs = new AtomicInteger();
    var failure = new IOException("injected sync failure");
    List<SyncSample> samples = new ArrayList<>();
    Path path = directory.resolve("wal");
    var wal =
        FileWal.open(
            path,
            Mode.GROUP_COMMIT,
            2,
            samples::add,
            channel -> {
              switch (syncs.incrementAndGet()) {
                case 1 -> pauseSync(beforeFirstSync, releaseFirstSync);
                case 2 -> {
                  pauseSync(failingSync, release);
                  throw failure;
                }
                default -> {}
              }
              channel.force(true);
            });
    try {
      var first = wal.appendAndSync(FIRST);
      assertThat(beforeFirstSync.await(10, SECONDS)).isTrue();
      var second = wal.appendAndSync(SECOND);
      var third = wal.appendAndSync(THIRD);
      releaseFirstSync.countDown();
      await(first);
      assertThat(failingSync.await(10, SECONDS)).isTrue();
      var queued = wal.appendAndSync(FOURTH);
      var replay = wal.replay();
      release.countDown();

      for (var operation : List.of(second, third, queued, replay)) {
        assertThatThrownBy(() -> await(operation)).hasCause(failure);
      }
      assertThatThrownBy(() -> await(wal.appendAndSync(FOURTH))).hasCause(failure);
    } finally {
      releaseFirstSync.countDown();
      release.countDown();
      assertThatThrownBy(wal::close).isInstanceOf(IOException.class).hasCause(failure);
    }

    assertThat(samples).extracting(SyncSample::groupSize).containsExactly(1);
    try (var reopened = open(path)) {
      assertThat(await(reopened.replay())).startsWith(FIRST).doesNotContain(FOURTH);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {3, WalFile.ENTRY_HEADER_BYTES + 1})
  void discardsAnInterruptedTerminalRecordAndContinuesWithTheNextSequence(int bytes)
      throws Exception {
    Path path = directory.resolve("wal");
    try (var wal = open(path)) {
      await(wal.appendAndSync(FIRST));
    }
    long prefix = Files.size(path);
    try (var file = WalFile.open(path)) {
      file.append(SECOND);
    }
    try (var channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
      channel.truncate(prefix + bytes);
    }

    try (var recovered = open(path)) {
      assertThat(await(recovered.replay())).containsExactly(FIRST);
      assertThat(Files.size(path)).isEqualTo(prefix);
      await(recovered.appendAndSync(THIRD));
    }
    try (var recovered = open(path)) {
      assertThat(await(recovered.replay())).containsExactly(FIRST, THIRD);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, WalFile.ENTRY_HEADER_BYTES})
  void rejectsCorruptionInACompleteRecordWithoutTruncating(int fieldOffset) throws Exception {
    Path path = directory.resolve("wal");
    try (var wal = open(path)) {
      await(wal.appendAndSync(FIRST));
      await(wal.appendAndSync(SECOND));
    }
    long size = Files.size(path);
    long offset = WalFile.HEADER_BYTES + fieldOffset;
    try (var channel = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
      var value = ByteBuffer.allocate(1);
      assertThat(channel.read(value, offset)).isEqualTo(1);
      value.put(0, (byte) (value.get(0) ^ 1)).rewind();
      assertThat(channel.write(value, offset)).isEqualTo(1);
    }

    assertThatThrownBy(() -> open(path)).isInstanceOf(IOException.class);
    assertThat(Files.size(path)).isEqualTo(size);
  }

  @Test
  void rejectsASecondWriterAndDrainsAcceptedWorkOnClose() throws Exception {
    Path path = directory.resolve("wal");
    CompletionStage<Void> accepted;
    try (var wal = open(path)) {
      assertThatThrownBy(() -> open(path)).isInstanceOf(IOException.class);
      accepted = wal.appendAndSync(FIRST);
    }
    assertThat(accepted.toCompletableFuture()).isCompletedWithValue(null);
    try (var reopened = open(path)) {
      assertThat(await(reopened.replay())).containsExactly(FIRST);
    }
  }

  @Test
  void replaysTheAcknowledgedPrefixAfterForciblyKillingTheWriterProcess() throws Exception {
    Path path = directory.resolve("wal");
    var process =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                classLocation(WalCrashChild.class)
                    + File.pathSeparator
                    + classLocation(FileWal.class),
                WalCrashChild.class.getName(),
                path.toString())
            .redirectErrorStream(true)
            .start();
    try (var output =
        new BufferedReader(
            new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
      try {
        var reachedSync =
            CompletableFuture.supplyAsync(() -> {
              try {
                return output.readLine();
              } catch (IOException cause) {
                throw new UncheckedIOException(cause);
              }
            });
        assertThat(await(reachedSync)).isEqualTo(WalCrashChild.BEFORE_SECOND_SYNC);
        assertThatThrownBy(() -> open(path)).isInstanceOf(IOException.class);
        process.destroyForcibly();
        assertThat(process.waitFor(10, SECONDS)).isTrue();
      } finally {
        if (process.isAlive()) {
          process.destroyForcibly();
          process.waitFor(10, SECONDS);
        }
      }
    }
    try (var reopened = open(path)) {
      // SIGKILL leaves page-cache data intact. The second complete record may survive too.
      assertThat(await(reopened.replay())).isIn(List.of(FIRST), List.of(FIRST, SECOND));
      await(reopened.appendAndSync(THIRD));
      assertThat(await(reopened.replay())).endsWith(THIRD);
    }
  }

  private static String classLocation(Class<?> type) throws Exception {
    return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
  }

  private static FileWal open(Path path) throws IOException {
    return FileWal.open(path, Mode.STRICT, 8, ignored -> {});
  }

  private static WalRecord record(String value) {
    return new WalRecord(1, value.getBytes(StandardCharsets.UTF_8));
  }

  private static <T> T await(CompletionStage<T> operation) throws Exception {
    return operation.toCompletableFuture().get(10, SECONDS);
  }

  private static void pauseSync(CountDownLatch entered, CountDownLatch release) throws IOException {
    entered.countDown();
    try {
      if (!release.await(10, SECONDS)) {
        throw new IOException("Timed out waiting to release test sync");
      }
    } catch (InterruptedException cause) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted test sync", cause);
    }
  }
}
