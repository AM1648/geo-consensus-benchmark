package org.geoconsensus.storage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIOException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import org.geoconsensus.storage.SnapshotFile.Metadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SnapshotFileTest {
  @TempDir Path directory;

  @Test
  void publishesAReplacementAfterEncodingAndRetainsOpaqueMetadata() throws IOException {
    Path path = directory.resolve("snapshot");
    SnapshotFile.publish(path, new Metadata(1, new byte[] {3}), output -> output.writeUTF("old"));
    byte[] protocolState = {4, 5};
    var metadata = new Metadata(6, protocolState);
    protocolState[0] = 0;

    SnapshotFile.publish(
        path,
        metadata,
        output -> {
          output.writeUTF("new");
          assertThat(SnapshotFile.restore(path, input -> input.readUTF()).payload())
              .isEqualTo("old");
        });

    var restored =
        SnapshotFile.restore(
            path,
            input -> {
              SnapshotFile.publish(
                  path, new Metadata(7, new byte[0]), output -> output.writeUTF("latest"));
              return input.readUTF();
            });
    assertThat(restored.payload()).isEqualTo("new");
    assertThat(restored.metadata()).isEqualTo(new Metadata(6, new byte[] {4, 5}));
    byte[] returned = restored.metadata().protocolState();
    returned[0] = 0;
    assertThat(restored.metadata().protocolState()).containsExactly(4, 5);
    assertThat(SnapshotFile.restore(path, input -> input.readUTF()).payload()).isEqualTo("latest");
  }

  @Test
  void preservesThePreviousSnapshotIfWritingTheReplacementFails() throws IOException {
    Path path = directory.resolve("snapshot");
    var metadata = new Metadata(3, new byte[] {6});
    SnapshotFile.publish(path, metadata, output -> output.writeUTF("previous"));
    var failure = new IOException("injected snapshot write failure");

    assertThatThrownBy(() ->
            SnapshotFile.publish(
                path,
                new Metadata(4, new byte[] {7}),
                output -> {
                  output.writeUTF("partial");
                  throw failure;
                }))
        .isSameAs(failure);
    assertThat(SnapshotFile.restore(path, input -> input.readUTF()))
        .isEqualTo(new SnapshotFile.Restored<>(metadata, "previous"));
    try (var files = Files.list(directory)) {
      assertThat(files.toList()).containsExactly(path);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void rejectsCorruptAndTruncatedFilesBeforeDecoding(boolean truncate) throws IOException {
    Path path = directory.resolve("snapshot");
    SnapshotFile.publish(path, new Metadata(3, new byte[] {6, 9}), output -> output.writeInt(123));
    try (var file = FileChannel.open(path, StandardOpenOption.WRITE)) {
      long offset = file.size() - Integer.BYTES - 1;
      if (truncate) {
        file.truncate(offset);
      } else {
        file.write(ByteBuffer.wrap(new byte[] {0}), offset);
      }
    }

    assertThatIOException()
        .isThrownBy(() ->
            SnapshotFile.restore(
                path,
                input -> {
                  throw new AssertionError("Corrupt payload reached the decoder");
                }));
  }

  @Test
  void requiresTheDecoderToConsumeThePayload() throws IOException {
    Path path = directory.resolve("snapshot");
    SnapshotFile.publish(
        path,
        new Metadata(0, new byte[0]),
        output -> {
          output.writeInt(12);
          output.writeInt(13);
        });

    assertThatIOException()
        .isThrownBy(() -> SnapshotFile.restore(path, DataInputStream::readInt))
        .withMessageContaining("Unconsumed");
  }
}
