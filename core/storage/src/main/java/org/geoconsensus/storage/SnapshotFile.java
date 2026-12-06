package org.geoconsensus.storage;

import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Objects;
import java.util.zip.CRC32C;
import java.util.zip.CheckedInputStream;
import java.util.zip.CheckedOutputStream;

/** Publishes and reads immutable snapshots on a local filesystem, outside protocol delivery. */
public final class SnapshotFile {
  private static final int MAGIC = 0x47434253; // GCBS
  private static final int VERSION = 1;
  private static final int HEADER_BYTES = 3 * Integer.BYTES + Long.BYTES;
  private static final int MAX_PROTOCOL_STATE_BYTES = 16 * 1024 * 1024;

  private SnapshotFile() {}

  /**
   * The WAL sequence and opaque protocol state captured at the same cut as the payload. Protocol
   * state contains the execution frontier and the metadata needed to restore protocol safety.
   */
  public record Metadata(long walSequence, byte[] protocolState) {
    public Metadata {
      Objects.requireNonNull(protocolState, "protocolState");
      if (walSequence < 0 || protocolState.length > MAX_PROTOCOL_STATE_BYTES) {
        throw new IllegalArgumentException("Invalid snapshot WAL sequence or protocol state size");
      }
      protocolState = protocolState.clone();
    }

    @Override
    public byte[] protocolState() {
      return protocolState.clone();
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof Metadata metadata
          && walSequence == metadata.walSequence
          && Arrays.equals(protocolState, metadata.protocolState);
    }

    @Override
    public int hashCode() {
      return 31 * Long.hashCode(walSequence) + Arrays.hashCode(protocolState);
    }
  }

  public record Restored<T>(Metadata metadata, T payload) {}

  @FunctionalInterface
  public interface PayloadWriter {
    void write(DataOutputStream output) throws IOException;
  }

  @FunctionalInterface
  public interface PayloadReader<T> {
    T read(DataInputStream input) throws IOException;
  }

  /**
   * Syncs a temporary file, atomically replaces the target, and syncs its directory before
   * returning. The caller serializes publications and supplies an immutable payload.
   */
  public static void publish(Path path, Metadata metadata, PayloadWriter payload)
      throws IOException {
    Objects.requireNonNull(metadata, "metadata");
    Objects.requireNonNull(payload, "payload");
    Path target = path.toAbsolutePath();
    Path parent = target.getParent();
    if (parent == null) {
      throw new IllegalArgumentException("Snapshot path requires a file name");
    }
    Path temp = Files.createTempFile(parent, ".snapshot-", ".tmp");
    try {
      try (var file = FileChannel.open(temp, WRITE);
          var raw = new BufferedOutputStream(Channels.newOutputStream(file))) {
        var checksum = new CRC32C();
        var data = new DataOutputStream(new CheckedOutputStream(raw, checksum));
        data.writeInt(MAGIC);
        data.writeInt(VERSION);
        data.writeLong(metadata.walSequence());
        data.writeInt(metadata.protocolState.length);
        data.write(metadata.protocolState);
        payload.write(data);
        new DataOutputStream(raw).writeInt((int) checksum.getValue());
        raw.flush();
        file.force(true);
      }
      Files.move(temp, target, ATOMIC_MOVE);
      try (var directory = FileChannel.open(parent, READ)) {
        directory.force(true);
      }
    } finally {
      Files.deleteIfExists(temp);
    }
  }

  /** Verifies the whole file before decoding the metadata and payload from the same inode. */
  public static <T> Restored<T> restore(Path path, PayloadReader<T> reader) throws IOException {
    try (var file = FileChannel.open(path, READ)) {
      long contentBytes = file.size() - Integer.BYTES;
      if (contentBytes < HEADER_BYTES) {
        throw new IOException("Incomplete snapshot header or checksum");
      }
      verifyChecksum(file, contentBytes);
      file.position(0);

      var content =
          new BoundedInput(new BufferedInputStream(Channels.newInputStream(file)), contentBytes);
      var data = new DataInputStream(content);
      if (data.readInt() != MAGIC || data.readInt() != VERSION) {
        throw new IOException("Invalid or unsupported snapshot header");
      }
      long walSequence = data.readLong();
      int metadataBytes = data.readInt();
      if (walSequence < 0
          || metadataBytes < 0
          || metadataBytes > MAX_PROTOCOL_STATE_BYTES
          || metadataBytes > content.remaining) {
        throw new IOException("Invalid snapshot WAL sequence or protocol state size");
      }
      byte[] protocolState = new byte[metadataBytes];
      data.readFully(protocolState);
      T payload = reader.read(data);
      if (content.remaining != 0) {
        throw new IOException("Unconsumed snapshot payload");
      }
      return new Restored<>(new Metadata(walSequence, protocolState), payload);
    }
  }

  private static void verifyChecksum(FileChannel file, long contentBytes) throws IOException {
    var raw = new BufferedInputStream(Channels.newInputStream(file));
    var checksum = new CRC32C();
    var input = new CheckedInputStream(new BoundedInput(raw, contentBytes), checksum);
    if (input.transferTo(OutputStream.nullOutputStream()) != contentBytes
        || new DataInputStream(raw).readInt() != (int) checksum.getValue()
        || raw.read() != -1) {
      throw new IOException("Snapshot checksum or length mismatch");
    }
  }

  private static final class BoundedInput extends InputStream {
    private final InputStream input;
    private long remaining;

    private BoundedInput(InputStream input, long remaining) {
      this.input = input;
      this.remaining = remaining;
    }

    @Override
    public int read() throws IOException {
      if (remaining == 0) {
        return -1;
      }
      int value = input.read();
      if (value >= 0) {
        remaining--;
      }
      return value;
    }

    @Override
    public int read(byte[] bytes, int offset, int length) throws IOException {
      Objects.checkFromIndexSize(offset, length, bytes.length);
      if (length == 0) {
        return 0;
      }
      if (remaining == 0) {
        return -1;
      }
      int read = input.read(bytes, offset, (int) Math.min(length, remaining));
      if (read > 0) {
        remaining -= read;
      }
      return read;
    }
  }
}
