package org.geoconsensus.storage;

import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.zip.CRC32C;

/** Owns the file format, exclusive channel, and recovery of an interrupted terminal append. */
final class WalFile implements AutoCloseable {
  private static final int MAGIC = 0x47434257; // GCBW
  private static final int VERSION = 1;
  static final int HEADER_BYTES = 2 * Integer.BYTES;
  static final int ENTRY_HEADER_BYTES = 3 * Integer.BYTES + Long.BYTES;
  private static final int CHECKSUM_BYTES = Integer.BYTES;
  private static final Set<Path> OPEN_PATHS = ConcurrentHashMap.newKeySet();

  private final Path path;
  private final FileChannel channel;
  private long nextSequence;

  private WalFile(Path path, FileChannel channel, long nextSequence) {
    this.path = path;
    this.channel = channel;
    this.nextSequence = nextSequence;
  }

  static WalFile open(Path requestedPath) throws IOException {
    Path absolute = requestedPath.toAbsolutePath();
    if (absolute.getFileName() == null) {
      throw new IllegalArgumentException("WAL path requires a file name");
    }
    Path parent = absolute.getParent().toRealPath();
    Path path = parent.resolve(absolute.getFileName());
    // Exclude same-JVM opens before creating another descriptor for this inode.
    if (!OPEN_PATHS.add(path)) {
      throw new IOException("WAL already open: " + path);
    }

    FileChannel channel = null;
    try {
      if (Files.notExists(path)) {
        publishHeader(path);
      }
      if (Files.isSymbolicLink(path)) {
        throw new IOException("WAL path is a symbolic link: " + path);
      }
      channel = FileChannel.open(path, READ, WRITE);
      try {
        if (channel.tryLock() == null) {
          throw new IOException("WAL already locked: " + path);
        }
      } catch (OverlappingFileLockException cause) {
        throw new IOException("WAL already locked: " + path, cause);
      }

      var recovered = scan(channel, null);
      if (recovered.offset() < channel.size()) {
        channel.truncate(recovered.offset());
      }
      // Adopt the validated prefix, even if a past process never acknowledged its final record.
      channel.force(true);
      try (var directory = FileChannel.open(parent, READ)) {
        directory.force(true);
      }
      channel.position(recovered.offset());
      return new WalFile(path, channel, recovered.nextSequence());
    } catch (IOException | RuntimeException | Error cause) {
      try {
        if (channel != null) {
          channel.close();
        }
      } catch (IOException closeFailure) {
        cause.addSuppressed(closeFailure);
      } finally {
        OPEN_PATHS.remove(path);
      }
      throw cause;
    }
  }

  private static void publishHeader(Path path) throws IOException {
    Path temp = Files.createTempFile(path.getParent(), ".wal-header-", ".tmp");
    try {
      try (var file = FileChannel.open(temp, WRITE)) {
        var header = ByteBuffer.allocate(HEADER_BYTES).putInt(MAGIC).putInt(VERSION);
        writeFully(file, header.flip());
        file.force(true);
      }
      // Creating a hard link publishes the complete inode without overwriting an existing WAL.
      try {
        Files.createLink(path, temp);
      } catch (FileAlreadyExistsException ignored) {
        // A concurrent opener published the file. The file lock chooses the writer.
      }
    } finally {
      Files.deleteIfExists(temp);
    }
  }

  int append(WalRecord record) throws IOException {
    long sequence = nextSequence;
    nextSequence = Math.incrementExact(nextSequence);
    int length = record.payloadLength();
    var entry = ByteBuffer.allocate(ENTRY_HEADER_BYTES + length + CHECKSUM_BYTES);
    entry.putInt(length).putInt(~length).putLong(sequence).putInt(record.type());
    record.writePayload(entry);
    var checksum = new CRC32C();
    checksum.update(entry.duplicate().flip());
    entry.putInt((int) checksum.getValue());
    writeFully(channel, entry.flip());
    return entry.capacity();
  }

  List<WalRecord> replay() throws IOException {
    List<WalRecord> records = new ArrayList<>();
    var recovered = scan(channel, records::add);
    if (recovered.offset() != channel.size()
        || recovered.offset() != channel.position()
        || recovered.nextSequence() != nextSequence) {
      throw new IOException("WAL changed after opening");
    }
    return List.copyOf(records);
  }

  void sync(FileWal.Syncer syncer) throws IOException {
    syncer.sync(channel);
  }

  @Override
  public void close() throws IOException {
    try {
      channel.close();
    } finally {
      OPEN_PATHS.remove(path);
    }
  }

  private static Scan scan(FileChannel channel, Consumer<WalRecord> records) throws IOException {
    long size = channel.size();
    var header = ByteBuffer.allocate(HEADER_BYTES);
    readFully(channel, header, 0);
    if (header.getInt() != MAGIC || header.getInt() != VERSION) {
      throw new IOException("Invalid or unsupported WAL header");
    }

    long offset = HEADER_BYTES;
    long sequence = 1;
    var entry = ByteBuffer.allocate(ENTRY_HEADER_BYTES);
    var checksum = new CRC32C();
    while (size - offset >= ENTRY_HEADER_BYTES) {
      readFully(channel, entry.clear(), offset);
      int length = entry.getInt();
      if (entry.getInt() != ~length || length < 0 || length > WalRecord.MAX_PAYLOAD_BYTES) {
        throw new IOException("Invalid WAL record length at offset " + offset);
      }
      long entrySequence = entry.getLong();
      int type = entry.getInt();
      if (entrySequence != sequence || sequence == Long.MAX_VALUE || type < 0) {
        throw new IOException("Invalid WAL sequence or type at offset " + offset);
      }
      int frameBytes = ENTRY_HEADER_BYTES + length + CHECKSUM_BYTES;
      if (size - offset < frameBytes) {
        break;
      }

      var body = ByteBuffer.allocate(length + CHECKSUM_BYTES);
      readFully(channel, body, offset + ENTRY_HEADER_BYTES);
      checksum.reset();
      checksum.update(entry.rewind());
      checksum.update(body.duplicate().limit(length));
      if (body.getInt(length) != (int) checksum.getValue()) {
        throw new IOException("WAL checksum mismatch at offset " + offset);
      }
      if (records != null) {
        byte[] payload = new byte[length];
        body.get(payload);
        records.accept(new WalRecord(type, payload));
      }
      offset += frameBytes;
      sequence++;
    }
    return new Scan(offset, sequence);
  }

  private static void writeFully(FileChannel channel, ByteBuffer buffer) throws IOException {
    while (buffer.hasRemaining()) {
      channel.write(buffer);
    }
  }

  private static void readFully(FileChannel channel, ByteBuffer buffer, long offset)
      throws IOException {
    while (buffer.hasRemaining()) {
      int bytes = channel.read(buffer, offset);
      if (bytes < 0) {
        throw new EOFException("Unexpected end of WAL at offset " + offset);
      }
      offset += bytes;
    }
    buffer.flip();
  }

  private record Scan(long offset, long nextSequence) {}
}
