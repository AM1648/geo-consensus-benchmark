package org.geoconsensus.raft;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvValue;
import org.geoconsensus.storage.DurableStore;
import org.geoconsensus.storage.WalRecord;

/** Encodes each Raft transition as one record in the shared WAL. */
public final class RaftWal implements DurableStore<RaftRecord> {
  private static final int TYPE = 1;
  private static final int VERSION = 1;
  private final DurableStore<WalRecord> wal;

  public RaftWal(DurableStore<WalRecord> wal) {
    this.wal = Objects.requireNonNull(wal);
  }

  @Override
  public CompletionStage<Void> appendAndSync(RaftRecord record) {
    try {
      return wal.appendAndSync(encode(record));
    } catch (IOException cause) {
      return CompletableFuture.failedStage(cause);
    }
  }

  @Override
  public CompletionStage<Void> appendAllAndSync(List<RaftRecord> records) {
    var encoded = new ArrayList<WalRecord>(records.size());
    try {
      for (RaftRecord record : records) {
        encoded.add(encode(record));
      }
      return wal.appendAllAndSync(encoded);
    } catch (IOException cause) {
      return CompletableFuture.failedStage(cause);
    }
  }

  @Override
  public CompletionStage<List<RaftRecord>> replay() {
    return wal.replay()
        .thenApply(records -> {
          var decoded = new ArrayList<RaftRecord>(records.size());
          try {
            for (WalRecord record : records) {
              decoded.add(decode(record));
            }
          } catch (IOException cause) {
            throw new UncheckedIOException(cause);
          }
          return List.copyOf(decoded);
        });
  }

  private static WalRecord encode(RaftRecord record) throws IOException {
    var bytes = new ByteArrayOutputStream();
    try (var output = new DataOutputStream(bytes)) {
      output.writeByte(VERSION);
      output.writeLong(record.term());
      output.writeInt(record.votedFor() == null ? -1 : record.votedFor().value());
      output.writeInt(record.index());
      if (record.entry() != null) {
        output.writeLong(record.entry().term());
        var command = record.entry().command();
        if (command == null) {
          output.writeByte(0);
        } else {
          output.writeByte(command instanceof KvCommand.Get ? 1 : 2);
          writeString(output, command.requestId().clientId().value());
          output.writeLong(command.requestId().sequenceNumber());
          writeString(output, command.key());
          if (command instanceof KvCommand.Put put) {
            output.write(put.value().bytes());
          }
        }
      }
    }
    return new WalRecord(TYPE, bytes.toByteArray());
  }

  private static RaftRecord decode(WalRecord record) throws IOException {
    try (var input = new DataInputStream(new ByteArrayInputStream(record.payload()))) {
      if (record.type() != TYPE || input.readUnsignedByte() != VERSION) {
        throw new IOException("Unsupported Raft WAL record");
      }
      long term = input.readLong();
      int vote = input.readInt();
      int index = input.readInt();
      var entry = index == 0 ? null : new RaftRecord.Entry(input.readLong(), readCommand(input));
      if (input.read() != -1) {
        throw new IOException("Trailing data in Raft WAL record");
      }
      return new RaftRecord(term, vote == -1 ? null : new NodeId(vote), index, entry);
    } catch (IllegalArgumentException cause) {
      throw new IOException("Invalid Raft WAL record", cause);
    }
  }

  private static KvCommand readCommand(DataInputStream input) throws IOException {
    int operation = input.readUnsignedByte();
    if (operation == 0) {
      return null;
    }
    var id = new RequestId(new ClientId(readString(input)), input.readLong());
    String key = readString(input);
    return switch (operation) {
      case 1 -> new KvCommand.Get(id, key);
      case 2 -> new KvCommand.Put(id, key, new KvValue(input.readNBytes(KvValue.SIZE_BYTES)));
      default -> throw new IOException("Unknown command type in Raft WAL");
    };
  }

  private static void writeString(DataOutputStream output, String value) throws IOException {
    if (value.length() > WalRecord.MAX_PAYLOAD_BYTES / Character.BYTES) {
      throw new IOException("Raft WAL string exceeds record limit");
    }
    output.writeInt(value.length());
    output.writeChars(value);
  }

  private static String readString(DataInputStream input) throws IOException {
    int length = input.readInt();
    if (length < 0 || length > input.available() / Character.BYTES) {
      throw new IOException("Invalid string length in Raft WAL");
    }
    var characters = new char[length];
    for (int i = 0; i < length; i++) {
      characters[i] = input.readChar();
    }
    return new String(characters);
  }
}
