package org.geoconsensus.statemachine;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.common.kv.KvValue;

/** Applies committed commands in the protocol's execution order on one owner thread. */
public final class KvStateMachine {
  private static final int STATE_VERSION = 1;
  private static final Comparator<RequestId> REQUEST_ORDER =
      Comparator.comparing((RequestId id) -> id.clientId().value())
          .thenComparingLong(RequestId::sequenceNumber);

  private final Map<String, KvValue> registers;
  private final Map<RequestId, AppliedRequest> applied;

  private KvStateMachine(int keyCount) {
    registers = HashMap.newHashMap(keyCount);
    applied = new HashMap<>();
    for (int i = 0; i < keyCount; i++) {
      registers.put(BenchmarkData.key(i), BenchmarkData.initialValue(i));
    }
  }

  private KvStateMachine(Snapshot snapshot) {
    registers = new HashMap<>(snapshot.registers);
    applied = new HashMap<>(snapshot.applied);
  }

  /** Creates the full benchmark keyspace, with an empty deduplication table. */
  public static KvStateMachine withGenesis() {
    return new KvStateMachine(BenchmarkData.KEY_COUNT);
  }

  /** Creates a smaller prefix of the same keyspace for simulation. */
  public static KvStateMachine withGenesisPrefix(int keyCount) {
    if (keyCount <= 0 || keyCount > BenchmarkData.KEY_COUNT) {
      throw new IllegalArgumentException(
          "Genesis size outside the benchmark keyspace: " + keyCount);
    }
    return new KvStateMachine(keyCount);
  }

  /**
   * Executes a committed operation or returns its original result on retry.
   *
   * @throws IllegalArgumentException if the key is unknown or the request ID names a different
   *     command
   */
  public KvResult apply(KvCommand command) {
    Objects.requireNonNull(command, "command");
    var previous = applied.get(command.requestId());
    if (previous != null) {
      if (!previous.command().equals(command)) {
        throw new IllegalArgumentException("Request ID reused for a different command");
      }
      return previous.result();
    }

    var current = registers.get(command.key());
    if (current == null) {
      throw new IllegalArgumentException("Unknown register key: " + command.key());
    }
    KvResult result =
        switch (command) {
          case KvCommand.Get ignored -> new KvResult.Get(current);
          case KvCommand.Put put -> {
            registers.put(put.key(), put.value());
            yield KvResult.Put.OK;
          }
        };
    applied.put(command.requestId(), new AppliedRequest(command, result));
    return result;
  }

  public int keyCount() {
    return registers.size();
  }

  public int appliedRequestCount() {
    return applied.size();
  }

  /** Captures the register values and retry history together on the owner thread. */
  public Snapshot snapshot() {
    return new Snapshot(registers, applied);
  }

  /** Computes SHA-256 over the registers and retry history in canonical order. */
  public String stateHash() {
    MessageDigest digest;
    try {
      digest = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException cause) {
      throw new IllegalStateException("SHA-256 unavailable", cause);
    }

    try (var output =
        new DataOutputStream(new DigestOutputStream(OutputStream.nullOutputStream(), digest))) {
      writeState(output, registers, applied);
    } catch (IOException cause) {
      throw new UncheckedIOException(cause);
    }
    return HexFormat.of().formatHex(digest.digest());
  }

  private static void writeState(
      DataOutputStream output,
      Map<String, KvValue> registers,
      Map<RequestId, AppliedRequest> applied)
      throws IOException {
    output.writeInt(STATE_VERSION);
    output.writeInt(registers.size());
    for (String key : registers.keySet().stream().sorted().toList()) {
      writeString(output, key);
      output.write(registers.get(key).bytes());
    }

    output.writeInt(applied.size());
    for (RequestId id : applied.keySet().stream().sorted(REQUEST_ORDER).toList()) {
      writeString(output, id.clientId().value());
      output.writeLong(id.sequenceNumber());
      writeApplied(output, applied.get(id));
    }
  }

  private static void writeApplied(DataOutputStream output, AppliedRequest request)
      throws IOException {
    writeString(output, request.command().key());
    switch (request.command()) {
      case KvCommand.Get ignored -> output.writeByte(0);
      case KvCommand.Put put -> {
        output.writeByte(1);
        output.write(put.value().bytes());
      }
    }
    if (request.result() instanceof KvResult.Get read) {
      output.write(read.value().bytes());
    }
  }

  private static void writeString(DataOutputStream output, String value) throws IOException {
    output.writeInt(value.length());
    output.writeChars(value);
  }

  /** An immutable cut that can be serialized independently of the live state machine. */
  public static final class Snapshot {
    private final Map<String, KvValue> registers;
    private final Map<RequestId, AppliedRequest> applied;

    private Snapshot(Map<String, KvValue> registers, Map<RequestId, AppliedRequest> applied) {
      this.registers = Map.copyOf(registers);
      this.applied = Map.copyOf(applied);
    }

    public void writeTo(DataOutputStream output) throws IOException {
      writeState(output, registers, applied);
    }

    public static Snapshot readFrom(DataInputStream input) throws IOException {
      if (input.readInt() != STATE_VERSION) {
        throw new IOException("Unsupported register snapshot version");
      }
      int keyCount = input.readInt();
      if (keyCount <= 0 || keyCount > BenchmarkData.KEY_COUNT) {
        throw new IOException("Invalid register snapshot key count");
      }
      Map<String, KvValue> registers = HashMap.newHashMap(keyCount);
      for (int i = 0; i < keyCount; i++) {
        String key = readString(input);
        if (registers.putIfAbsent(key, readValue(input)) != null) {
          throw new IOException("Duplicate register key in snapshot");
        }
      }
      for (int i = 0; i < keyCount; i++) {
        if (!registers.containsKey(BenchmarkData.key(i))) {
          throw new IOException("Invalid register keyspace in snapshot");
        }
      }

      int requestCount = input.readInt();
      if (requestCount < 0) {
        throw new IOException("Invalid request count in snapshot");
      }
      Map<RequestId, AppliedRequest> applied = new HashMap<>();
      for (int i = 0; i < requestCount; i++) {
        RequestId id = readRequestId(input);
        String key = readString(input);
        if (!registers.containsKey(key)) {
          throw new IOException("Unknown command key in snapshot");
        }
        var request =
            switch (input.readUnsignedByte()) {
              case 0 ->
                  new AppliedRequest(
                      new KvCommand.Get(id, key), new KvResult.Get(readValue(input)));
              case 1 ->
                  new AppliedRequest(new KvCommand.Put(id, key, readValue(input)), KvResult.Put.OK);
              default -> throw new IOException("Unknown command type in snapshot");
            };
        if (applied.putIfAbsent(id, request) != null) {
          throw new IOException("Duplicate request ID in snapshot");
        }
      }
      return new Snapshot(registers, applied);
    }

    /** Creates a fresh, independent state machine at this cut. */
    public KvStateMachine restore() {
      return new KvStateMachine(this);
    }
  }

  private static RequestId readRequestId(DataInputStream input) throws IOException {
    try {
      return new RequestId(new ClientId(readString(input)), input.readLong());
    } catch (IllegalArgumentException cause) {
      throw new IOException("Invalid request ID in snapshot", cause);
    }
  }

  private static String readString(DataInputStream input) throws IOException {
    int chars = input.readInt();
    if (chars < 0) {
      throw new IOException("Invalid string length in snapshot");
    }
    var value = new StringBuilder(Math.min(chars, 256));
    for (int i = 0; i < chars; i++) {
      value.append(input.readChar());
    }
    return value.toString();
  }

  private static KvValue readValue(DataInputStream input) throws IOException {
    byte[] bytes = new byte[KvValue.SIZE_BYTES];
    input.readFully(bytes);
    return new KvValue(bytes);
  }

  private record AppliedRequest(KvCommand command, KvResult result) {}
}
