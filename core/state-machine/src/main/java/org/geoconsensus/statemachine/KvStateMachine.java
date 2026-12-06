package org.geoconsensus.statemachine;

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
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.common.kv.KvValue;

/** Applies committed commands in the protocol's execution order on one owner thread. */
public final class KvStateMachine {
  private static final Comparator<RequestId> REQUEST_ORDER =
      Comparator.comparing((RequestId id) -> id.clientId().value())
          .thenComparingLong(RequestId::sequenceNumber);

  private final Map<String, KvValue> registers;
  private final Map<RequestId, AppliedRequest> applied = new HashMap<>();

  private KvStateMachine(int keyCount) {
    registers = HashMap.newHashMap(keyCount);
    for (int i = 0; i < keyCount; i++) {
      registers.put(BenchmarkData.key(i), BenchmarkData.initialValue(i));
    }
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
      output.writeInt(1); // Hash format version.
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
    } catch (IOException cause) {
      throw new UncheckedIOException(cause);
    }
    return HexFormat.of().formatHex(digest.digest());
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

  private record AppliedRequest(KvCommand command, KvResult result) {}
}
