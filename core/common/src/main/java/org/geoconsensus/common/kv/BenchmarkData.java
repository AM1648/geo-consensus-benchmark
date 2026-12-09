package org.geoconsensus.common.kv;

import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.Random;

/**
 * Deterministic keys and values for the benchmark workload. Each value starts with a namespace byte
 * (0 for genesis, 1 for writes) followed by an eight-byte big-endian ID.
 */
public final class BenchmarkData {
  public static final int KEY_COUNT = 100_000;

  private static final byte INITIAL = 0;
  private static final byte WRITE = 1;

  private BenchmarkData() {}

  public static String key(int index) {
    return "key-" + Objects.checkIndex(index, KEY_COUNT);
  }

  public static KvValue initialValue(int keyIndex) {
    return value(INITIAL, Objects.checkIndex(keyIndex, KEY_COUNT), keyIndex);
  }

  /** Generates a payload for a non-negative write ID that is unique within the run. */
  public static KvValue writeValue(long writeId) {
    return writeValue(writeId, writeId);
  }

  /** Generates a write payload using a seed independent of the write's identity. */
  public static KvValue writeValue(long writeId, long payloadSeed) {
    if (writeId < 0) {
      throw new IllegalArgumentException("Write ID must be non-negative");
    }
    return value(WRITE, writeId, payloadSeed);
  }

  /** Identifies a generated value by its namespace and embedded ID. */
  public static String valueId(KvValue value) {
    var header = ByteBuffer.wrap(value.bytes());
    byte namespace = header.get();
    long id = header.getLong();
    if (id < 0 || (namespace == INITIAL && id >= KEY_COUNT)) {
      throw new IllegalArgumentException("Invalid benchmark value ID");
    }
    return switch (namespace) {
      case INITIAL -> "genesis:" + id;
      case WRITE -> "write:" + id;
      default -> throw new IllegalArgumentException("Invalid benchmark value namespace");
    };
  }

  private static KvValue value(byte namespace, long id, long payloadSeed) {
    byte[] bytes = new byte[KvValue.SIZE_BYTES];
    new Random(payloadSeed).nextBytes(bytes);
    ByteBuffer.wrap(bytes).put(namespace).putLong(id);
    return new KvValue(bytes);
  }
}
