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
    return value(INITIAL, Objects.checkIndex(keyIndex, KEY_COUNT));
  }

  /** Generates a payload for a non-negative write ID that is unique within the run. */
  public static KvValue writeValue(long writeId) {
    if (writeId < 0) {
      throw new IllegalArgumentException("Write ID must be non-negative");
    }
    return value(WRITE, writeId);
  }

  private static KvValue value(byte namespace, long id) {
    byte[] bytes = new byte[KvValue.SIZE_BYTES];
    new Random(id).nextBytes(bytes);
    ByteBuffer.wrap(bytes).put(namespace).putLong(id);
    return new KvValue(bytes);
  }
}
