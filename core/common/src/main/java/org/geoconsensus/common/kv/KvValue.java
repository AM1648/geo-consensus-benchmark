package org.geoconsensus.common.kv;

import java.util.Arrays;
import java.util.Objects;

/** Immutable register value with bytewise equality for comparing retried writes. */
public final class KvValue {
  public static final int SIZE_BYTES = 1_024;

  private final byte[] bytes;

  public KvValue(byte[] bytes) {
    Objects.requireNonNull(bytes, "bytes");
    if (bytes.length != SIZE_BYTES) {
      throw new IllegalArgumentException("Register value must be exactly " + SIZE_BYTES + " bytes");
    }
    this.bytes = bytes.clone();
  }

  public byte[] bytes() {
    return bytes.clone();
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof KvValue value && Arrays.equals(bytes, value.bytes);
  }

  @Override
  public int hashCode() {
    return Arrays.hashCode(bytes);
  }
}
