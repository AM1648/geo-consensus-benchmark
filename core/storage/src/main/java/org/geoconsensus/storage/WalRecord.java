package org.geoconsensus.storage;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;

/** An immutable WAL record whose type and payload are interpreted by the protocol. */
public record WalRecord(int type, byte[] payload) {
  public static final int MAX_PAYLOAD_BYTES = 16 * 1024 * 1024;

  public WalRecord {
    Objects.requireNonNull(payload, "payload");
    if (type < 0 || payload.length > MAX_PAYLOAD_BYTES) {
      throw new IllegalArgumentException("Invalid WAL record type or payload size");
    }
    payload = payload.clone();
  }

  @Override
  public byte[] payload() {
    return payload.clone();
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof WalRecord record
        && type == record.type
        && Arrays.equals(payload, record.payload);
  }

  @Override
  public int hashCode() {
    return 31 * Integer.hashCode(type) + Arrays.hashCode(payload);
  }

  int payloadLength() {
    return payload.length;
  }

  void writePayload(ByteBuffer buffer) {
    buffer.put(payload);
  }
}
