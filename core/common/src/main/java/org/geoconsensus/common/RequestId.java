package org.geoconsensus.common;

import java.util.Objects;

/** Identifies one logical request across attempts and protocol instances. */
public record RequestId(ClientId clientId, long sequenceNumber) {
  public RequestId {
    Objects.requireNonNull(clientId, "clientId");
    if (sequenceNumber < 0) {
      throw new IllegalArgumentException("Request sequence number must be non-negative");
    }
  }
}
