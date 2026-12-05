package org.geoconsensus.common;

import java.util.Objects;

/** Identifies the client sequence namespace within a run. */
public record ClientId(String value) {
  public ClientId {
    Objects.requireNonNull(value, "client ID");
    if (value.isBlank()) {
      throw new IllegalArgumentException("Client ID must not be blank");
    }
  }
}
