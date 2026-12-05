package org.geoconsensus.common;

import java.util.Objects;

/** Stable label for a region in a topology. */
public record RegionId(String value) {
  public RegionId {
    Objects.requireNonNull(value, "region ID");
    if (value.isBlank()) {
      throw new IllegalArgumentException("Region ID must not be blank");
    }
  }
}
