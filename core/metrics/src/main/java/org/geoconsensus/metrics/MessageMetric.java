package org.geoconsensus.metrics;

/** One outbound application message, unserialized request failure, or local effect. */
public record MessageMetric(Path path, Kind kind, long payloadBytes) {
  public enum Path {
    PEER_INTRA_REGION,
    PEER_WAN,
    CLIENT,
    SELF
  }

  public enum Kind {
    REQUEST,
    RESPONSE,
    UNSERIALIZED_REQUEST_FAILURE,
    LOCAL_EFFECT
  }

  /** Protobuf payload plus the five-byte gRPC prefix for a serialized message. */
  public long framedBytes() {
    return switch (kind) {
      case REQUEST, RESPONSE -> payloadBytes + 5;
      case UNSERIALIZED_REQUEST_FAILURE, LOCAL_EFFECT -> 0;
    };
  }
}
