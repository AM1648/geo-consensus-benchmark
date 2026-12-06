package org.geoconsensus.transport.grpc;

/** Call admission and protobuf size limits for a transport endpoint. */
public record GrpcLimits(int inFlightCalls, int messageBytes) {
  public GrpcLimits {
    if (inFlightCalls <= 0 || messageBytes <= 0) {
      throw new IllegalArgumentException("gRPC call and message limits must be positive");
    }
  }
}
