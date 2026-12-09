package org.geoconsensus.client;

import org.geoconsensus.common.NodeId;
import org.geoconsensus.metrics.MessageMetric;

sealed interface ClientEvent {
  enum Outcome {
    SUCCESS,
    CLIENT_CAPACITY,
    EXPIRED_BEFORE_SEND,
    DEFINITE_FAILURE,
    INDETERMINATE
  }

  record Operation(
      WorkloadPlan.Arrival arrival,
      long dispatchedNanos,
      Long firstSendNanos,
      long terminalNanos,
      int attempts,
      Outcome outcome,
      String status,
      String outputValueId)
      implements ClientEvent {}

  record Attempt(
      long sequence,
      int number,
      NodeId proxy,
      long sentNanos,
      Long completedNanos,
      String status,
      boolean late,
      String outputValueId)
      implements ClientEvent {}

  record Traffic(long observedNanos, MessageMetric metric) implements ClientEvent {}
}
