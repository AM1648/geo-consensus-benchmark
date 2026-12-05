package org.geoconsensus.common.runtime;

/** Events delivered to a protocol on its event loop. Input and effect types are protocol-owned. */
public sealed interface ProtocolEvent<I, F, R> {
  record Started<I, F, R>() implements ProtocolEvent<I, F, R> {}

  /** A client, peer, or timer input submitted to the runtime. */
  record Input<I, F, R>(I value) implements ProtocolEvent<I, F, R> {}

  /**
   * Completes the original effect, including its protocol correlation data. A null failure
   * represents success. The protocol revalidates the term or ballot and operation generation before
   * acting on the result.
   */
  record EffectCompleted<I, F, R>(F effect, R result, Throwable failure)
      implements ProtocolEvent<I, F, R> {}

  /** The accepted inputs and their effects have drained. No effects may be emitted here. */
  record Stopped<I, F, R>() implements ProtocolEvent<I, F, R> {}
}
