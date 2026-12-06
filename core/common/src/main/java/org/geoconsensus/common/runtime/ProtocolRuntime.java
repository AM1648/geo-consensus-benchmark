package org.geoconsensus.common.runtime;

import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Runs protocol transitions one at a time. The executor must enqueue callbacks without blocking or
 * running them inline, and deliver them on the designated event-loop thread. The effect dispatcher
 * starts asynchronous work without blocking. Submissions and effect completions may come from other
 * threads. An uncaught transition exception or executor rejection terminates the runtime, abandons
 * its remaining work, and makes the cause available through {@link #status()}.
 */
public final class ProtocolRuntime<I, F, R> {
  @FunctionalInterface
  public interface Protocol<I, F, R> {
    void onEvent(ProtocolEvent<I, F, R> event, Consumer<F> emit);
  }

  public enum State {
    NEW,
    RUNNING,
    DRAINING,
    STOPPED,
    FAILED
  }

  public enum Submission {
    ACCEPTED,
    OVERLOADED,
    NOT_RUNNING
  }

  /** Outstanding effects include completions waiting to be delivered. */
  public record Status(State state, int queuedEvents, int outstandingEffects, Throwable failure) {}

  private final Executor eventLoop;
  private final Protocol<I, F, R> protocol;
  private final Function<F, CompletionStage<R>> dispatchEffect;
  private final int inputCapacity;
  private final int effectCapacity;
  private final ArrayDeque<ProtocolEvent<I, F, R>> mailbox = new ArrayDeque<>();

  private final CompletableFuture<Void> termination = new CompletableFuture<>();
  private State state = State.NEW;
  private Throwable failure;
  private int queuedInputs;
  private int outstandingEffects;
  private boolean deliveryPending;
  private Thread effectOwner;

  public ProtocolRuntime(
      Executor eventLoop,
      Protocol<I, F, R> protocol,
      Function<F, CompletionStage<R>> dispatchEffect,
      int inputCapacity,
      int effectCapacity) {
    this.eventLoop = Objects.requireNonNull(eventLoop, "eventLoop");
    this.protocol = Objects.requireNonNull(protocol, "protocol");
    this.dispatchEffect = Objects.requireNonNull(dispatchEffect, "dispatchEffect");
    if (inputCapacity <= 0 || effectCapacity <= 0) {
      throw new IllegalArgumentException("Input and effect capacities must be positive");
    }
    this.inputCapacity = inputCapacity;
    this.effectCapacity = effectCapacity;
  }

  /** Queues startup ahead of any inputs. Each runtime represents one node incarnation. */
  public synchronized void start() {
    if (state != State.NEW) {
      throw new IllegalStateException("Runtime has already been started");
    }
    state = State.RUNNING;
    mailbox.addLast(new ProtocolEvent.Started<>());
    scheduleDelivery();
  }

  /** An overloaded caller retains responsibility for retrying or rejecting the input. */
  public synchronized Submission submit(I input) {
    Objects.requireNonNull(input, "input");
    if (state != State.RUNNING) {
      return Submission.NOT_RUNNING;
    }
    if (queuedInputs == inputCapacity) {
      return Submission.OVERLOADED;
    }
    mailbox.addLast(new ProtocolEvent.Input<>(input));
    queuedInputs++;
    scheduleDelivery();
    return state == State.FAILED ? Submission.NOT_RUNNING : Submission.ACCEPTED;
  }

  /** Closes intake and waits asynchronously for accepted events and effects before Stopped. */
  public synchronized void stop() {
    if (state == State.RUNNING) {
      state = State.DRAINING;
      scheduleDelivery();
    }
  }

  /**
   * Abandons queued work. A simulated crash calls this between deliveries and closes its adapters.
   */
  public synchronized void abort(Throwable cause) {
    Objects.requireNonNull(cause, "cause");
    if (state != State.STOPPED && state != State.FAILED) {
      fail(cause);
    }
  }

  /** Completes on stop or exceptionally on terminal failure. Inline callbacks must not block. */
  public CompletionStage<Void> termination() {
    return termination.minimalCompletionStage();
  }

  public synchronized Status status() {
    return new Status(state, mailbox.size(), outstandingEffects, failure);
  }

  // Called with the monitor held. Keep at most one scheduled delivery per runtime.
  private void scheduleDelivery() {
    if (deliveryPending || (mailbox.isEmpty() && !readyToStop())) {
      return;
    }
    deliveryPending = true;
    try {
      eventLoop.execute(this::deliver);
    } catch (RuntimeException | Error cause) {
      fail(cause);
      if (cause instanceof Error error) {
        throw error;
      }
    }
  }

  private boolean readyToStop() {
    return state == State.DRAINING && outstandingEffects == 0;
  }

  private void deliver() {
    if (Thread.holdsLock(this)) {
      throw new IllegalStateException("Event-loop executor ran a delivery inline");
    }

    ProtocolEvent<I, F, R> event;
    synchronized (this) {
      if (state == State.FAILED) {
        return;
      }
      event = mailbox.pollFirst();
      if (event == null) {
        event = new ProtocolEvent.Stopped<>();
      } else {
        effectOwner = Thread.currentThread();
        if (event instanceof ProtocolEvent.Input<?, ?, ?>) {
          queuedInputs--;
        } else if (event instanceof ProtocolEvent.EffectCompleted<?, ?, ?>) {
          outstandingEffects--;
        }
      }
    }

    try {
      protocol.onEvent(event, this::emit);
    } catch (RuntimeException | Error cause) {
      synchronized (this) {
        if (state != State.FAILED) {
          fail(cause);
        }
      }
      if (cause instanceof Error error) {
        throw error;
      }
      return;
    }

    synchronized (this) {
      if (state == State.FAILED) {
        return;
      }
      effectOwner = null;
      deliveryPending = false;
      if (event instanceof ProtocolEvent.Stopped<?, ?, ?>) {
        state = State.STOPPED;
        termination.complete(null);
        return;
      }
      scheduleDelivery();
    }
  }

  private void emit(F effect) {
    Objects.requireNonNull(effect, "effect");
    synchronized (this) {
      if (Thread.currentThread() != effectOwner) {
        throw new IllegalStateException("Effects must be emitted during a protocol transition");
      }
      if (outstandingEffects == effectCapacity) {
        throw new RejectedExecutionException(
            "In-flight effect capacity exceeded: " + effectCapacity);
      }
      outstandingEffects++;
    }

    try {
      var stage = Objects.requireNonNull(dispatchEffect.apply(effect), "effect completion stage");
      stage.whenComplete((result, cause) -> complete(effect, result, cause));
    } catch (RuntimeException cause) {
      complete(effect, null, cause);
    }
  }

  private synchronized void complete(F effect, R result, Throwable cause) {
    if (state == State.FAILED) {
      return; // Terminal failure has already made abandonment observable.
    }
    // The effect reserved this slot before dispatch, so input overload cannot discard its result.
    mailbox.addLast(new ProtocolEvent.EffectCompleted<>(effect, result, cause));
    scheduleDelivery();
  }

  // Called with the monitor held. The terminal state and cause report abandoned work.
  private void fail(Throwable cause) {
    state = State.FAILED;
    failure = cause;
    mailbox.clear();
    queuedInputs = 0;
    outstandingEffects = 0;
    deliveryPending = false;
    effectOwner = null;
    termination.completeExceptionally(cause);
  }
}
