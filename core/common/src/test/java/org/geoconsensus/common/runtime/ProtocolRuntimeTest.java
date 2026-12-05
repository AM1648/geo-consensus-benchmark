package org.geoconsensus.common.runtime;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.geoconsensus.common.runtime.ProtocolRuntime.Submission.ACCEPTED;
import static org.geoconsensus.common.runtime.ProtocolRuntime.Submission.NOT_RUNNING;
import static org.geoconsensus.common.runtime.ProtocolRuntime.Submission.OVERLOADED;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import org.geoconsensus.common.runtime.ProtocolRuntime.State;
import org.geoconsensus.common.runtime.ProtocolRuntime.Status;
import org.geoconsensus.common.time.DeterministicScheduler;
import org.junit.jupiter.api.Test;

class ProtocolRuntimeTest {
  @Test
  void reservesCompletionSlotsAndDeliversOneEventPerSchedulerCallback() {
    var scheduler = new DeterministicScheduler(0, 1);
    var first = new CompletableFuture<String>();
    var second = new CompletableFuture<String>();
    var pending = Map.of("first", first, "second", second);
    List<String> trace = new ArrayList<>();
    var runtime =
        new ProtocolRuntime<String, Persist, String>(
            task -> scheduler.schedule(0, task),
            (event, emit) -> {
              switch (event) {
                case ProtocolEvent.Started() -> trace.add("start");
                case ProtocolEvent.Input(var input) -> {
                  trace.add(input);
                  if (pending.containsKey(input)) {
                    emit.accept(new Persist(input, 7, trace.size()));
                  }
                }
                case ProtocolEvent.EffectCompleted(var effect, var result, var failure) ->
                    trace.add(
                        effect.input()
                            + ":"
                            + effect.term()
                            + ":"
                            + effect.generation()
                            + ":"
                            + result);
                case ProtocolEvent.Stopped() -> trace.add("stop");
              }
            },
            effect -> pending.get(effect.input()),
            2,
            2);

    assertThat(runtime.submit("before start")).isEqualTo(NOT_RUNNING);
    runtime.start();
    assertThat(runtime.submit("first")).isEqualTo(ACCEPTED);
    assertThat(runtime.submit("second")).isEqualTo(ACCEPTED);
    assertThat(trace).isEmpty();
    assertThat(scheduler.runUntil(0, 1).eventsExecuted()).isEqualTo(1);
    assertThat(trace).containsExactly("start");
    scheduler.runUntil(0, 2);
    assertThat(trace).containsExactly("start", "first", "second");
    assertThat(runtime.status().outstandingEffects()).isEqualTo(2);

    assertThat(runtime.submit("queued 1")).isEqualTo(ACCEPTED);
    assertThat(runtime.submit("queued 2")).isEqualTo(ACCEPTED);
    assertThat(runtime.submit("rejected")).isEqualTo(OVERLOADED);
    second.complete("second result");
    first.complete("first result");
    assertThat(runtime.status()).isEqualTo(new Status(State.RUNNING, 4, 2, null));
    scheduler.runUntil(0, 4);

    assertThat(trace)
        .containsExactly(
            "start",
            "first",
            "second",
            "queued 1",
            "queued 2",
            "second:7:3:second result",
            "first:7:2:first result");
    assertThat(runtime.status()).isEqualTo(new Status(State.RUNNING, 0, 0, null));
  }

  @Test
  void drainsAcceptedWorkAndFollowUpEffectsBeforeStopping() {
    var scheduler = new DeterministicScheduler(0, 1);
    var durable = new CompletableFuture<String>();
    var followUp = new CompletableFuture<String>();
    List<String> trace = new ArrayList<>();
    var runtime =
        new ProtocolRuntime<String, String, String>(
            task -> scheduler.schedule(0, task),
            (event, emit) -> {
              switch (event) {
                case ProtocolEvent.Started() -> trace.add("start");
                case ProtocolEvent.Input(var input) -> emit.accept(input);
                case ProtocolEvent.EffectCompleted(var effect, var result, var failure) -> {
                  trace.add(result);
                  if (effect.equals("durable")) {
                    emit.accept("follow-up");
                  }
                }
                case ProtocolEvent.Stopped() -> trace.add("stop");
              }
            },
            effect -> effect.equals("durable") ? durable : followUp,
            1,
            1);

    runtime.start();
    assertThat(runtime.submit("durable")).isEqualTo(ACCEPTED);
    runtime.stop();
    assertThat(runtime.submit("after stop request")).isEqualTo(NOT_RUNNING);
    scheduler.runUntil(0, 2);
    assertThat(runtime.status()).isEqualTo(new Status(State.DRAINING, 0, 1, null));

    durable.complete("durable result");
    scheduler.runUntil(0, 1);
    assertThat(runtime.status()).isEqualTo(new Status(State.DRAINING, 0, 1, null));
    followUp.complete("follow-up result");
    scheduler.runUntil(0, 2);

    assertThat(trace).containsExactly("start", "durable result", "follow-up result", "stop");
    assertThat(runtime.status()).isEqualTo(new Status(State.STOPPED, 0, 0, null));
    runtime.stop();
    assertThat(runtime.submit("after stop")).isEqualTo(NOT_RUNNING);
    assertThatIllegalStateException().isThrownBy(runtime::start);
    assertThat(scheduler.pendingEvents()).isZero();
  }

  @Test
  void dispatchesForeignThreadCompletionsOnTheEventLoop() throws Exception {
    try (var owner = Executors.newSingleThreadExecutor()) {
      var ownerThread = new CompletableFuture<Thread>();
      var emitted = new CompletableFuture<Void>();
      var ioResult = new CompletableFuture<String>();
      var completionThread = new CompletableFuture<Thread>();
      var stoppedThread = new CompletableFuture<Thread>();
      var runtime =
          new ProtocolRuntime<String, String, String>(
              owner,
              (event, emit) -> {
                switch (event) {
                  case ProtocolEvent.Started() -> ownerThread.complete(Thread.currentThread());
                  case ProtocolEvent.Input(var input) -> {
                    emit.accept(input);
                    emitted.complete(null);
                  }
                  case ProtocolEvent.EffectCompleted(var effect, var result, var failure) ->
                      completionThread.complete(Thread.currentThread());
                  case ProtocolEvent.Stopped() -> stoppedThread.complete(Thread.currentThread());
                }
              },
              effect -> ioResult,
              1,
              1);
      runtime.start();
      assertThat(runtime.submit("write")).isEqualTo(ACCEPTED);
      emitted.get(5, SECONDS);
      runtime.stop();
      ioResult.complete("written");

      var thread = ownerThread.get(5, SECONDS);
      assertThat(thread).isNotSameAs(Thread.currentThread());
      assertThat(completionThread.get(5, SECONDS)).isSameAs(thread);
      assertThat(stoppedThread.get(5, SECONDS)).isSameAs(thread);
    }
  }

  @Test
  void enqueuesAlreadyResolvedEffectsAndReportsBackendFailuresAsCompletions() {
    var scheduler = new DeterministicScheduler(0, 1);
    var immediateFailure = new RejectedExecutionException("backend full");
    var asyncFailure = new IllegalStateException("I/O failed");
    var async = new CompletableFuture<String>();
    List<ProtocolEvent.EffectCompleted<String, String, String>> completions = new ArrayList<>();
    var runtime =
        new ProtocolRuntime<String, String, String>(
            task -> scheduler.schedule(0, task),
            (event, emit) -> {
              if (event instanceof ProtocolEvent.Input(var input)) {
                emit.accept(input);
              } else if (event
                  instanceof ProtocolEvent.EffectCompleted<String, String, String> completed) {
                completions.add(completed);
              }
            },
            effect ->
                switch (effect) {
                  case "rejected" -> throw immediateFailure;
                  case "immediate" -> CompletableFuture.completedFuture("result");
                  default -> async;
                },
            3,
            3);

    runtime.start();
    runtime.submit("rejected");
    runtime.submit("immediate");
    runtime.submit("asynchronous");
    scheduler.runUntil(0, 4);
    assertThat(completions).isEmpty();
    async.completeExceptionally(asyncFailure);
    scheduler.runUntil(0, 3);

    assertThat(completions)
        .containsExactly(
            new ProtocolEvent.EffectCompleted<>("rejected", null, immediateFailure),
            new ProtocolEvent.EffectCompleted<>("immediate", "result", null),
            new ProtocolEvent.EffectCompleted<>("asynchronous", null, asyncFailure));
    assertThat(runtime.status()).isEqualTo(new Status(State.RUNNING, 0, 0, null));
  }

  @Test
  void failsClosedOnUnhandledEffectOverloadAndIgnoresLateResults() {
    var scheduler = new DeterministicScheduler(0, 1);
    var pending = new CompletableFuture<String>();
    List<String> dispatched = new ArrayList<>();
    var runtime =
        new ProtocolRuntime<String, String, String>(
            task -> scheduler.schedule(0, task),
            (event, emit) -> {
              if (event instanceof ProtocolEvent.Input(var input)) {
                emit.accept(input);
              }
            },
            effect -> {
              dispatched.add(effect);
              return pending;
            },
            2,
            1);

    runtime.start();
    runtime.submit("first");
    runtime.submit("exceeds capacity");
    scheduler.runUntil(0, 3);
    pending.complete("late");

    assertThat(dispatched).containsExactly("first");
    assertThat(runtime.status().state()).isEqualTo(State.FAILED);
    assertThat(runtime.status().failure()).isInstanceOf(RejectedExecutionException.class);
    assertThat(runtime.submit("after failure")).isEqualTo(NOT_RUNNING);
    assertThat(scheduler.pendingEvents()).isZero();
  }

  @Test
  void reportsAnExecutorRejectionWhileDeliveringACompletion() {
    var scheduler = new DeterministicScheduler(0, 1);
    var pending = new CompletableFuture<String>();
    var runtime =
        new ProtocolRuntime<String, String, String>(
            task -> scheduler.schedule(0, task),
            (event, emit) -> {
              if (event instanceof ProtocolEvent.Input(var input)) {
                emit.accept(input);
              }
            },
            effect -> pending,
            1,
            1);
    runtime.start();
    runtime.submit("write");
    scheduler.runUntil(0, 2);
    scheduler.schedule(0, () -> {});
    pending.complete("written");

    assertThat(runtime.status().state()).isEqualTo(State.FAILED);
    assertThat(runtime.status().failure()).isInstanceOf(RejectedExecutionException.class);
    assertThat(runtime.status().queuedEvents()).isZero();
    assertThat(runtime.status().outstandingEffects()).isZero();
  }

  private record Persist(String input, long term, long generation) {}
}
