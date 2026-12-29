package org.geoconsensus.client;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

import io.grpc.Status;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.geoconsensus.client.ClientEvent.Outcome;
import org.geoconsensus.client.WorkloadPlan.Arrival;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.common.time.MonotonicClock;
import org.geoconsensus.common.time.TimerScheduler;

/** Owns arrival, timeout and retry state on a single scheduler thread. */
final class RegionalClient {
  private static final long ATTEMPT_TIMEOUT = SECONDS.toNanos(2);
  private static final long LOGICAL_TIMEOUT = SECONDS.toNanos(9);
  static final long MAX_DRAIN = SECONDS.toNanos(10);
  private static final long[] BACKOFF = {100, 200, 400};

  @FunctionalInterface
  interface Send {
    CompletionStage<KvResult> submit(NodeId target, KvCommand command, Duration timeout);
  }

  private final MonotonicClock clock;
  private final TimerScheduler timers;
  private final WorkloadPlan plan;
  private final Send send;
  private final Predicate<NodeId> ready;
  private final Consumer<ClientEvent> history;
  private final int capacity;
  private final int closedLoopConcurrency;
  private final long closedLoopRampNanos;
  private int closedLoopPermits;
  private final long epoch;
  private final long duration;
  private final List<NodeId> proxies;
  private final CompletableFuture<Void> done = new CompletableFuture<>();
  private final Set<Pending> active = new HashSet<>();
  private int nextProxy;
  private boolean allArrivalsDispatched;
  private boolean windowEnded;

  RegionalClient(
      MonotonicClock clock,
      TimerScheduler timers,
      WorkloadPlan plan,
      Send send,
      Predicate<NodeId> ready,
      Consumer<ClientEvent> history,
      int capacity,
      long epoch,
      long duration) {
    this(clock, timers, plan, send, ready, history, capacity, epoch, duration, 0, 0);
  }

  RegionalClient(
      MonotonicClock clock,
      TimerScheduler timers,
      WorkloadPlan plan,
      Send send,
      Predicate<NodeId> ready,
      Consumer<ClientEvent> history,
      int capacity,
      long epoch,
      long duration,
      int closedLoopConcurrency,
      long closedLoopRampNanos) {
    this.clock = clock;
    this.timers = timers;
    this.plan = plan;
    this.send = send;
    this.ready = ready;
    this.history = history;
    this.capacity = capacity;
    this.closedLoopConcurrency = closedLoopConcurrency;
    this.closedLoopRampNanos = closedLoopRampNanos;
    this.epoch = epoch;
    this.duration = duration;
    proxies = plan.proxies();
  }

  CompletionStage<Void> start() {
    schedule(
        0,
        () -> {
          at(
              duration,
              () -> {
                windowEnded = true;
                completeWhenDrained();
              });
          at(
              Math.addExact(duration, MAX_DRAIN),
              () -> {
                if (!allArrivalsDispatched) {
                  throw new IllegalStateException("Arrival scheduler exceeded the drain window");
                }
                done.complete(null);
              });
          if (closedLoopConcurrency == 0) {
            scheduleArrival();
          } else {
            allArrivalsDispatched = true;
            at(
                0,
                () -> {
                  closedLoopPermits = closedLoopRampNanos > 0 ? 1 : closedLoopConcurrency;
                  for (int i = 0; i < closedLoopPermits; i++) {
                    issueClosedLoop();
                  }
                  scheduleNextPermit(0);
                });
          }
        });
    return done.minimalCompletionStage();
  }

  private void scheduleArrival() {
    Arrival next = plan.next();
    if (next == null) {
      allArrivalsDispatched = true;
      completeWhenDrained();
    } else {
      at(
          next.scheduledNanos(),
          () -> {
            dispatch(next);
            scheduleArrival();
          });
    }
  }

  private void scheduleNextPermit(long earliest) {
    if (closedLoopPermits >= closedLoopConcurrency || windowEnded) {
      return;
    }
    long interval = closedLoopRampNanos / (closedLoopConcurrency - 1);
    // Stagger the permit additions by region without changing seeded request draws.
    long stagger =
        Math.min(interval / 2, MILLISECONDS.toNanos(100))
            * (plan.regionIndex() + 1)
            / (plan.regionCount() + 1);
    long next = Math.max(interval * closedLoopPermits - stagger, earliest);
    if (next < duration) {
      at(
          next,
          () -> {
            if (elapsed() < duration) {
              closedLoopPermits++;
              issueClosedLoop();
              // Pace permit additions even when a scheduler callback wakes up late.
              scheduleNextPermit(elapsed() + Math.max(1, interval / 2));
            }
          });
    }
  }

  private void issueClosedLoop() {
    long now = elapsed();
    if (now < duration && active.size() < closedLoopPermits) {
      dispatch(plan.at(now));
    }
  }

  private void release(Pending pending) {
    active.remove(pending);
    if (closedLoopConcurrency > 0 && !windowEnded && elapsed() < duration) {
      schedule(0, this::issueClosedLoop);
    }
  }

  private void dispatch(Arrival arrival) {
    long now = elapsed();
    if (now - arrival.scheduledNanos() >= LOGICAL_TIMEOUT) {
      history.accept(
          new ClientEvent.Operation(
              arrival, now, null, now, 0, Outcome.EXPIRED_BEFORE_SEND, "DEADLINE_EXCEEDED", null));
    } else if (active.size() == capacity) {
      history.accept(
          new ClientEvent.Operation(
              arrival, now, null, now, 0, Outcome.CLIENT_CAPACITY, "CLIENT_CAPACITY", null));
    } else {
      var pending = new Pending(arrival, now, plan.command(arrival));
      active.add(pending);
      pending.deadlineTask = at(pending.deadline, () -> expire(pending));
      attempt(pending, nextReady(null));
    }
  }

  private void attempt(Pending pending, NodeId target) {
    long now = elapsed();
    if (now >= pending.deadline) {
      expire(pending);
      return;
    }
    int number = ++pending.attempts;
    if (number == 1) {
      pending.firstSend = now;
      pending.originalProxy = target;
    }
    pending.inFlight = true;
    history.accept(
        new ClientEvent.Attempt(
            pending.arrival.sequence(), number, target, now, null, "STARTED", false, null));
    long timeout = Math.min(ATTEMPT_TIMEOUT, pending.deadline - now);
    send.submit(target, pending.command, Duration.ofNanos(timeout))
        .whenComplete((reply, error) -> {
          long received = elapsed();
          schedule(0, () -> completed(pending, number, target, now, received, reply, error));
        });
  }

  private void completed(
      Pending pending,
      int number,
      NodeId target,
      long sent,
      long received,
      KvResult reply,
      Throwable error) {
    var status = error == null ? Status.Code.OK : Status.fromThrowable(error).getCode();
    String result = reply instanceof KvResult.Get get ? BenchmarkData.valueId(get.value()) : null;
    boolean late = pending.terminal || received >= pending.deadline;
    history.accept(
        new ClientEvent.Attempt(
            pending.arrival.sequence(),
            number,
            target,
            sent,
            received,
            status.name(),
            late,
            result));
    pending.inFlight = false;
    if (pending.terminal) {
      release(pending);
      completeWhenDrained();
      return;
    }
    if (late) {
      pending.indeterminate = true;
      expire(pending);
      return;
    }
    if (error == null) {
      if (reply == null) {
        throw new IllegalStateException("Successful call has no result");
      }
      finish(pending, received, Outcome.SUCCESS, status.name(), result);
      return;
    }
    pending.indeterminate |=
        switch (status) {
          case ABORTED, RESOURCE_EXHAUSTED, INVALID_ARGUMENT -> false;
          default -> true;
        };
    if (retryable(status) && number <= BACKOFF.length) {
      long retryAt = received + MILLISECONDS.toNanos(BACKOFF[number - 1]);
      if (retryAt < pending.deadline) {
        pending.retryTask =
            at(
                retryAt,
                () -> {
                  NodeId original = pending.originalProxy;
                  attempt(pending, ready.test(original) ? original : nextReady(original));
                });
        return;
      }
    }
    finish(
        pending,
        received,
        pending.indeterminate ? Outcome.INDETERMINATE : Outcome.DEFINITE_FAILURE,
        status.name(),
        null);
  }

  private static boolean retryable(Status.Code code) {
    return switch (code) {
      case ABORTED, RESOURCE_EXHAUSTED, UNAVAILABLE, DEADLINE_EXCEEDED, CANCELLED -> true;
      default -> false;
    };
  }

  private NodeId nextReady(NodeId exclude) {
    NodeId fallback = proxies.get(nextProxy);
    for (int i = 0; i < proxies.size(); i++) {
      int index = (nextProxy + i) % proxies.size();
      NodeId candidate = proxies.get(index);
      if (!candidate.equals(exclude) && ready.test(candidate)) {
        nextProxy = (index + 1) % proxies.size();
        return candidate;
      }
      if (fallback.equals(exclude) && !candidate.equals(exclude)) {
        fallback = candidate;
      }
    }
    // Keep making observable attempts while every local channel is disconnected.
    nextProxy = (nextProxy + 1) % proxies.size();
    return fallback;
  }

  private void expire(Pending pending) {
    if (pending.terminal) {
      return;
    }
    Outcome outcome =
        pending.inFlight || pending.indeterminate
            ? Outcome.INDETERMINATE
            : pending.attempts == 0 ? Outcome.EXPIRED_BEFORE_SEND : Outcome.DEFINITE_FAILURE;
    finish(pending, pending.deadline, outcome, "DEADLINE_EXCEEDED", null);
  }

  private void finish(
      Pending pending, long terminal, Outcome outcome, String status, String output) {
    pending.deadlineTask.cancel();
    if (pending.retryTask != null) {
      pending.retryTask.cancel();
    }
    pending.terminal = true;
    if (!pending.inFlight) {
      release(pending);
    }
    history.accept(
        new ClientEvent.Operation(
            pending.arrival,
            pending.dispatched,
            pending.firstSend,
            terminal,
            pending.attempts,
            outcome,
            status,
            output));
    completeWhenDrained();
  }

  private void completeWhenDrained() {
    if (windowEnded && allArrivalsDispatched && active.isEmpty()) {
      done.complete(null);
    }
  }

  private long elapsed() {
    return clock.nanoTime() - epoch;
  }

  private TimerScheduler.Timer at(long due, Runnable task) {
    return schedule(Math.max(0, due - elapsed()), task);
  }

  private TimerScheduler.Timer schedule(long delay, Runnable task) {
    if (!done.isDone()) {
      try {
        return timers.schedule(
            delay,
            () -> {
              if (!done.isDone()) {
                try {
                  task.run();
                } catch (RuntimeException cause) {
                  done.completeExceptionally(cause);
                }
              }
            });
      } catch (RuntimeException cause) {
        done.completeExceptionally(cause);
      }
    }
    return () -> false;
  }

  private static final class Pending {
    private final Arrival arrival;
    private final long dispatched;
    private final long deadline;
    private final KvCommand command;
    private NodeId originalProxy;
    private Long firstSend;
    private int attempts;
    private boolean inFlight;
    private boolean indeterminate;
    private boolean terminal;
    private TimerScheduler.Timer deadlineTask;
    private TimerScheduler.Timer retryTask;

    Pending(Arrival arrival, long dispatched, KvCommand command) {
      this.arrival = arrival;
      this.dispatched = dispatched;
      this.command = command;
      deadline = Math.addExact(arrival.scheduledNanos(), LOGICAL_TIMEOUT);
    }
  }
}
