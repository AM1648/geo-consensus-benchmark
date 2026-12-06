package org.geoconsensus.storage;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import org.geoconsensus.common.runtime.ProtocolEvent;
import org.geoconsensus.common.runtime.ProtocolRuntime;
import org.geoconsensus.common.time.DeterministicScheduler;
import org.junit.jupiter.api.Test;

class SimulatedDiskTest {
  @Test
  void crashesBetweenAppendAndSyncAndRecoversOnlyDurableRecords() {
    var scheduler = new DeterministicScheduler(0, 12);
    var disk = new SimulatedDisk<String>(scheduler, 2, 2, 3);
    var store = disk.open();
    List<String> completions = new ArrayList<>();
    var runtime = startRuntime(scheduler, store, completions);
    runtime.submit("durable");
    scheduler.runUntil(5, 12);
    assertThat(completions).containsExactly("durable");

    runtime.submit("unsynced");
    runtime.submit("queued");
    var crash = new IOException("node crash");
    scheduler.schedule(
        3,
        () -> {
          runtime.abort(crash);
          disk.crash();
        });
    scheduler.runUntil(15, 12);

    assertThat(completions).containsExactly("durable");
    assertThat(runtime.status().state()).isEqualTo(ProtocolRuntime.State.FAILED);
    assertThat(runtime.status().failure()).isSameAs(crash);
    assertDiskFailure(store.appendAndSync("stale handle"));
    var recovered = disk.open();
    assertThat(recovered.replay().toCompletableFuture()).isCompletedWithValue(List.of("durable"));

    var next = recovered.appendAndSync("after restart");
    scheduler.runUntil(17, 12);
    assertThat(next.toCompletableFuture()).isNotDone();
    assertThat(recovered.replay().toCompletableFuture()).isCompletedWithValue(List.of("durable"));
    scheduler.runUntil(20, 12);
    assertThat(next.toCompletableFuture()).isCompletedWithValue(null);
    assertThat(recovered.replay().toCompletableFuture())
        .isCompletedWithValue(List.of("durable", "after restart"));
  }

  @Test
  void preservesASyncedRecordEvenWhenCrashPrecedesItsDeliveryToTheProtocol() {
    var scheduler = new DeterministicScheduler(0, 8);
    var disk = new SimulatedDisk<String>(scheduler, 1, 2, 3);
    List<String> completions = new ArrayList<>();
    var runtime = startRuntime(scheduler, disk.open(), completions);
    runtime.submit("synced");
    scheduler.runUntil(2, 8);
    scheduler.schedule(
        3,
        () -> {
          runtime.abort(new IOException("node crash"));
          disk.crash();
        });
    scheduler.runUntil(5, 8);

    assertThat(completions).isEmpty();
    assertThat(disk.open().replay().toCompletableFuture()).isCompletedWithValue(List.of("synced"));
  }

  @Test
  void rejectsOverloadAndFailsClosedOnSyncFailure() {
    var scheduler = new DeterministicScheduler(0, 8);
    var disk = new SimulatedDisk<String>(scheduler, 2, 1, 1);
    var store = disk.open();
    var durable = store.appendAndSync("durable");
    scheduler.runUntil(2, 8);
    assertThat(durable.toCompletableFuture()).isCompletedWithValue(null);

    var writes = List.of(store.appendAndSync("first"), store.appendAndSync("queued"));
    var overloaded = store.appendAndSync("excess");
    assertThatThrownBy(() -> overloaded.toCompletableFuture().get(0, NANOSECONDS))
        .hasCauseInstanceOf(RejectedExecutionException.class);
    scheduler.schedule(1, disk::failNextSync);
    scheduler.runUntil(8, 8);

    writes.forEach(SimulatedDiskTest::assertDiskFailure);
    assertDiskFailure(store.appendAndSync("following failure"));
    disk.crash();
    assertThat(disk.open().replay().toCompletableFuture()).isCompletedWithValue(List.of("durable"));
  }

  private static ProtocolRuntime<String, String, Void> startRuntime(
      DeterministicScheduler scheduler, DurableStore<String> store, List<String> completions) {
    var runtime =
        new ProtocolRuntime<String, String, Void>(
            task -> scheduler.schedule(0, task),
            (event, emit) -> {
              if (event instanceof ProtocolEvent.Input(var record)) {
                emit.accept(record);
              } else if (event
                      instanceof ProtocolEvent.EffectCompleted(var effect, var result, var failure)
                  && failure == null) {
                completions.add(effect);
              }
            },
            store::appendAndSync,
            2,
            2);
    runtime.start();
    return runtime;
  }

  private static void assertDiskFailure(CompletionStage<Void> result) {
    assertThatThrownBy(() -> result.toCompletableFuture().get(0, NANOSECONDS))
        .hasCauseInstanceOf(IOException.class);
  }
}
