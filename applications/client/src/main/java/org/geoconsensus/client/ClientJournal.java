package org.geoconsensus.client;

import static java.util.concurrent.TimeUnit.MILLISECONDS;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import org.geoconsensus.common.kv.BenchmarkData;

/** Writes raw client evidence off the scheduler. Overflow invalidates the run. */
final class ClientJournal implements AutoCloseable {
  private final ArrayBlockingQueue<ClientEvent> queue;
  private final CompletableFuture<Void> failure = new CompletableFuture<>();
  private final Thread writer;
  private volatile boolean accepting = true;

  ClientJournal(Path directory, int capacity) {
    queue = new ArrayBlockingQueue<>(capacity);
    writer = Thread.ofPlatform().name("client-journal").start(() -> write(directory));
  }

  synchronized void record(ClientEvent event) {
    if (accepting && !queue.offer(event)) {
      failure.completeExceptionally(new IllegalStateException("Client evidence queue overflow"));
    }
  }

  CompletableFuture<Void> failure() {
    return failure;
  }

  @Override
  public void close() throws InterruptedException {
    synchronized (this) {
      accepting = false;
    }
    writer.join();
    if (failure.isCompletedExceptionally()) {
      failure.join();
    }
  }

  private void write(Path directory) {
    try (var operations = create(directory, "operations.csv");
        var attempts = create(directory, "attempts.csv");
        var traffic = create(directory, "traffic.csv")) {
      operations.write(
          "sequence,operation,key,input_value_id,scheduled_ns,dispatched_ns,scheduler_lag_ns,"
              + "first_send_ns,terminal_ns,attempts,outcome,status,output_value_id,latency_ns\n");
      attempts.write("sequence,attempt,node,sent_ns,completed_ns,status,late,output_value_id\n");
      traffic.write("observed_ns,kind,payload_bytes,framed_bytes\n");
      while (accepting || !queue.isEmpty()) {
        var event = queue.poll(50, MILLISECONDS);
        switch (event) {
          case null -> {}
          case ClientEvent.Operation op -> {
            var a = op.arrival();
            String write = a.writeId() == null ? "" : "write:" + a.writeId();
            Long latency =
                op.outcome() == ClientEvent.Outcome.SUCCESS
                    ? op.terminalNanos() - a.scheduledNanos()
                    : null;
            row(
                operations,
                a.sequence(),
                a.read() ? "GET" : "PUT",
                BenchmarkData.key(a.keyIndex()),
                write,
                a.scheduledNanos(),
                op.dispatchedNanos(),
                op.dispatchedNanos() - a.scheduledNanos(),
                op.firstSendNanos(),
                op.terminalNanos(),
                op.attempts(),
                op.outcome(),
                op.status(),
                op.outputValueId(),
                latency);
          }
          case ClientEvent.Attempt attempt ->
              row(
                  attempts,
                  attempt.sequence(),
                  attempt.number(),
                  attempt.proxy().value(),
                  attempt.sentNanos(),
                  attempt.completedNanos(),
                  attempt.status(),
                  attempt.late(),
                  attempt.outputValueId());
          case ClientEvent.Traffic message ->
              row(
                  traffic,
                  message.observedNanos(),
                  message.metric().kind(),
                  message.metric().payloadBytes(),
                  message.metric().framedBytes());
        }
      }
    } catch (IOException | InterruptedException | RuntimeException cause) {
      failure.completeExceptionally(cause);
    }
  }

  private static BufferedWriter create(Path directory, String name) throws IOException {
    return Files.newBufferedWriter(
        directory.resolve(name), StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
  }

  // Every column is numeric, an enum, or a generated key or value ID without delimiters.
  private static void row(BufferedWriter output, Object... fields) throws IOException {
    output.write(Objects.toString(fields[0], ""));
    for (int i = 1; i < fields.length; i++) {
      output.write(',');
      output.write(Objects.toString(fields[i], ""));
    }
    output.newLine();
  }
}
