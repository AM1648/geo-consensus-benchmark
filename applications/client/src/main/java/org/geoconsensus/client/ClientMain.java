package org.geoconsensus.client;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.geoconsensus.transport.grpc.GrpcKvClient;

/** Runs one asynchronous open-loop workload in the configured region. */
public final class ClientMain {
  private ClientMain() {}

  public static void main(String[] args) throws Exception {
    if (args.length == 1 && args[0].equals("--clock")) {
      try (var input = new BufferedReader(new InputStreamReader(System.in))) {
        while (input.readLine() != null) {
          System.out.println(System.nanoTime());
        }
      }
      return;
    }
    if (args.length != 1) {
      throw new IllegalArgumentException("Usage: client <client-config.yaml>");
    }
    Path config = Path.of(args[0]);
    var settings = ClientSettings.load(config);
    var plan = new WorkloadPlan(settings);
    Files.createDirectories(settings.outputDirectory());
    Path artifacts =
        Files.createDirectory(
            settings
                .outputDirectory()
                .resolve(
                    "region-%d-client-%d".formatted(plan.regionIndex(), settings.incarnation())));
    Files.copy(config, artifacts.resolve("config.yaml"));

    var epochReference = new AtomicLong();
    try (var journal = new ClientJournal(artifacts, settings.journalCapacity());
        var client =
            new GrpcKvClient(
                settings.region(),
                settings.cluster(),
                settings.grpc(),
                metric ->
                    journal.record(
                        new ClientEvent.Traffic(
                            System.nanoTime() - epochReference.get(), metric)));
        var executor =
            new ScheduledThreadPoolExecutor(
                1, Thread.ofPlatform().name("client-workload").factory())) {
      executor.setRemoveOnCancelPolicy(true);
      executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
      plan.proxies().forEach(client::isReady);
      long requestedStart = coordinatedStart(artifacts, settings.startEpochMillis());
      var clock = sampleClock(System::nanoTime, System::currentTimeMillis);
      if (requestedStart != 0 && clock.spanNanos() > MILLISECONDS.toNanos(1)) {
        throw new IllegalStateException("Could not sample the coordinated start clock within 1 ms");
      }
      long wall = clock.wallMillis();
      long start = requestedStart == 0 ? wall : requestedStart;
      if (start < wall) {
        throw new IllegalArgumentException("Configured start epoch has already passed");
      }
      long lead = Math.multiplyExact(start - wall, MILLISECONDS.toNanos(1));
      Math.addExact(lead, Math.addExact(settings.durationNanos(), RegionalClient.MAX_DRAIN));
      long epoch = clock.monotonicNanos() + lead;
      writeMetadata(artifacts, settings, start, clock, epoch);

      epochReference.set(epoch);
      var run =
          new RegionalClient(
              System::nanoTime,
              (delay, callback) -> {
                var timer = executor.schedule(callback, delay, NANOSECONDS);
                return () -> timer.cancel(false);
              },
              plan,
              client::execute,
              client::isReady,
              journal::record,
              settings.maxOutstanding(),
              epoch,
              settings.durationNanos(),
              settings.closedLoopConcurrency(),
              Duration.ofSeconds(settings.closedLoopRampSeconds()).toNanos(),
              settings.retryBackoffMs());
      CompletableFuture.anyOf(run.start().toCompletableFuture(), journal.failure()).get();
    }
    System.out.println("client_complete output=" + artifacts);
  }

  record ClockSample(long beforeNanos, long wallMillis, long afterNanos) {
    long spanNanos() {
      return afterNanos - beforeNanos;
    }

    long monotonicNanos() {
      return beforeNanos + spanNanos() / 2;
    }
  }

  static ClockSample sampleClock(LongSupplier monotonic, LongSupplier wall) {
    var best = new ClockSample(monotonic.getAsLong(), wall.getAsLong(), monotonic.getAsLong());
    for (int i = 1; i < 5; i++) {
      var sample = new ClockSample(monotonic.getAsLong(), wall.getAsLong(), monotonic.getAsLong());
      if (sample.spanNanos() < best.spanNanos()) {
        best = sample;
      }
    }
    return best;
  }

  private static long coordinatedStart(Path artifacts, long configured)
      throws IOException, InterruptedException {
    String gate = System.getenv("BENCH_START_FILE");
    if (gate == null) {
      return configured;
    }
    if (configured != 0) {
      throw new IllegalArgumentException("The coordinated start file supplies the epoch");
    }
    var startPath = Path.of(gate);
    Files.createFile(artifacts.resolve("ready"));
    long limit = System.nanoTime() + java.util.concurrent.TimeUnit.MINUTES.toNanos(2);
    while (Files.notExists(startPath)) {
      if (System.nanoTime() - limit >= 0) {
        throw new IllegalStateException("Timed out waiting for the coordinated start");
      }
      Thread.sleep(25);
    }
    return Long.parseLong(Files.readString(startPath).strip());
  }

  private static void writeMetadata(
      Path artifacts, ClientSettings settings, long start, ClockSample clock, long epoch)
      throws IOException {
    var properties = new Properties();
    properties.setProperty("schemaVersion", "1");
    properties.setProperty("runId", settings.runId());
    properties.setProperty("clientId", settings.clientId().value());
    properties.setProperty("region", settings.region().value());
    properties.setProperty("startEpochMillis", Long.toString(start));
    properties.setProperty("startMonotonicNanos", Long.toString(epoch));
    properties.setProperty("clockSampleEpochMillis", Long.toString(clock.wallMillis()));
    properties.setProperty("clockSampleMonotonicNanos", Long.toString(clock.monotonicNanos()));
    properties.setProperty("clockSampleSpanNanos", Long.toString(clock.spanNanos()));
    properties.setProperty("durationNanos", Long.toString(settings.durationNanos()));
    properties.setProperty("maxOutstanding", Integer.toString(settings.maxOutstanding()));
    try (var output =
        Files.newBufferedWriter(
            artifacts.resolve("run.properties"),
            StandardOpenOption.CREATE_NEW,
            StandardOpenOption.WRITE)) {
      properties.store(output, "Client workload timing and identity");
    }
  }
}
