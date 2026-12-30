package org.geoconsensus.client;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import io.grpc.Status;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.stream.LongStream;
import org.geoconsensus.client.ClientEvent.Attempt;
import org.geoconsensus.client.ClientEvent.Operation;
import org.geoconsensus.client.ClientEvent.Outcome;
import org.geoconsensus.client.ClientSettings.Distribution;
import org.geoconsensus.client.ClientSettings.Locality;
import org.geoconsensus.client.ClientSettings.Workload;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RegionId;
import org.geoconsensus.common.config.ClusterConfig;
import org.geoconsensus.common.config.NodeConfig;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.common.time.DeterministicScheduler;
import org.geoconsensus.transport.grpc.GrpcLimits;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OpenLoopClientTest {
  private static final RegionId WEST = new RegionId("west");
  private static final RegionId EAST = new RegionId("east");
  private static final RegionId SOUTH = new RegionId("south");
  private static final ClusterConfig CLUSTER =
      new ClusterConfig(List.of(node(7, WEST), node(4, EAST), node(3, WEST), node(1, SOUTH)));

  @Test
  void usesTheClockBracketWithoutASchedulingPause() {
    var monotonic =
        LongStream.of(
                0,
                80_000_000,
                80_000_001,
                80_000_005,
                90_000_000,
                100_000_000,
                101_000_000,
                101_000_008,
                101_000_010,
                101_000_030)
            .iterator();
    var wall = LongStream.of(1, 81, 91, 102, 102).iterator();
    var sample = ClientMain.sampleClock(monotonic::nextLong, wall::nextLong);
    assertThat(sample.wallMillis()).isEqualTo(81);
    assertThat(sample.monotonicNanos()).isEqualTo(80_000_003);
    assertThat(sample.spanNanos()).isEqualTo(4);
  }

  @Test
  void offersTheSameNominalArrivalsWhileAtCapacity() {
    var settings =
        settings(WEST, 0, MILLISECONDS.toNanos(25), Locality.GLOBAL, Distribution.UNIFORM);
    var expected = collect(settings);
    assertThat(expected.size()).isGreaterThan(2);
    var fixture = new Fixture(settings);
    var response = new CompletableFuture<KvResult>();
    var done =
        fixture.start(
            (proxy, command, timeout) -> {
              fixture.scheduler.schedule(
                  MILLISECONDS.toNanos(40), () -> response.complete(success(command)));
              return response;
            },
            node -> true,
            1,
            0);

    fixture.runTo(70);
    assertThat(done).isCompleted();
    var operations = fixture.operations();
    assertThat(operations)
        .hasSize(expected.size())
        .extracting(Operation::arrival)
        .containsExactlyInAnyOrderElementsOf(expected);
    assertThat(operations).filteredOn(op -> op.outcome() == Outcome.SUCCESS).hasSize(1);
    assertThat(operations)
        .filteredOn(op -> op.outcome() == Outcome.CLIENT_CAPACITY)
        .hasSize(expected.size() - 1)
        .allSatisfy(op -> {
          assertThat(op.attempts()).isZero();
          assertThat(op.firstSendNanos()).isNull();
        });
  }

  @Test
  void retriesWithOneIdentityAndMovesOnlyBetweenLocalProxies() {
    var settings = singleArrival();
    var fixture = new Fixture(settings);
    var commands = new ArrayList<KvCommand>();
    var targets = new ArrayList<NodeId>();
    var initial = new WorkloadPlan(settings).proxies().getFirst();
    var done =
        fixture.start(
            (proxy, command, timeout) -> {
              commands.add(command);
              targets.add(proxy);
              return switch (commands.size()) {
                case 1 -> failure(Status.UNAVAILABLE);
                case 2 -> failure(Status.ABORTED);
                case 3 -> failure(Status.RESOURCE_EXHAUSTED);
                default -> CompletableFuture.completedStage(success(command));
              };
            },
            node -> commands.isEmpty() || !node.equals(initial),
            2,
            0);

    fixture.runTo(900);
    assertThat(done).isCompleted();
    assertThat(commands).hasSize(4).containsOnly(commands.getFirst());
    assertThat(targets).hasSize(4).startsWith(initial);
    assertThat(targets.subList(1, 4))
        .doesNotContain(initial)
        .allMatch(id -> id.equals(new NodeId(3)) || id.equals(new NodeId(7)));
    assertThat(fixture.attempts())
        .hasSize(4)
        .extracting(Attempt::sentNanos)
        .containsExactlyElementsOf(
            List.of(0L, 100L, 300L, 700L).stream()
                .map(ms -> MILLISECONDS.toNanos(ms) + collect(settings).getFirst().scheduledNanos())
                .toList());
    assertThat(fixture.operations())
        .singleElement()
        .satisfies(op -> {
          assertThat(op.outcome()).isEqualTo(Outcome.SUCCESS);
          assertThat(op.attempts()).isEqualTo(4);
        });
  }

  @Test
  void diagnosticBackoffsPreserveTheScheduledTraceAndRetryIdentity(@TempDir Path dir)
      throws IOException {
    var config = dir.resolve("client.json");
    var template =
        """
        {"runId":"fixture","region":"west","incarnation":0,"startEpochMillis":0,"durationMs":5000,
         "outputDirectory":".","members":[{"id":7,"region":"west","host":"127.0.0.1","port":18007},
         {"id":4,"region":"east","host":"127.0.0.1","port":18004},{"id":1,"region":"south","host":"127.0.0.1","port":18001}],
         "workload":{"globalRate":59,"seed":21,"distribution":"ZIPF","readPercent":50,"locality":"LOCAL_80",
                     "zipfExponent":0.7,"keys":1000,"rampUpSeconds":2},
         "limits":{"outstanding":1024,"journalRows":4096,"messageBytes":65536}%s}
        """;
    Files.writeString(config, template.formatted(""));
    var expected = collect(ClientSettings.load(config));
    var policies = List.of(List.of(100, 200, 400), List.of(100), List.of(500), List.<Integer>of());
    for (int i = 0; i < policies.size(); i++) {
      var delays = policies.get(i);
      var retry =
          """
          ,"diagnosticRetry":{"policy":"%c","backoffMs":%s,"totalAttempts":%d,
           "attemptTimeoutMs":2000,"logicalDeadlineMs":9000,"jitter":false}
          """
              .formatted('A' + i, delays, delays.size() + 1);
      Files.writeString(config, template.formatted(retry));
      var settings = ClientSettings.load(config);
      var fixture = new Fixture(settings);
      var commands = new ArrayList<KvCommand>();
      var done =
          fixture.start(
              (proxy, command, timeout) -> {
                assertThat(timeout).isEqualTo(Duration.ofSeconds(2));
                commands.add(command);
                return failure(Status.UNAVAILABLE);
              },
              node -> true,
              1024,
              0);
      fixture.runTo(6000);
      assertThat(done).isCompleted();
      assertThat(fixture.operations())
          .extracting(Operation::arrival)
          .containsExactlyElementsOf(expected);
      assertThat(commands.stream().filter(commands.getFirst()::equals).count())
          .isEqualTo(delays.size() + 1);
      var first = fixture.attempts().stream().filter(a -> a.sequence() == 0).toList();
      assertThat(first).hasSize(delays.size() + 1);
      for (int n = 0; n < delays.size(); n++) {
        assertThat(first.get(n + 1).sentNanos() - first.get(n).sentNanos())
            .isEqualTo(MILLISECONDS.toNanos(delays.get(n)));
      }
    }
    Files.writeString(config, Files.readString(config).replace("9000", "8000"));
    assertThatIllegalArgumentException().isThrownBy(() -> ClientSettings.load(config));
  }

  @Test
  void clipsTheLastAttemptToTheHardDeadlineAndRetainsUncertainty() {
    var fixture = new Fixture(singleArrival());
    var timeouts = new ArrayList<Duration>();
    var done =
        fixture.start(
            (proxy, command, timeout) -> {
              timeouts.add(timeout);
              var result = new CompletableFuture<KvResult>();
              fixture.scheduler.schedule(
                  timeout.toNanos(),
                  () ->
                      result.completeExceptionally(Status.DEADLINE_EXCEEDED.asRuntimeException()));
              return result;
            },
            node -> true,
            1,
            -SECONDS.toNanos(1));

    fixture.runTo(10_000);
    assertThat(done).isCompleted();
    assertThat(timeouts)
        .hasSize(4)
        .startsWith(Duration.ofSeconds(2), Duration.ofSeconds(2), Duration.ofSeconds(2));
    assertThat(timeouts.getLast()).isLessThan(Duration.ofSeconds(2)).isGreaterThan(Duration.ZERO);
    assertThat(fixture.operations())
        .singleElement()
        .satisfies(op -> {
          assertThat(op.outcome()).isEqualTo(Outcome.INDETERMINATE);
          assertThat(op.terminalNanos() - op.arrival().scheduledNanos())
              .isEqualTo(SECONDS.toNanos(9));
        });
  }

  @Test
  void recordsALateSuccessWithoutChangingTheLogicalOutcome() {
    var fixture = new Fixture(singleArrival());
    var done =
        fixture.start(
            (proxy, command, timeout) -> {
              var result = new CompletableFuture<KvResult>();
              fixture.scheduler.schedule(
                  MILLISECONDS.toNanos(9050), () -> result.complete(success(command)));
              return result;
            },
            node -> true,
            1,
            0);

    fixture.runTo(9500);
    assertThat(done).isCompleted();
    assertThat(fixture.operations())
        .singleElement()
        .extracting(Operation::outcome)
        .isEqualTo(Outcome.INDETERMINATE);
    assertThat(fixture.attempts())
        .singleElement()
        .satisfies(attempt -> {
          assertThat(attempt.late()).isTrue();
          assertThat(attempt.status()).isEqualTo("OK");
        });
  }

  @Test
  void closedLoopReplacesFinishedOperationsWithoutPoissonArrivals() {
    var settings =
        settings(WEST, 0, MILLISECONDS.toNanos(25), Locality.GLOBAL, Distribution.UNIFORM);
    var fixture = new Fixture(settings);
    var closedLoop =
        new RegionalClient(
            fixture.scheduler,
            fixture.scheduler,
            new WorkloadPlan(settings),
            (proxy, command, timeout) -> {
              var reply = new CompletableFuture<KvResult>();
              fixture.scheduler.schedule(
                  MILLISECONDS.toNanos(5), () -> reply.complete(success(command)));
              return reply;
            },
            node -> true,
            fixture.events::add,
            4,
            0,
            settings.durationNanos(),
            3,
            0,
            settings.retryBackoffMs());
    var finished = closedLoop.start().toCompletableFuture();
    fixture.runTo(26);
    assertThat(finished).isCompleted();
    assertThat(fixture.operations()).hasSize(15).allMatch(op -> op.outcome() == Outcome.SUCCESS);
    assertThat(fixture.attempts())
        .extracting(Attempt::sentNanos)
        .containsExactlyElementsOf(
            java.util.stream.LongStream.of(0, 5, 10, 15, 20)
                .boxed()
                .flatMap(ms -> java.util.stream.Stream.of(ms, ms, ms))
                .map(MILLISECONDS::toNanos)
                .toList());
  }

  @Test
  void closedLoopRampsPermitsWhileCompletionsStillRefillThem() {
    var settings =
        settings(WEST, 0, MILLISECONDS.toNanos(25), Locality.GLOBAL, Distribution.UNIFORM);
    for (int target : List.of(1, 3)) {
      var fixture = new Fixture(settings);
      var replies = new ArrayList<Runnable>();
      var client =
          new RegionalClient(
              fixture.scheduler,
              fixture.scheduler,
              new WorkloadPlan(settings),
              (proxy, command, timeout) -> {
                var reply = new CompletableFuture<KvResult>();
                replies.add(() -> reply.complete(success(command)));
                return reply;
              },
              node -> true,
              fixture.events::add,
              4,
              0,
              settings.durationNanos(),
              target,
              MILLISECONDS.toNanos(20),
              settings.retryBackoffMs());
      var finished = client.start().toCompletableFuture();
      fixture.runTo(0);
      assertThat(replies).hasSize(1);
      fixture.runTo(3);
      replies.getFirst().run();
      fixture.runTo(3);
      assertThat(replies).hasSize(2);
      fixture.runTo(5);
      assertThat(replies).hasSize(2);
      fixture.runTo(14);
      assertThat(replies).hasSize(target == 1 ? 2 : 3);
      fixture.runTo(20);
      assertThat(replies).hasSize(target + 1);
      fixture.runTo(25);
      replies.forEach(Runnable::run);
      fixture.runTo(25);
      assertThat(finished).isCompleted();
      assertThat(fixture.operations())
          .hasSize(target + 1)
          .allMatch(op -> op.outcome() == Outcome.SUCCESS);
      assertThat(fixture.operations())
          .extracting(op -> op.arrival().sequence())
          .containsExactlyElementsOf(
              java.util.stream.LongStream.rangeClosed(0, target).boxed().toList());
      assertThat(fixture.attempts())
          .allMatch(attempt -> attempt.sentNanos() < settings.durationNanos());
    }
  }

  @Test
  void rampsPoissonIntensityWithoutChangingSeededOperationsOrFullRateSpacing() {
    var control = collect(rampSettings(0));
    var ramp = collect(rampSettings(40));
    long halfRamp = SECONDS.toNanos(20);
    long end = SECONDS.toNanos(150);
    assertThat(ramp).hasSizeLessThan(control.size());
    for (int i = 0; i < ramp.size(); i++) {
      var flat = control.get(i);
      var arrival = ramp.get(i);
      long expected =
          flat.scheduledNanos() < halfRamp
              ? (long) StrictMath.sqrt(4.0 * halfRamp * flat.scheduledNanos())
              : flat.scheduledNanos() + halfRamp;
      // The control journal rounds full-rate time down to nanoseconds first.
      assertThat(arrival.scheduledNanos()).isBetween(expected, Math.min(end - 1, expected + 20));
      assertThat(arrival)
          .isEqualTo(
              new WorkloadPlan.Arrival(
                  arrival.scheduledNanos(),
                  flat.sequence(),
                  flat.keyIndex(),
                  flat.read(),
                  flat.payloadSeed(),
                  flat.writeId()));
    }
    assertThat(control.get(ramp.size()).scheduledNanos() + halfRamp).isGreaterThanOrEqualTo(end);
  }

  private static ClientSettings rampSettings(int rampSeconds) {
    return new ClientSettings(
        "fixture",
        WEST,
        0,
        CLUSTER,
        Path.of("."),
        0,
        SECONDS.toNanos(150),
        new Workload(21, 30, 50, Distribution.ZIPF, Locality.LOCAL_80, 1_000, 0.7, rampSeconds),
        8,
        4096,
        new GrpcLimits(8, 65536),
        0,
        0,
        ClientSettings.OFFICIAL_BACKOFF);
  }

  @Test
  void usesReproducibleRegionalPoolsAndDistinctValueIdentities() {
    var west = settings(WEST, 0, SECONDS.toNanos(18), Locality.LOCAL_80, Distribution.ZIPF);
    var westPlan = collect(west);
    assertThat(collect(west)).containsExactlyElementsOf(westPlan);
    long local = westPlan.stream().filter(a -> a.keyIndex() >= 66_667).count();
    assertThat((double) local / westPlan.size()).isBetween(0.75, 0.85);
    var east = settings(EAST, 0, west.durationNanos(), Locality.LOCAL_80, Distribution.ZIPF);
    var restarted = settings(WEST, 1, west.durationNanos(), Locality.LOCAL_80, Distribution.ZIPF);
    var ids = new HashSet<Long>();
    for (var settings : List.of(west, east, restarted)) {
      var plan = new WorkloadPlan(settings);
      for (var arrival : collect(settings)) {
        if (arrival.writeId() != null) {
          assertThat(ids.add(arrival.writeId())).isTrue();
          var command = (KvCommand.Put) plan.command(arrival);
          assertThat(BenchmarkData.valueId(command.value()))
              .isEqualTo("write:" + arrival.writeId());
        }
      }
    }
    assertThat(west.clientId()).isNotEqualTo(restarted.clientId());
  }

  private static List<WorkloadPlan.Arrival> collect(ClientSettings settings) {
    var generator = new WorkloadPlan(settings);
    var arrivals = new ArrayList<WorkloadPlan.Arrival>();
    for (var arrival = generator.next(); arrival != null; arrival = generator.next()) {
      arrivals.add(arrival);
    }
    return arrivals;
  }

  private static ClientSettings singleArrival() {
    var longRun =
        settings(WEST, 0, MILLISECONDS.toNanos(100), Locality.GLOBAL, Distribution.UNIFORM);
    long cutoff = collect(longRun).get(1).scheduledNanos();
    return settings(WEST, 0, cutoff, Locality.GLOBAL, Distribution.UNIFORM);
  }

  private static CompletableFuture<KvResult> failure(Status status) {
    return CompletableFuture.failedFuture(status.asRuntimeException());
  }

  private static KvResult success(KvCommand command) {
    return command instanceof KvCommand.Get
        ? new KvResult.Get(BenchmarkData.initialValue(0))
        : KvResult.Put.OK;
  }

  private static NodeConfig node(int id, RegionId region) {
    return new NodeConfig(
        new NodeId(id),
        region,
        new InetSocketAddress(InetAddress.getLoopbackAddress(), 18000 + id));
  }

  private static ClientSettings settings(
      RegionId region,
      int incarnation,
      long duration,
      Locality locality,
      Distribution distribution) {
    return new ClientSettings(
        "fixture",
        region,
        incarnation,
        CLUSTER,
        Path.of("."),
        0,
        duration,
        new Workload(21, 3000, 50, distribution, locality),
        8,
        4096,
        new GrpcLimits(8, 65536),
        0,
        0,
        ClientSettings.OFFICIAL_BACKOFF);
  }

  private static final class Fixture {
    private final DeterministicScheduler scheduler = new DeterministicScheduler(0, 4096);
    private final List<ClientEvent> events = new ArrayList<>();
    private final ClientSettings settings;

    Fixture(ClientSettings settings) {
      this.settings = settings;
    }

    CompletableFuture<Void> start(
        RegionalClient.Send send,
        java.util.function.Predicate<NodeId> ready,
        int capacity,
        long epoch) {
      return new RegionalClient(
              scheduler,
              scheduler,
              new WorkloadPlan(settings),
              send,
              ready,
              events::add,
              capacity,
              epoch,
              settings.durationNanos(),
              0,
              0,
              settings.retryBackoffMs())
          .start()
          .toCompletableFuture();
    }

    List<Operation> operations() {
      return events.stream()
          .filter(Operation.class::isInstance)
          .map(Operation.class::cast)
          .toList();
    }

    List<Attempt> attempts() {
      return events.stream()
          .filter(Attempt.class::isInstance)
          .map(Attempt.class::cast)
          .filter(a -> Objects.nonNull(a.completedNanos()))
          .toList();
    }

    void runTo(long millis) {
      assertThat(scheduler.runUntil(MILLISECONDS.toNanos(millis), 20_000).reachedDeadline())
          .isTrue();
    }
  }
}
