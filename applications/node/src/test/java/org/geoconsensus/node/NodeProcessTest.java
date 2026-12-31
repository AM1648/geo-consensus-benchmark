package org.geoconsensus.node;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.grpc.Status;
import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RegionId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.config.ClusterConfig;
import org.geoconsensus.common.config.NodeConfig;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.paxos.PaxosPeerTransport;
import org.geoconsensus.raft.RaftPeerTransport;
import org.geoconsensus.raft.RaftWal;
import org.geoconsensus.storage.FileWal;
import org.geoconsensus.storage.WalRecord;
import org.geoconsensus.transport.grpc.GrpcKvClient;
import org.geoconsensus.transport.grpc.GrpcLimits;
import org.geoconsensus.transport.grpc.RegisterPeerTransport;
import org.geoconsensus.wpaxos.PhaseOnePolicy;
import org.geoconsensus.wpaxos.PhaseTwoStrategy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class NodeProcessTest {
  private static final String KEY = BenchmarkData.key(0);
  private static final RegionId REGION = new RegionId("loopback");
  private static final Duration RPC_TIMEOUT = Duration.ofSeconds(2);

  @TempDir Path directory;

  @Test
  void wpaxosReplicationDefaultsAndValidatesEffectiveTiming() throws IOException {
    var path = directory.resolve("wpaxos.yaml");
    String config =
        """
        nodeId: 0
        dataDirectory: data
        seed: 101
        protocol: wpaxos
        walMode: GROUP_COMMIT
        timingMs: {heartbeat: 237, electionMin: 2365, electionMax: 4257, peerTimeout: 1046}
        limits: {intake: 48, calls: 128, messageBytes: 65536}
        members:
          - {id: 0, region: a, host: 127.0.0.1, port: 11001}
          - {id: 1, region: b, host: 127.0.0.1, port: 11002}
          - {id: 2, region: c, host: 127.0.0.1, port: 11003}
        wpaxos:
          keys: 1000
          seed: 101
          nearby: {a: [b, c], b: [a, c], c: [b, a]}
        """;
    Files.writeString(path, config);
    assertThat(NodeSettings.load(path).wpaxos().strategy())
        .isEqualTo(PhaseTwoStrategy.EARLY_FALLBACK);
    assertThat(NodeSettings.load(path).wpaxos().phaseOnePolicy())
        .isEqualTo(PhaseOnePolicy.EXISTING);
    var early =
        config
            + "  phaseTwo: {strategy: EARLY_FALLBACK, fallbackMs: 711}\n"
            + "  phaseOne: {policy: EARLY_EXPANSION, expansionMs: 711}\n";
    Files.writeString(path, early);
    assertThat(NodeSettings.load(path).wpaxos().phaseOnePolicy())
        .isEqualTo(PhaseOnePolicy.EARLY_EXPANSION);
    Files.writeString(path, early.replace("expansionMs: 711", "expansionMs: 4257"));
    assertThatThrownBy(() -> NodeSettings.load(path)).isInstanceOf(IllegalArgumentException.class);
    for (var strategy : PhaseTwoStrategy.values()) {
      long delay = strategy.fallbackNanos(237_000_000L, 2365_000_000L) / 1_000_000;
      Files.writeString(
          path, config + "  phaseTwo: {strategy: " + strategy + ", fallbackMs: " + delay + "}\n");
      assertThat(NodeSettings.load(path).wpaxos().strategy()).isEqualTo(strategy);
    }
    Files.writeString(path, config + "  phaseTwo: {strategy: EARLY_FALLBACK, fallbackMs: 2365}\n");
    assertThatThrownBy(() -> NodeSettings.load(path)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void wpaxosFallbackPreservesUnknownForwardOutcomes() {
    for (var status : List.of(Status.DEADLINE_EXCEEDED, Status.UNAVAILABLE)) {
      var forward = new CompletionException(status.asRuntimeException());
      for (var rejection :
          List.of(
              Status.ABORTED.asRuntimeException(),
              Status.RESOURCE_EXHAUSTED.asException(),
              new RejectedExecutionException())) {
        var result =
            NodeMain.wpaxosFallback(
                forward,
                () ->
                    CompletableFuture.failedStage(
                        new CompletionException(new ExecutionException(rejection))));
        assertThat(
                Status.fromThrowable(result.toCompletableFuture().handle((v, e) -> e).join())
                    .getCode())
            .isEqualTo(Status.Code.UNAVAILABLE);
      }
      var invalid =
          NodeMain.wpaxosFallback(
              forward,
              () -> {
                throw new IllegalArgumentException();
              });
      assertThat(
              Status.fromThrowable(invalid.toCompletableFuture().handle((v, e) -> e).join())
                  .getCode())
          .isEqualTo(Status.Code.INTERNAL);
      var success =
          NodeMain.wpaxosFallback(forward, () -> CompletableFuture.completedStage(KvResult.Put.OK));
      assertThat(success.toCompletableFuture().join()).isEqualTo(KvResult.Put.OK);
    }
  }

  @Test
  void wpaxosDefiniteForwardRejectionRetainsLocalOutcome() {
    var rejection = new RejectedExecutionException();
    var result =
        NodeMain.wpaxosFallback(
            Status.ABORTED.asRuntimeException(),
            () -> CompletableFuture.failedStage(new ExecutionException(rejection)));
    assertThatThrownBy(() -> result.toCompletableFuture().join()).hasCause(rejection);
    var exhausted = Status.RESOURCE_EXHAUSTED.asRuntimeException();
    var noFallback =
        NodeMain.wpaxosFallback(
            exhausted,
            () -> {
              throw new AssertionError();
            });
    assertThatThrownBy(() -> noFallback.toCompletableFuture().join()).hasCause(exhausted);
  }

  @ParameterizedTest
  @ValueSource(strings = {"multipaxos", "flexible-multipaxos"})
  void paxosServesThroughFailoverAndRestoresAReplicaSnapshot(String protocol) throws Exception {
    try (var cluster = new Cluster(directory, 3, protocol)) {
      cluster.startAll();
      var firstLeader = cluster.leader();
      var initial = new KvCommand.Put(cluster.request(), KEY, BenchmarkData.writeValue(1));
      var follower =
          cluster.members.stream()
              .map(NodeConfig::id)
              .filter(node -> !node.equals(firstLeader))
              .findFirst()
              .orElseThrow();
      assertThat(cluster.awaitProxy(follower, initial)).isEqualTo(KvResult.Put.OK);
      var get = cluster.read();
      var original = cluster.awaitProxy(follower, get);
      cluster.stop(firstLeader, true);

      var nextLeader = cluster.leader();
      assertThat(nextLeader).isNotEqualTo(firstLeader);
      assertThat(
              cluster.awaitProxy(
                  nextLeader,
                  new KvCommand.Put(cluster.request(), KEY, BenchmarkData.writeValue(2))))
          .isEqualTo(KvResult.Put.OK);
      cluster.start(firstLeader, true);
      assertThat(cluster.awaitProxy(firstLeader, get)).isEqualTo(original);
      assertThat(cluster.awaitProxy(firstLeader, cluster.read()))
          .isEqualTo(new KvResult.Get(BenchmarkData.writeValue(2)));
      cluster.stop(firstLeader, false);
      assertThat(cluster.data(firstLeader).resolve("paxos.snapshot")).exists();

      cluster.start(firstLeader);
      assertThat(cluster.awaitProxy(firstLeader, get)).isEqualTo(original);
      assertThat(cluster.awaitProxy(firstLeader, cluster.read()))
          .isEqualTo(new KvResult.Get(BenchmarkData.writeValue(2)));
    }
  }

  @Test
  void geographicTransferUsesTheRealWalAndKeepsTheOriginalRequestResult() throws Exception {
    try (var cluster = new Cluster(directory, 3)) {
      var first = new NodeId(0);
      var preferred = new NodeId(2);
      cluster.geoActivation = directory.resolve("start-epoch-ms");
      cluster.startAll();
      assertThat(cluster.leader()).isEqualTo(first);
      var write = new KvCommand.Put(cluster.request(), KEY, BenchmarkData.writeValue(1));
      var original = await(cluster.direct(first, write));
      Files.createFile(cluster.geoActivation);
      long limit = System.nanoTime() + SECONDS.toNanos(10);
      while (System.nanoTime() < limit
          && !Files.readString(cluster.log(preferred)).contains("leader=\"2\"")) {
        Thread.sleep(25);
      }
      assertThat(cluster.leader()).isEqualTo(preferred);
      assertThat(Files.readString(cluster.log(first)))
          .contains("raft_transfer", "event=\"triggered\"");
      await(
          cluster.direct(
              preferred, new KvCommand.Put(cluster.request(), KEY, BenchmarkData.writeValue(2))));
      assertThat(await(cluster.direct(preferred, write))).isEqualTo(original);
      cluster.stop(first, true);
      cluster.start(first);
      assertThat(cluster.awaitProxy(first, cluster.read()))
          .isEqualTo(new KvResult.Get(BenchmarkData.writeValue(2)));
    }
  }

  @Test
  void servesConcurrentCommandsThroughARealRaftQuorum() throws Exception {
    try (var cluster = new Cluster(directory, 3)) {
      cluster.startAll();
      cluster.awaitInitialRaftReadiness();
      NodeId leader = cluster.leader();
      List<CompletionStage<KvResult>> writes =
          IntStream.rangeClosed(1, 16)
              .mapToObj(index ->
                  cluster.execute(
                      leader,
                      new KvCommand.Put(
                          cluster.request(),
                          BenchmarkData.key(index),
                          BenchmarkData.writeValue(index))))
              .toList();
      for (var write : writes) {
        assertThat(await(write)).isEqualTo(KvResult.Put.OK);
      }
      for (int index = 1; index <= writes.size(); index++) {
        assertThat(
                await(
                    cluster.execute(
                        leader, new KvCommand.Get(cluster.request(), BenchmarkData.key(index)))))
            .isEqualTo(new KvResult.Get(BenchmarkData.writeValue(index)));
      }
      var follower =
          cluster.members.stream()
              .map(NodeConfig::id)
              .filter(id -> !id.equals(leader))
              .findFirst()
              .orElseThrow();
      var put = new KvCommand.Put(cluster.request(), KEY, BenchmarkData.writeValue(17));
      assertThatThrownBy(() -> await(cluster.direct(follower, put)))
          .satisfies(cause ->
              assertThat(Status.fromThrowable(cause).getCode()).isEqualTo(Status.Code.ABORTED));
      assertThat(cluster.awaitProxy(follower, put)).isEqualTo(KvResult.Put.OK);
      assertThat(await(cluster.execute(follower, cluster.read())))
          .isEqualTo(new KvResult.Get(put.value()));
    }
  }

  @Test
  void publishesASnapshotOnShutdownAndRebuildsLaterStateFromTheWal() throws Exception {
    try (var cluster = new Cluster(directory, 1)) {
      var id = new NodeId(0);
      var read = cluster.read();
      cluster.start(id, true);
      assertThat(cluster.leader()).isEqualTo(id);
      assertThat(
              await(
                  cluster.execute(
                      id, new KvCommand.Put(cluster.request(), KEY, BenchmarkData.writeValue(1)))))
          .isEqualTo(KvResult.Put.OK);
      assertThat(await(cluster.execute(id, read)))
          .isEqualTo(new KvResult.Get(BenchmarkData.writeValue(1)));

      cluster.stop(id, false);
      assertThat(cluster.data(id).resolve("raft.snapshot")).exists();
      assertThat(Files.readString(cluster.log(id))).contains("raft_snapshot_published");

      cluster.start(id);
      assertThat(cluster.leader()).isEqualTo(id);
      assertThat(
              await(
                  cluster.execute(
                      id, new KvCommand.Put(cluster.request(), KEY, BenchmarkData.writeValue(2)))))
          .isEqualTo(KvResult.Put.OK);
      cluster.stop(id, true);

      cluster.start(id);
      assertThat(cluster.leader()).isEqualTo(id);
      assertThat(await(cluster.execute(id, read)))
          .isEqualTo(new KvResult.Get(BenchmarkData.writeValue(1)));
      assertThat(await(cluster.execute(id, cluster.read())))
          .isEqualTo(new KvResult.Get(BenchmarkData.writeValue(2)));
    }
  }

  @Test
  void failsOverAndRepairsAReplicaRestoredFromAnOlderSnapshot() throws Exception {
    try (var cluster = new Cluster(directory, 3)) {
      for (var member : cluster.members) {
        cluster.start(member.id(), true);
      }
      var originalLeader = cluster.leader();
      var cached = cluster.read();
      assertThat(
              await(
                  cluster.execute(
                      originalLeader,
                      new KvCommand.Put(cluster.request(), KEY, BenchmarkData.writeValue(1)))))
          .isEqualTo(KvResult.Put.OK);
      assertThat(await(cluster.execute(originalLeader, cached)))
          .isEqualTo(new KvResult.Get(BenchmarkData.writeValue(1)));
      cluster.stop(originalLeader, false);
      assertThat(cluster.data(originalLeader).resolve("raft.snapshot")).exists();

      var replacement = cluster.leader();
      assertThat(replacement).isNotEqualTo(originalLeader);
      var later = new KvCommand.Put(cluster.request(), KEY, BenchmarkData.writeValue(2));
      assertThat(await(cluster.execute(replacement, later))).isEqualTo(KvResult.Put.OK);
      cluster.stop(replacement, true);
      var survivor =
          cluster.members.stream()
              .map(NodeConfig::id)
              .filter(id -> !id.equals(originalLeader) && !id.equals(replacement))
              .findFirst()
              .orElseThrow();
      var minorityWrite = new KvCommand.Put(cluster.request(), KEY, BenchmarkData.writeValue(3));
      assertThatThrownBy(() -> await(cluster.execute(survivor, minorityWrite)))
          .satisfies(cause ->
              assertThat(Status.fromThrowable(cause).getCode())
                  .isIn(
                      Status.Code.ABORTED, Status.Code.UNAVAILABLE, Status.Code.DEADLINE_EXCEEDED));

      cluster.start(originalLeader);
      var recoveredLeader = cluster.leader();
      assertThat(recoveredLeader).isEqualTo(survivor);
      assertThat(cluster.awaitProxy(originalLeader, cached))
          .isEqualTo(new KvResult.Get(BenchmarkData.writeValue(1)));
      assertThat(await(cluster.execute(recoveredLeader, cluster.read())))
          .isEqualTo(new KvResult.Get(BenchmarkData.writeValue(2)));

      // The recovered operation needed both live voters. Inspect the stale replica's own WAL.
      cluster.stop(originalLeader, true);
      try (var file =
          FileWal.open(
              cluster.data(originalLeader).resolve("raft.wal"),
              FileWal.Mode.STRICT,
              4,
              ignored -> {})) {
        assertThat(await(new RaftWal(file).replay()))
            .anySatisfy(record -> {
              assertThat(record.entry()).isNotNull();
              assertThat(record.entry().command()).isEqualTo(later);
            });
      }
      cluster.start(originalLeader);
      cluster.start(replacement);
      assertThat(await(cluster.execute(cluster.leader(), cluster.read())))
          .isEqualTo(new KvResult.Get(BenchmarkData.writeValue(2)));
    }
  }

  @ParameterizedTest
  @EnumSource(WalCrashWindow.Phase.class)
  void processCrashAroundSyncPreservesTheRightWalPrefix(WalCrashWindow.Phase phase)
      throws Exception {
    try (var cluster = new Cluster(directory, 1)) {
      var id = new NodeId(0);
      var data = Files.createDirectories(cluster.data(id));
      var log = cluster.log(id);
      var testClasses =
          Path.of(WalCrashWindow.class.getProtectionDomain().getCodeSource().getLocation().toURI());
      var child =
          new ProcessBuilder(
                  Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                  "-XX:ActiveProcessorCount=2",
                  "-cp",
                  testClasses
                      + File.pathSeparator
                      + Path.of(System.getProperty("node.libDir"), "*"),
                  WalCrashWindow.class.getName(),
                  data.resolve("raft.wal").toString(),
                  phase.name())
              .redirectErrorStream(true)
              .redirectOutput(log.toFile())
              .start();
      cluster.processes[id.value()] = child;
      long deadline = System.nanoTime() + SECONDS.toNanos(10);
      while (child.isAlive()
          && System.nanoTime() < deadline
          && !Files.readString(log).contains("crash_window " + phase)) {
        Thread.sleep(25);
      }
      assertThat(Files.readString(log))
          .contains("crash_window " + phase)
          .doesNotContain("unexpected_proposal_completion");
      cluster.stop(id, true);

      boolean mustSurvive = phase == WalCrashWindow.Phase.AFTER_SYNC;
      try (var file =
          FileWal.open(data.resolve("raft.wal"), FileWal.Mode.STRICT, 4, ignored -> {})) {
        assertThat(
                await(new RaftWal(file).replay()).stream()
                    .anyMatch(record ->
                        record.entry() != null
                            && WalCrashWindow.COMMAND.equals(record.entry().command())))
            .isEqualTo(mustSurvive);
      }
      cluster.start(id);
      assertThat(cluster.leader()).isEqualTo(id);
      var expected = mustSurvive ? WalCrashWindow.COMMAND.value() : BenchmarkData.initialValue(0);
      assertThat(await(cluster.execute(id, cluster.read()))).isEqualTo(new KvResult.Get(expected));
    }
  }

  @Test
  void samplesScheduledBoundariesAndLabelsTheRestartedIncarnation() throws Exception {
    try (var cluster = new Cluster(directory, 1)) {
      var id = new NodeId(0);
      cluster.counterSchedule = directory.resolve("counter-schedule");
      cluster.start(id);
      assertThat(cluster.leader()).isEqualTo(id);

      long first = System.nanoTime() + SECONDS.toNanos(2);
      long second = first + 200_000_000;
      var schedule =
          Files.writeString(directory.resolve("schedule.tmp"), first + "\n" + second + "\n");
      Files.move(schedule, cluster.counterSchedule, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
      var mono = java.util.regex.Pattern.compile("mono=\"(\\d+)\"");
      var incarnation = java.util.regex.Pattern.compile("counterStartMono=\"(\\d+)\"");
      long limit = second + SECONDS.toNanos(4);
      while (System.nanoTime() < limit
          && mono.matcher(Files.readString(cluster.log(id)))
                  .results()
                  .mapToLong(match -> Long.parseLong(match.group(1)))
                  .filter(sample -> first <= sample && sample <= second + 350_000_000)
                  .count()
              < 2) {
        Thread.sleep(25);
      }
      String before = Files.readString(cluster.log(id));
      assertThat(
              mono.matcher(before)
                  .results()
                  .mapToLong(match -> Long.parseLong(match.group(1)))
                  .filter(sample -> first <= sample && sample <= second + 350_000_000)
                  .count())
          .isGreaterThanOrEqualTo(2);
      var previous =
          incarnation
              .matcher(before)
              .results()
              .map(match -> match.group(1))
              .findFirst()
              .orElseThrow();

      cluster.stop(id, true);
      cluster.start(id);
      assertThat(cluster.leader()).isEqualTo(id);
      long restartLimit = System.nanoTime() + SECONDS.toNanos(4);
      while (System.nanoTime() < restartLimit
          && incarnation
              .matcher(Files.readString(cluster.log(id)))
              .results()
              .noneMatch(match -> !previous.equals(match.group(1)))) {
        Thread.sleep(25);
      }
      assertThat(
              incarnation
                  .matcher(Files.readString(cluster.log(id)))
                  .results()
                  .map(match -> match.group(1))
                  .distinct()
                  .count())
          .isEqualTo(2);
    }
  }

  @Test
  void invalidRaftWalPreventsProcessReadiness() throws Exception {
    try (var cluster = new Cluster(directory, 1)) {
      var id = new NodeId(0);
      var data = Files.createDirectories(cluster.data(id));
      try (var wal =
          FileWal.open(data.resolve("raft.wal"), FileWal.Mode.STRICT, 4, ignored -> {})) {
        await(wal.appendAndSync(new WalRecord(1, new byte[] {99})));
      }
      var node = cluster.start(id);
      assertThat(node.waitFor(10, SECONDS)).isTrue();
      assertThat(node.exitValue()).isNotZero();
      assertThat(Files.readString(cluster.log(id)))
          .contains("Unsupported Raft WAL record")
          .doesNotContain("raft_ready");
    }
  }

  private static <T> T await(CompletionStage<T> stage) throws Exception {
    return stage.toCompletableFuture().get(6, SECONDS);
  }

  private static final class Cluster implements AutoCloseable {
    private final Path directory;
    private final List<NodeConfig> members;
    private final Process[] processes;
    private final GrpcKvClient client;
    private final List<RegisterPeerTransport<?>> probes;
    private final String protocol;
    private final AtomicLong sequence = new AtomicLong();
    private Path counterSchedule;
    private Path geoActivation;

    Cluster(Path directory, int size) throws IOException {
      this(directory, size, "raft");
    }

    Cluster(Path directory, int size, String protocol) throws IOException {
      this.directory = directory;
      this.protocol = protocol;
      var sockets = new ArrayList<ServerSocket>();
      var addresses = new ArrayList<NodeConfig>();
      try {
        for (int i = 0; i < size; i++) {
          var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
          sockets.add(socket);
          addresses.add(
              new NodeConfig(
                  new NodeId(i),
                  REGION,
                  new InetSocketAddress(socket.getInetAddress(), socket.getLocalPort())));
        }
      } finally {
        for (var socket : sockets) {
          socket.close();
        }
      }
      members = List.copyOf(addresses);
      processes = new Process[size];
      var config = new ClusterConfig(members);
      var limits = new GrpcLimits(64, 65536);
      client = new GrpcKvClient(REGION, config, limits, ignored -> {});
      probes =
          members.stream()
              .limit(2)
              .<RegisterPeerTransport<?>>map(source ->
                  protocol.equals("raft")
                      ? new RaftPeerTransport(
                          source.id(),
                          config,
                          (from, message) -> {},
                          RPC_TIMEOUT,
                          limits,
                          ignored -> {})
                      : new PaxosPeerTransport(
                          source.id(),
                          config,
                          (from, message) -> {},
                          RPC_TIMEOUT,
                          limits,
                          ignored -> {}))
              .toList();
    }

    void startAll() throws IOException {
      for (NodeConfig member : members) {
        start(member.id());
      }
    }

    void awaitInitialRaftReadiness() throws IOException, InterruptedException {
      long deadline = System.nanoTime() + SECONDS.toNanos(16);
      for (NodeConfig member : members) {
        NodeId id = member.id();
        String output = Files.readString(log(id));
        while (!output.contains(" INFO  raft_ready ")
            && processes[id.value()].isAlive()
            && System.nanoTime() < deadline) {
          Thread.sleep(25);
          output = Files.readString(log(id));
        }
        assertThat(output).as("Raft node %s startup log", id).contains(" INFO  raft_ready ");
      }
    }

    Path data(NodeId id) {
      return directory.resolve("data-" + id.value());
    }

    Path log(NodeId id) {
      return directory.resolve("node-" + id.value() + ".log");
    }

    Process start(NodeId id) throws IOException {
      return start(id, false);
    }

    Process start(NodeId id, boolean snapshot) throws IOException {
      Path config = directory.resolve("node-" + id.value() + ".yaml");
      var yaml =
          new StringBuilder(
              """
              nodeId: %d
              dataDirectory: data-%d
              seed: %d
              walMode: %s
              timingMs: {heartbeat: 30, electionMin: 400, electionMax: 800, peerTimeout: 250}
              limits: {intake: 48, calls: 64, messageBytes: 65536}
              members:
              """
                  .formatted(
                      id.value(),
                      id.value(),
                      id.value() + 202,
                      id.value() == 0 ? "STRICT" : "GROUP_COMMIT"));
      if (geoActivation != null) {
        yaml.insert(0, "geoScoresMs: {'0': 20.0, '1': 10.0, '2': 5.0}\n");
        if (id.value() != 0) {
          int timing = yaml.indexOf("timingMs: {") + "timingMs: {".length();
          yaml.insert(timing, "initialElection: 10000, ");
        }
      }
      if (!protocol.equals("raft")) {
        yaml.insert(0, "protocol: " + protocol + "\n");
        if (protocol.equals("flexible-multipaxos")) {
          yaml.insert(0, "simulationQuorums: {phaseOne: 2, phaseTwo: 2}\n");
        }
      }
      for (NodeConfig member : members) {
        yaml.append(
            "  - {id: %d, region: loopback, host: '%s', port: %d}%n"
                .formatted(
                    member.id().value(),
                    member.peerAddress().getAddress().getHostAddress(),
                    member.peerAddress().getPort()));
      }
      Files.writeString(config, yaml);
      var command =
          new ArrayList<>(
              List.of(
                  Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                  "-Xmx384m",
                  "-XX:ActiveProcessorCount=2",
                  "-cp",
                  Path.of(System.getProperty("node.libDir"), "*").toString(),
                  NodeMain.class.getName(),
                  config.toString()));
      if (snapshot) {
        command.add("--snapshot-on-shutdown");
      }
      var builder = new ProcessBuilder(command);
      if (counterSchedule != null) {
        builder.environment().put("BENCH_PROGRESS", "1");
        builder.environment().put("BENCH_COUNTER_SCHEDULE", counterSchedule.toString());
      }
      if (geoActivation != null) {
        builder.environment().put("BENCH_PROGRESS", "1");
        builder.environment().put("BENCH_START_FILE", geoActivation.toString());
      }
      Process process =
          builder
              .redirectErrorStream(true)
              .redirectOutput(ProcessBuilder.Redirect.appendTo(log(id).toFile()))
              .start();
      processes[id.value()] = process;
      return process;
    }

    void stop(NodeId id, boolean force) throws InterruptedException {
      var process = processes[id.value()];
      if (force) {
        process.destroyForcibly();
      } else {
        process.destroy();
      }
      assertThat(process.waitFor(10, SECONDS)).isTrue();
    }

    RequestId request() {
      return new RequestId(new ClientId("loopback-test"), sequence.getAndIncrement());
    }

    KvCommand.Get read() {
      return new KvCommand.Get(request(), KEY);
    }

    CompletionStage<KvResult> execute(NodeId node, KvCommand command) {
      return client.execute(node, command, RPC_TIMEOUT);
    }

    CompletionStage<KvResult> direct(NodeId target, KvCommand command) {
      if (members.size() == 1) {
        return execute(target, command);
      }
      // The internal RPC can only propose locally, allowing these tests to identify the leader.
      return probes
          .get(target.equals(members.getFirst().id()) ? 1 : 0)
          .forward(target, command, RPC_TIMEOUT);
    }

    KvResult awaitProxy(NodeId target, KvCommand command) throws Exception {
      long limit = System.nanoTime() + SECONDS.toNanos(10);
      while (true) {
        try {
          return await(execute(target, command));
        } catch (ExecutionException unavailable) {
          if (!retryable(unavailable) || System.nanoTime() >= limit) {
            throw unavailable;
          }
          Thread.sleep(25);
        }
      }
    }

    private static boolean retryable(ExecutionException unavailable) {
      return switch (Status.fromThrowable(unavailable).getCode()) {
        case ABORTED, UNAVAILABLE, DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED -> true;
        default -> false;
      };
    }

    NodeId leader() throws Exception {
      long limit = System.nanoTime() + SECONDS.toNanos(16);
      while (System.nanoTime() < limit) {
        for (NodeConfig member : members) {
          var process = processes[member.id().value()];
          if (process == null || !process.isAlive()) {
            continue;
          }
          try {
            await(direct(member.id(), read()));
            return member.id();
          } catch (ExecutionException unavailable) {
            if (!retryable(unavailable)) {
              throw unavailable;
            }
          }
        }
        Thread.sleep(25);
      }
      var diagnostic = new StringBuilder("No available Raft leader");
      for (var member : members) {
        var path = log(member.id());
        if (Files.exists(path)) {
          diagnostic.append(System.lineSeparator()).append(Files.readString(path));
        }
      }
      throw new AssertionError(diagnostic);
    }

    @Override
    public void close() throws InterruptedException {
      client.close();
      probes.forEach(RegisterPeerTransport::close);
      for (Process process : processes) {
        if (process != null && process.isAlive()) {
          process.destroyForcibly();
        }
      }
      for (Process process : processes) {
        if (process != null) {
          assertThat(process.waitFor(6, SECONDS)).isTrue();
        }
      }
    }
  }
}
