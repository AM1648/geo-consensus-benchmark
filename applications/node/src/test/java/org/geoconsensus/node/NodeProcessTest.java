package org.geoconsensus.node;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.grpc.Status;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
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
import org.geoconsensus.storage.FileWal;
import org.geoconsensus.storage.WalRecord;
import org.geoconsensus.transport.grpc.GrpcKvClient;
import org.geoconsensus.transport.grpc.GrpcLimits;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NodeProcessTest {
  private static final String KEY = BenchmarkData.key(0);
  private static final RegionId REGION = new RegionId("loopback");
  private static final Duration RPC_TIMEOUT = Duration.ofMillis(650);

  @TempDir Path directory;

  @Test
  void servesConcurrentCommandsThroughARealRaftQuorum() throws Exception {
    try (var cluster = new Cluster(directory, 3)) {
      cluster.startAll();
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
      assertThatThrownBy(() -> await(cluster.execute(follower, cluster.read())))
          .satisfies(cause ->
              assertThat(Status.fromThrowable(cause).getCode()).isEqualTo(Status.Code.UNAVAILABLE));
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
    private final AtomicLong sequence = new AtomicLong();

    Cluster(Path directory, int size) throws IOException {
      this.directory = directory;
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
      client =
          new GrpcKvClient(
              REGION, new ClusterConfig(members), new GrpcLimits(64, 65536), ignored -> {});
    }

    void startAll() throws IOException {
      for (NodeConfig member : members) {
        start(member.id());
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
      Process process =
          new ProcessBuilder(command)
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

    NodeId leader() throws Exception {
      long limit = System.nanoTime() + SECONDS.toNanos(16);
      while (System.nanoTime() < limit) {
        for (NodeConfig member : members) {
          try {
            await(execute(member.id(), read()));
            return member.id();
          } catch (ExecutionException unavailable) {
            var code = Status.fromThrowable(unavailable).getCode();
            if (code != Status.Code.UNAVAILABLE
                && code != Status.Code.DEADLINE_EXCEEDED
                && code != Status.Code.RESOURCE_EXHAUSTED) {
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
