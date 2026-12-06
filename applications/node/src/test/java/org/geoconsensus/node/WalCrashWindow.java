package org.geoconsensus.node;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

import java.nio.file.Path;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.raft.RaftNode;
import org.geoconsensus.raft.RaftRecord;
import org.geoconsensus.raft.RaftWal;
import org.geoconsensus.statemachine.KvStateMachine;
import org.geoconsensus.storage.DurableStore;
import org.geoconsensus.storage.FileWal;

/** Child JVM that suspends one proposal at a storage completion boundary for SIGKILL. */
public final class WalCrashWindow {
  enum Phase {
    BEFORE_APPEND,
    AFTER_SYNC
  }

  private static final ClientId CLIENT = new ClientId("crash-fixture");
  static final KvCommand.Put COMMAND =
      new KvCommand.Put(
          new RequestId(CLIENT, 1), BenchmarkData.key(0), BenchmarkData.writeValue(8));

  private WalCrashWindow() {}

  public static void main(String[] args) throws Exception {
    Phase phase = Phase.valueOf(args[1]);
    var mode = phase == Phase.BEFORE_APPEND ? FileWal.Mode.STRICT : FileWal.Mode.GROUP_COMMIT;
    try (var file = FileWal.open(Path.of(args[0]), mode, 8, ignored -> {});
        var loop = Executors.newSingleThreadExecutor();
        var execution = Executors.newSingleThreadExecutor();
        var timers = Executors.newSingleThreadScheduledExecutor()) {
      var wal = new RaftWal(file);
      var store =
          new DurableStore<RaftRecord>() {
            @Override
            public CompletionStage<Void> appendAndSync(RaftRecord record) {
              if (record.entry() == null || !COMMAND.equals(record.entry().command())) {
                return wal.appendAndSync(record);
              }
              if (phase == Phase.BEFORE_APPEND) {
                return pause(phase);
              }
              return wal.appendAndSync(record).thenCompose(ignored -> pause(phase));
            }

            @Override
            public CompletionStage<List<RaftRecord>> replay() {
              return wal.replay();
            }
          };
      var id = new NodeId(0);
      var node =
          new RaftNode(
              id,
              List.of(id),
              loop,
              execution,
              (nanos, task) -> {
                var scheduled = timers.schedule(task, nanos, NANOSECONDS);
                return () -> scheduled.cancel(false);
              },
              new SplittableRandom(0),
              new RaftNode.Timing(10_000_000, 30_000_000, 40_000_000),
              store,
              (to, message) -> CompletableFuture.failedStage(new AssertionError("Unexpected peer")),
              KvStateMachine.withGenesisPrefix(1),
              8);
      node.start();
      node.ready().toCompletableFuture().get(3, SECONDS);
      var read = new KvCommand.Get(new RequestId(CLIENT, 0), COMMAND.key());
      while (true) {
        try {
          node.propose(read).toCompletableFuture().get(3, SECONDS);
          break;
        } catch (ExecutionException unavailable) {
          if (!(unavailable.getCause() instanceof RaftNode.LeadershipException)) {
            throw unavailable;
          }
          Thread.sleep(10);
        }
      }
      node.propose(COMMAND)
          .whenComplete((result, failure) -> System.out.println("unexpected_proposal_completion"))
          .toCompletableFuture()
          .join();
    }
  }

  private static CompletionStage<Void> pause(Phase phase) {
    System.out.println("crash_window " + phase);
    return new CompletableFuture<>();
  }
}
