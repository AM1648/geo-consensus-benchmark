package org.geoconsensus.node;

import io.grpc.Status;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.config.NodeConfig;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.common.runtime.ConsensusReplica;
import org.geoconsensus.common.runtime.ProtocolRuntime.State;
import org.geoconsensus.common.time.TimerScheduler;
import org.geoconsensus.metrics.MessageMetric;
import org.geoconsensus.paxos.PaxosMessage;
import org.geoconsensus.paxos.PaxosNode;
import org.geoconsensus.paxos.PaxosPeerTransport;
import org.geoconsensus.paxos.PaxosSnapshot;
import org.geoconsensus.paxos.PaxosWal;
import org.geoconsensus.raft.RaftMessage;
import org.geoconsensus.raft.RaftNode;
import org.geoconsensus.raft.RaftPeerTransport;
import org.geoconsensus.raft.RaftSnapshot;
import org.geoconsensus.raft.RaftWal;
import org.geoconsensus.storage.DurableStore;
import org.geoconsensus.storage.FileWal;
import org.geoconsensus.storage.WalRecord;
import org.geoconsensus.transport.grpc.GrpcKvClient;
import org.geoconsensus.transport.grpc.GrpcServer;
import org.geoconsensus.transport.grpc.RegisterPeerTransport;
import org.geoconsensus.wpaxos.WpaxosNode;
import org.geoconsensus.wpaxos.WpaxosPacket;
import org.geoconsensus.wpaxos.WpaxosPeerTransport;
import org.geoconsensus.wpaxos.WpaxosSnapshot;
import org.geoconsensus.wpaxos.WpaxosWal;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Local entry point for one fixed-membership consensus replica. */
public final class NodeMain {
  private static final Logger LOG = LoggerFactory.getLogger(NodeMain.class);
  private static final AtomicInteger WPAXOS_FALLBACKS = new AtomicInteger();
  private static final Duration FORWARD_TIMEOUT = Duration.ofSeconds(2);

  private NodeMain() {}

  public static void main(String[] args) throws Exception {
    boolean snapshotOnShutdown = args.length == 2 && args[1].equals("--snapshot-on-shutdown");
    if (args.length != 1 && !snapshotOnShutdown) {
      throw new IllegalArgumentException("Usage: node <node-config.yaml> [--snapshot-on-shutdown]");
    }
    var settings = NodeSettings.load(Path.of(args[0]));
    var stop = new CompletableFuture<Void>();
    var closed = new CompletableFuture<Void>();
    var hook =
        Thread.ofPlatform()
            .name("node-shutdown")
            .unstarted(() -> {
              stop.complete(null);
              closed.join();
            });
    Runtime.getRuntime().addShutdownHook(hook);
    try {
      run(settings, stop, snapshotOnShutdown);
    } finally {
      closed.complete(null);
      try {
        Runtime.getRuntime().removeShutdownHook(hook);
      } catch (IllegalStateException shuttingDown) {
        // The JVM has already started the hook.
      }
    }
  }

  private static void run(
      NodeSettings settings, CompletableFuture<Void> stop, boolean snapshotOnShutdown)
      throws Exception {
    long incarnation = System.nanoTime();
    var id = settings.local().id();
    Files.createDirectories(settings.dataDirectory());
    String family =
        settings.wpaxos() != null ? "wpaxos" : settings.paxosQuorums() == null ? "raft" : "paxos";
    Path snapshot = settings.dataDirectory().resolve(family + ".snapshot");
    var framedBytes = new EnumMap<MessageMetric.Path, LongAdder>(MessageMetric.Path.class);
    for (var path : MessageMetric.Path.values()) {
      framedBytes.put(path, new LongAdder());
    }
    var sendsRejected = new LongAdder();
    var messageCounts = new EnumMap<MessageMetric.Path, LongAdder>(MessageMetric.Path.class);
    for (var path : MessageMetric.Path.values()) {
      messageCounts.put(path, new LongAdder());
    }
    Consumer<MessageMetric> metrics =
        metric -> {
          framedBytes.get(metric.path()).add(metric.framedBytes());
          if (metric.kind() == MessageMetric.Kind.REQUEST
              || metric.kind() == MessageMetric.Kind.RESPONSE) {
            messageCounts.get(metric.path()).increment();
          }
          if (metric.kind() == MessageMetric.Kind.UNSERIALIZED_REQUEST_FAILURE) {
            sendsRejected.increment();
          }
        };
    var syncs = new LongAdder();
    var syncNanos = new LongAdder();
    var walBytes = new LongAdder();
    var walQueuePeak = new LongAccumulator(Long::max, 0);
    var groupPeak = new LongAccumulator(Long::max, 0);
    String activationFile = System.getenv("BENCH_START_FILE");
    boolean benchmarkProgress = "1".equals(System.getenv("BENCH_PROGRESS"));
    var startReleased = new AtomicBoolean(!benchmarkProgress || activationFile == null);
    try (var wal =
            FileWal.open(
                settings.dataDirectory().resolve(family + ".wal"),
                settings.walMode(),
                settings.intakeCapacity(),
                sample -> {
                  syncs.increment();
                  syncNanos.add(sample.syncNanos());
                  walBytes.add(sample.bytes());
                  walQueuePeak.accumulate(sample.queueDepth());
                  groupPeak.accumulate(sample.groupSize());
                });
        var eventLoop = worker(family + "-events");
        var execution = worker(family + "-execution");
        var timers =
            new ScheduledThreadPoolExecutor(
                1, Thread.ofPlatform().name(family + "-timer").factory());
        var engine =
            bind(
                settings,
                snapshot,
                wal,
                eventLoop,
                execution,
                (nanos, task) -> {
                  var scheduled = timers.schedule(task, nanos, TimeUnit.NANOSECONDS);
                  return () -> scheduled.cancel(false);
                },
                startReleased,
                metrics)) {
      timers.setRemoveOnCancelPolicy(true);
      timers.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
      var replica = engine.replica();
      var ready = replica.ready().toCompletableFuture();
      var transport = engine.transport();
      Consumer<KvCommand> admit =
          command -> {
            requireReady(ready);
            if (stop.isDone() || replica.status().state() == State.FAILED) {
              throw Status.ABORTED.withDescription("Node is closing").asRuntimeException();
            }
            transport.validateCommandSize(command);
          };
      String leaderTargetPath = System.getenv("BENCH_LEADER_TARGET");
      var leaderRequests =
          leaderTargetPath == null ? null : new ConcurrentHashMap<RequestId, Long>();
      var leaderActivityCaptured = new AtomicBoolean();
      Function<KvCommand, CompletionStage<KvResult>> local =
          command -> {
            admit.accept(command);
            if (leaderRequests != null
                && !leaderActivityCaptured.get()
                && id.equals(replica.leaderHint())) {
              leaderRequests.putIfAbsent(command.requestId(), System.nanoTime());
            }
            return submitToLeader(replica, command);
          };
      var kv =
          GrpcKvClient.binding(command -> {
            if (replica instanceof WpaxosNode wpaxos) {
              admit.accept(command);
              return routeWpaxos(wpaxos, transport, id, command);
            }
            var leader = replica.leaderHint();
            if (id.equals(leader)) {
              return local.apply(command);
            }
            admit.accept(command);
            if (leader == null) {
              return CompletableFuture.failedStage(
                  Status.ABORTED
                      .withDescription("Consensus leader is unknown")
                      .asRuntimeException());
            }
            return transport.forward(leader, command, FORWARD_TIMEOUT);
          });
      var forwarding =
          transport instanceof WpaxosPeerTransport peer && replica instanceof WpaxosNode wpaxos
              ? peer.forwardFrom((origin, command) -> {
                admit.accept(command);
                return replicaResult(replica, wpaxos.propose(command, origin, false));
              })
              : transport.forwardBinding(local);
      try (var server =
          GrpcServer.start(
              settings.local(),
              settings.cluster(),
              settings.grpc(),
              settings.intakeCapacity(),
              metrics,
              List.of(transport.binding(), forwarding, kv))) {
        replica.start();
        try {
          CompletableFuture.anyOf(stop, ready).join();
          if (!stop.isDone()) {
            LOG.atInfo()
                .addKeyValue("node", id.value())
                .addKeyValue("port", server.port())
                .log(family + "_ready");
          }
          var termination =
              CompletableFuture.anyOf(stop, replica.termination().toCompletableFuture());
          if (benchmarkProgress) {
            var collectors = ManagementFactory.getGarbageCollectorMXBeans();
            String schedulePath = System.getenv("BENCH_COUNTER_SCHEDULE");
            String evidencePath = System.getenv("BENCH_WPAXOS_EVIDENCE");
            var evidence =
                evidencePath == null
                    ? null
                    : new WpaxosEvidence(Path.of(evidencePath), settings.dataDirectory());
            var boundaries = new ArrayDeque<Long>();
            boolean scheduleLoaded = schedulePath == null;
            while (true) {
              if ((settings.paxosQuorums() != null || !settings.geoScoresMs().isEmpty())
                  && !startReleased.get()
                  && Files.exists(Path.of(activationFile))) {
                startReleased.set(true);
              }
              long sampleTime = System.nanoTime();
              if (!scheduleLoaded && Files.exists(Path.of(schedulePath))) {
                for (String line : Files.readAllLines(Path.of(schedulePath))) {
                  long boundary = Long.parseLong(line);
                  if (boundary > sampleTime) {
                    boundaries.addLast(boundary);
                  }
                }
                scheduleLoaded = true;
              }
              while (!boundaries.isEmpty() && boundaries.getFirst() <= sampleTime) {
                boundaries.removeFirst();
              }
              if (leaderRequests != null && !leaderActivityCaptured.get()) {
                try {
                  leaderActivityCaptured.set(
                      sampleLeaderRequests(
                          Path.of(leaderTargetPath), settings.dataDirectory(), leaderRequests));
                } catch (IOException failure) {
                  LOG.atWarn().setCause(failure).log("leader_target_evidence_unavailable");
                }
              }
              if (evidence != null && replica instanceof WpaxosNode wpaxos) {
                try {
                  evidence.sample(wpaxos);
                } catch (java.util.concurrent.ExecutionException
                    | IOException
                    | TimeoutException failure) {
                  LOG.atWarn().setCause(failure).log("wpaxos_evidence_unavailable");
                }
              }
              var progress = replica.progress();
              Runtime memory = Runtime.getRuntime();
              var sample =
                  LOG.atInfo()
                      .addKeyValue("mono", sampleTime)
                      .addKeyValue("counterStartMono", incarnation)
                      .addKeyValue("incarnation", incarnation)
                      .addKeyValue("node", id.value())
                      .addKeyValue("term", progress.term())
                      .addKeyValue(
                          "ballotOwner",
                          progress.ballotOwner() == null ? -1 : progress.ballotOwner().value())
                      .addKeyValue("decidedTail", progress.decidedTail())
                      .addKeyValue(
                          "leader", progress.leader() == null ? -1 : progress.leader().value())
                      .addKeyValue("commit", progress.committed())
                      .addKeyValue("applied", progress.applied())
                      .addKeyValue("lastIndex", progress.lastIndex())
                      .addKeyValue("proposalCommitCount", progress.proposalCommitCount())
                      .addKeyValue("proposalCommitNanos", progress.proposalCommitNanos())
                      .addKeyValue("commitExecutionCount", progress.commitExecutionCount())
                      .addKeyValue("commitExecutionNanos", progress.commitExecutionNanos())
                      .addKeyValue("wanBytes", framedBytes.get(MessageMetric.Path.PEER_WAN).sum())
                      .addKeyValue(
                          "intraBytes", framedBytes.get(MessageMetric.Path.PEER_INTRA_REGION).sum())
                      .addKeyValue("clientBytes", framedBytes.get(MessageMetric.Path.CLIENT).sum())
                      .addKeyValue(
                          "wanMessages", messageCounts.get(MessageMetric.Path.PEER_WAN).sum())
                      .addKeyValue(
                          "intraMessages",
                          messageCounts.get(MessageMetric.Path.PEER_INTRA_REGION).sum())
                      .addKeyValue(
                          "clientMessages", messageCounts.get(MessageMetric.Path.CLIENT).sum())
                      .addKeyValue("unsent", sendsRejected.sum())
                      .addKeyValue("walSyncs", syncs.sum())
                      .addKeyValue("walSyncNanos", syncNanos.sum())
                      .addKeyValue("walBytes", walBytes.sum())
                      .addKeyValue("walQueuePeak", walQueuePeak.get())
                      .addKeyValue("walGroupPeak", groupPeak.get())
                      .addKeyValue("heapUsedBytes", memory.totalMemory() - memory.freeMemory())
                      .addKeyValue(
                          "gcCollections",
                          collectors.stream().mapToLong(c -> c.getCollectionCount()).sum())
                      .addKeyValue(
                          "gcMillis",
                          collectors.stream().mapToLong(c -> c.getCollectionTime()).sum())
                      .addKeyValue("cpuThrottledMicros", cpuThrottledMicros())
                      .addKeyValue("cpuUsageMicros", cpuStat("usage_usec"))
                      .addKeyValue("cgroupMemoryPeakBytes", cgroupMemoryPeak());
              if (progress instanceof PaxosNode.Progress paxos) {
                sample
                    .addKeyValue("phaseOneCount", paxos.phaseOneCount())
                    .addKeyValue("phaseOneNanos", paxos.phaseOneNanos())
                    .addKeyValue("phaseTwoCount", paxos.phaseTwoCount())
                    .addKeyValue("phaseTwoNanos", paxos.phaseTwoNanos());
              }
              if (progress instanceof WpaxosNode.Progress wpaxos) {
                long forwards = WPAXOS_FALLBACKS.get();
                long dropped =
                    Math.max(0, forwards - WpaxosNode.EVENT_LIMIT)
                        + Math.max(0, wpaxos.p2Preemptions() - WpaxosNode.EVENT_LIMIT)
                        + Math.max(0, wpaxos.p2Alternative() - WpaxosNode.EVENT_LIMIT)
                        + Math.max(0, wpaxos.p2Expansions() - WpaxosNode.EVENT_LIMIT);
                sample
                    .addKeyValue("ready", wpaxos.ready() ? 1 : 0)
                    .addKeyValue("keysOwned", wpaxos.keysOwned())
                    .addKeyValue("recentOwnedKeys", wpaxos.recentOwnedKeys())
                    .addKeyValue("ownershipMoves", wpaxos.moves())
                    .addKeyValue("ownershipAcquired", wpaxos.acquired())
                    .addKeyValue("adaptiveOwnershipAcquired", wpaxos.adaptiveAcquired())
                    .addKeyValue("localOwnershipRequests", wpaxos.localRequests())
                    .addKeyValue("ownershipRequests", wpaxos.requests())
                    .addKeyValue("phaseOneStarted", wpaxos.phaseOneStarted())
                    .addKeyValue("phaseOneCount", wpaxos.phaseOneCompleted())
                    .addKeyValue("phaseOneNanos", wpaxos.phaseOneNanos())
                    .addKeyValue("historyPositions", wpaxos.historyPositions())
                    .addKeyValue("historyFetches", wpaxos.historyFetches())
                    .addKeyValue("forwardFailures", forwards)
                    .addKeyValue("p2EventsDropped", dropped)
                    .addKeyValue("p2Started", wpaxos.p2Started())
                    .addKeyValue("p2InitialSends", wpaxos.p2InitialSends())
                    .addKeyValue("p2Sends", wpaxos.p2Sends())
                    .addKeyValue("p2Retransmits", wpaxos.p2Retransmits())
                    .addKeyValue("p2Suppressed", wpaxos.p2Suppressed())
                    .addKeyValue("p2RemoteSends", wpaxos.p2RemoteSends())
                    .addKeyValue("p2Expansions", wpaxos.p2Expansions())
                    .addKeyValue("p2ExpansionNanos", wpaxos.p2ExpansionNanos())
                    .addKeyValue("p2Completed", wpaxos.p2Completed())
                    .addKeyValue("p2CompletionNanos", wpaxos.p2CompletionNanos())
                    .addKeyValue("p2Alternative", wpaxos.p2Alternative())
                    .addKeyValue("p2Preemptions", wpaxos.p2Preemptions())
                    .addKeyValue("p1PreferredStarts", wpaxos.p1PreferredStarts())
                    .addKeyValue("p1Expansions", wpaxos.p1Expansions())
                    .addKeyValue("p1ExpansionNanos", wpaxos.p1ExpansionNanos())
                    .addKeyValue("p1PreferredCompleted", wpaxos.p1PreferredCompleted())
                    .addKeyValue("p1ExpandedCompleted", wpaxos.p1ExpandedCompleted())
                    .addKeyValue("p1RetryRounds", wpaxos.p1RetryRounds())
                    .addKeyValue("p1Retries", wpaxos.p1Retries())
                    .addKeyValue("p1Abandoned", wpaxos.p1Abandoned())
                    .addKeyValue("p1Preempted", wpaxos.p1Preempted())
                    .addKeyValue("p1Prepares", wpaxos.p1Prepares())
                    .addKeyValue("p1Pages", wpaxos.p1Pages())
                    .addKeyValue("p1FirstAccess", wpaxos.p1FirstAccess())
                    .addKeyValue("p1Failover", wpaxos.p1Failover())
                    .addKeyValue("p1HistoryRecovery", wpaxos.p1HistoryRecovery())
                    .addKeyValue("p1EventsDropped", wpaxos.p1EventsDropped());
              }
              sample.log(family + "_progress");
              try {
                long delay = TimeUnit.SECONDS.toNanos(1);
                if (!boundaries.isEmpty()) {
                  delay = Math.min(delay, Math.max(0, boundaries.getFirst() - System.nanoTime()));
                }
                termination.get(delay, TimeUnit.NANOSECONDS);
                break;
              } catch (TimeoutException nextSample) {
                // Capture another local sample while the process runs.
              }
            }
          } else {
            termination.join();
          }
          if (snapshotOnShutdown && ready.state() == Future.State.SUCCESS) {
            replica.snapshot(snapshot).toCompletableFuture().get(30, TimeUnit.SECONDS);
            LOG.atInfo().addKeyValue("node", id.value()).log(family + "_snapshot_published");
          }
        } finally {
          replica.abort(new IllegalStateException("Node is closing"));
        }
      }
    } finally {
      LOG.atInfo()
          .addKeyValue("node", id.value())
          .addKeyValue("peerWanBytes", framedBytes.get(MessageMetric.Path.PEER_WAN).sum())
          .addKeyValue(
              "peerIntraRegionBytes", framedBytes.get(MessageMetric.Path.PEER_INTRA_REGION).sum())
          .addKeyValue("clientResponseBytes", framedBytes.get(MessageMetric.Path.CLIENT).sum())
          .addKeyValue("unserializedRequests", sendsRejected.sum())
          .addKeyValue("walSyncs", syncs.sum())
          .addKeyValue("walSyncNanos", syncNanos.sum())
          .addKeyValue("walBytes", walBytes.sum())
          .addKeyValue("walQueuePeak", walQueuePeak.get())
          .addKeyValue("walGroupPeak", groupPeak.get())
          .log(family + "_stopped");
    }
  }

  private record Engine(ConsensusReplica<?> replica, RegisterPeerTransport<?> transport)
      implements AutoCloseable {
    @Override
    public void close() {
      transport.close();
    }
  }

  private record Inbox<M>(ConsensusReplica<M> replica, CompletableFuture<Void> ready) {
    Inbox(ConsensusReplica<M> replica) {
      this(replica, replica.ready().toCompletableFuture());
    }

    void receive(NodeId from, M message) {
      requireReady(ready);
      switch (replica.receive(from, message)) {
        case ACCEPTED -> {}
        case OVERLOADED -> throw new RejectedExecutionException("Peer intake full");
        case NOT_RUNNING -> throw Status.UNAVAILABLE.asRuntimeException();
      }
    }
  }

  private static Engine bind(
      NodeSettings settings,
      Path snapshot,
      DurableStore<WalRecord> wal,
      Executor eventLoop,
      Executor execution,
      TimerScheduler scheduler,
      AtomicBoolean startReleased,
      Consumer<MessageMetric> metrics)
      throws IOException {
    NodeId id = settings.local().id();
    var cluster = settings.cluster();
    var members = cluster.nodes().stream().map(NodeConfig::id).toList();
    var random = new SplittableRandom(settings.seed()).split();
    if (settings.wpaxos() != null) {
      var wp = settings.wpaxos();
      var recovery = WpaxosSnapshot.loadOrGenesis(snapshot, wp.keys());
      var inbox = new AtomicReference<Inbox<WpaxosPacket>>();
      var transport =
          new WpaxosPeerTransport(
              id,
              cluster,
              (from, message) -> inbox.get().receive(from, message),
              settings.peerTimeout(),
              settings.grpc(),
              metrics);
      try {
        var timing = settings.timing();
        var policy =
            new WpaxosNode.Settings(
                timing.heartbeatNanos(),
                timing.electionMinNanos(),
                timing.electionMaxNanos(),
                settings.intakeCapacity(),
                settings.replicationWindow(),
                64,
                8,
                TimeUnit.SECONDS.toNanos(15),
                TimeUnit.SECONDS.toNanos(30),
                wp.strategy(),
                wp.phaseOnePolicy());
        var replica =
            new WpaxosNode(
                id,
                wp.quorums(),
                wp.keys(),
                policy,
                eventLoop,
                execution,
                scheduler,
                System::nanoTime,
                random,
                new WpaxosWal(wal),
                transport,
                recovery);
        if (System.getenv("BENCH_WPAXOS_TARGET") != null) {
          replica.trackOwnerRequests();
        }
        inbox.set(new Inbox<>(replica));
        return new Engine(replica, transport);
      } catch (RuntimeException failure) {
        transport.close();
        throw failure;
      }
    }
    if (settings.paxosQuorums() == null) {
      var recovery = RaftSnapshot.loadOrGenesis(snapshot, settings.keys());
      var geographic =
          settings.geoScoresMs().isEmpty()
              ? null
              : new RaftNode.GeographicLeadership(settings.geoScoresMs(), startReleased::get);
      var inbox = new AtomicReference<Inbox<RaftMessage>>();
      var transport =
          new RaftPeerTransport(
              id,
              cluster,
              (from, message) -> inbox.get().receive(from, message),
              settings.peerTimeout(),
              settings.grpc(),
              metrics);
      try {
        var replica =
            new RaftNode(
                id,
                members,
                eventLoop,
                execution,
                scheduler,
                random,
                settings.timing(),
                new RaftWal(wal),
                transport,
                recovery,
                settings.intakeCapacity(),
                System::nanoTime,
                settings.replicationWindow(),
                geographic);
        inbox.set(new Inbox<>(replica));
        return new Engine(replica, transport);
      } catch (RuntimeException failure) {
        transport.close();
        throw failure;
      }
    }
    var recovery = PaxosSnapshot.loadOrGenesis(snapshot, settings.keys());
    var timing = settings.timing();
    var inbox = new AtomicReference<Inbox<PaxosMessage>>();
    var transport =
        new PaxosPeerTransport(
            id,
            cluster,
            (from, message) -> inbox.get().receive(from, message),
            settings.peerTimeout(),
            settings.grpc(),
            metrics);
    try {
      var replica =
          new PaxosNode(
              id,
              members,
              settings.paxosQuorums(),
              eventLoop,
              execution,
              scheduler,
              System::nanoTime,
              random,
              new PaxosNode.Timing(
                  timing.heartbeatNanos(),
                  timing.electionMinNanos(),
                  timing.electionMaxNanos(),
                  timing.initialElectionNanos()),
              new PaxosWal(wal),
              transport,
              recovery,
              settings.intakeCapacity(),
              settings.replicationWindow(),
              () -> timing.initialElectionNanos() == 0 || startReleased.get());
      inbox.set(new Inbox<>(replica));
      return new Engine(replica, transport);
    } catch (RuntimeException failure) {
      transport.close();
      throw failure;
    }
  }

  private static long cpuThrottledMicros() {
    return cpuStat("throttled_usec");
  }

  private static boolean sampleLeaderRequests(Path signal, Path data, Map<RequestId, Long> requests)
      throws IOException {
    Path evidence = data.resolve("target-activity.json");
    if (Files.exists(evidence)) {
      return true;
    }
    if (Files.notExists(signal)) {
      return false;
    }
    long cutoff = Long.parseLong(Files.readString(signal).strip());
    long begin = cutoff - TimeUnit.SECONDS.toNanos(15);
    long count = requests.values().stream().filter(mono -> mono >= begin && mono < cutoff).count();
    var temporary =
        Files.writeString(
            data.resolve("target-activity.json.tmp"),
            "{\"cutoffMonoNs\":"
                + cutoff
                + ",\"sampledMonoNs\":"
                + System.nanoTime()
                + ",\"distinctRequests\":"
                + count
                + "}\n");
    Files.move(temporary, evidence, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
    requests.clear();
    return true;
  }

  private static long cpuStat(String field) {
    try (var statistics = Files.lines(Path.of("/sys/fs/cgroup/cpu.stat"))) {
      return statistics
          .filter(line -> line.startsWith(field + " "))
          .mapToLong(line -> Long.parseLong(line.substring(field.length() + 1)))
          .findFirst()
          .orElse(-1);
    } catch (IOException | java.io.UncheckedIOException | NumberFormatException unavailable) {
      return -1;
    }
  }

  private static long cgroupMemoryPeak() {
    try {
      return Long.parseLong(Files.readString(Path.of("/sys/fs/cgroup/memory.peak")).strip());
    } catch (IOException | NumberFormatException unavailable) {
      return -1;
    }
  }

  private static CompletionStage<KvResult> routeWpaxos(
      WpaxosNode node, RegisterPeerTransport<?> transport, NodeId local, KvCommand command) {
    NodeId owner = node.ownerHint(command);
    if (owner == null || local.equals(owner)) {
      return submitToLeader(node, command);
    }
    return transport
        .forward(owner, command, FORWARD_TIMEOUT)
        .exceptionallyCompose(error ->
            wpaxosFallback(
                error,
                () -> {
                  if (WPAXOS_FALLBACKS.incrementAndGet() <= WpaxosNode.EVENT_LIMIT) {
                    LOG.atInfo()
                        .addKeyValue("event", "forward_failure")
                        .addKeyValue("mono", System.nanoTime())
                        .addKeyValue("node", local.value())
                        .addKeyValue("owner", owner.value())
                        .addKeyValue("key", command.key().substring(4))
                        .addKeyValue("client", command.requestId().clientId().value())
                        .addKeyValue("sequence", command.requestId().sequenceNumber())
                        .addKeyValue("status", Status.fromThrowable(error).getCode())
                        .log("wpaxos_phase2");
                  }
                  return replicaResult(node, node.proposeAfterForwardFailure(command, owner));
                }));
  }

  static CompletionStage<KvResult> wpaxosFallback(
      Throwable forwardFailure, Supplier<CompletionStage<KvResult>> fallback) {
    var forward = Status.fromThrowable(forwardFailure).getCode();
    if (forward != Status.Code.ABORTED
        && forward != Status.Code.UNAVAILABLE
        && forward != Status.Code.DEADLINE_EXCEEDED) {
      return CompletableFuture.failedStage(forwardFailure);
    }
    // Capture synchronous admission failures as well as exceptional completions.
    return CompletableFuture.completedStage(null)
        .thenCompose(ignored -> fallback.get())
        .exceptionallyCompose(failure -> {
          Throwable cause = failure;
          while ((cause instanceof CompletionException || cause instanceof ExecutionException)
              && cause.getCause() != null) {
            cause = cause.getCause();
          }
          // Only a definite forward rejection lets local rejection settle the whole attempt.
          if (forward == Status.Code.ABORTED) {
            return CompletableFuture.failedStage(cause);
          }
          var code = Status.fromThrowable(cause).getCode();
          if (cause instanceof RejectedExecutionException
              || code == Status.Code.RESOURCE_EXHAUSTED
              || code == Status.Code.ABORTED) {
            return CompletableFuture.failedStage(
                Status.UNAVAILABLE
                    .withDescription("WPaxos forwarding outcome unknown")
                    .asRuntimeException());
          }
          if (cause instanceof IllegalArgumentException || code == Status.Code.INVALID_ARGUMENT) {
            // Preserve the non-retryable nature of a validation error.
            return CompletableFuture.failedStage(
                Status.INTERNAL
                    .withDescription("Invalid fallback after unknown WPaxos forward")
                    .asRuntimeException());
          }
          return CompletableFuture.failedStage(failure);
        });
  }

  private static CompletionStage<KvResult> submitToLeader(
      ConsensusReplica<?> replica, KvCommand command) {
    return replicaResult(replica, replica.propose(command));
  }

  private static CompletionStage<KvResult> replicaResult(
      ConsensusReplica<?> replica, CompletionStage<KvResult> result) {
    return result.exceptionally(failure -> {
      Throwable cause =
          failure instanceof CompletionException wrapped ? wrapped.getCause() : failure;
      if (cause instanceof ConsensusReplica.LeadershipException leadership) {
        Status status = leadership.outcomeUnknown() ? Status.UNAVAILABLE : Status.ABORTED;
        throw status.withDescription(cause.getMessage()).asRuntimeException();
      }
      if (replica.status().state() == State.FAILED) {
        throw Status.UNAVAILABLE
            .withDescription("Consensus replica stopped, outcome unknown")
            .asRuntimeException();
      }
      if (cause instanceof RuntimeException runtime) {
        throw runtime;
      }
      throw new CompletionException(cause);
    });
  }

  private static void requireReady(CompletableFuture<Void> ready) {
    if (ready.state() != Future.State.SUCCESS) {
      throw Status.UNAVAILABLE
          .withDescription("Consensus replica is recovering")
          .asRuntimeException();
    }
  }

  private static ThreadPoolExecutor worker(String name) {
    return new ThreadPoolExecutor(
        1,
        1,
        0,
        TimeUnit.SECONDS,
        new ArrayBlockingQueue<>(1),
        Thread.ofPlatform().name(name).factory());
  }
}
