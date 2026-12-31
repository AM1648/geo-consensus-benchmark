package org.geoconsensus.wpaxos;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.function.Consumer;
import java.util.random.RandomGenerator;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RegionId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.common.runtime.ConsensusReplica;
import org.geoconsensus.common.runtime.ProtocolEvent;
import org.geoconsensus.common.runtime.ProtocolRuntime;
import org.geoconsensus.common.runtime.ProtocolRuntime.Submission;
import org.geoconsensus.common.time.MonotonicClock;
import org.geoconsensus.common.time.TimerScheduler;
import org.geoconsensus.paxos.PaxosMessage;
import org.geoconsensus.paxos.PaxosRecord;
import org.geoconsensus.paxos.PaxosRecord.Decision;
import org.geoconsensus.storage.DurableStore;
import org.geoconsensus.transport.PeerTransport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Hosts all object streams on one event loop, with one ordered WAL and KV execution worker. */
public final class WpaxosNode implements ConsensusReplica<WpaxosPacket> {
  public static final int EVENT_LIMIT = 256;
  private static final Logger LOG = LoggerFactory.getLogger(WpaxosNode.class);

  public record Settings(
      long heartbeat,
      long retryMin,
      long retryMax,
      int capacity,
      int window,
      int demandSamples,
      int demandMinimum,
      long demandWindow,
      long transferCooldown,
      PhaseTwoStrategy strategy,
      PhaseOnePolicy phaseOnePolicy) {
    public Settings(
        long heartbeat,
        long retryMin,
        long retryMax,
        int capacity,
        int window,
        int demandSamples,
        int demandMinimum,
        long demandWindow,
        long transferCooldown) {
      this(
          heartbeat,
          retryMin,
          retryMax,
          capacity,
          window,
          demandSamples,
          demandMinimum,
          demandWindow,
          transferCooldown,
          PhaseTwoStrategy.EARLY_FALLBACK,
          PhaseOnePolicy.EXISTING);
    }

    public Settings {
      if (heartbeat < 1
          || retryMin <= heartbeat
          || retryMax <= retryMin
          || capacity < 1
          || window < 1
          || window > 64
          || window > capacity) {
        throw new IllegalArgumentException("Invalid WPaxos capacities or timing");
      }
      new WpaxosDemand.Policy(demandSamples, demandMinimum, demandWindow, transferCooldown);
    }
  }

  public record Progress(
      boolean ready,
      int keysOwned,
      int recentOwnedKeys,
      long moves,
      long acquired,
      long adaptiveAcquired,
      long localRequests,
      long requests,
      long phaseOneStarted,
      long phaseOneCompleted,
      long phaseOneNanos,
      long historyPositions,
      long historyFetches,
      int committed,
      int applied,
      int lastIndex,
      long proposalCommitCount,
      long proposalCommitNanos,
      long commitExecutionCount,
      long commitExecutionNanos,
      long p2Started,
      long p2InitialSends,
      long p2Sends,
      long p2Retransmits,
      long p2Suppressed,
      long p2RemoteSends,
      long p2Expansions,
      long p2ExpansionNanos,
      long p2Completed,
      long p2CompletionNanos,
      long p2Alternative,
      long p2Preemptions,
      long p1PreferredStarts,
      long p1Expansions,
      long p1ExpansionNanos,
      long p1PreferredCompleted,
      long p1ExpandedCompleted,
      long p1RetryRounds,
      long p1Retries,
      long p1Abandoned,
      long p1Preempted,
      long p1Prepares,
      long p1Pages,
      long p1FirstAccess,
      long p1Failover,
      long p1HistoryRecovery,
      long p1EventsDropped)
      implements ConsensusReplica.Progress {
    @Override
    public long term() {
      return 0;
    }

    @Override
    public NodeId leader() {
      return null;
    }
  }

  public static final class OwnershipException extends ConsensusReplica.LeadershipException {
    OwnershipException(String message, boolean unknown) {
      super(message, unknown);
    }
  }

  private sealed interface Input {}

  private record Incoming(NodeId from, WpaxosPacket packet) implements Input {}

  private record Request(
      int key,
      KvCommand command,
      RegionId origin,
      boolean canAcquire,
      NodeId failedOwner,
      long until,
      CompletableFuture<KvResult> reply)
      implements Input {}

  private record Save(Path path, CompletableFuture<Void> reply) implements Input {}

  private record Tick() implements Input {}

  private record HistoryTick() implements Input {}

  private record HistoryInput(Incoming incoming, Semaphore permits) implements Input {}

  private record HistoryLearn(Incoming incoming) implements Input {}

  private record ReadFrontier(CompletableFuture<Map<Integer, List<Integer>>> result)
      implements Input {}

  private record CheckApplied(Map<Integer, Integer> prefixes, CompletableFuture<Boolean> result)
      implements Input {}

  public record OwnerActivity(
      long cutoffMonoNs, long sampledMonoNs, long distinctRequests, List<Integer> ownedKeys) {}

  private record OwnerRequest(int key, long handledMonoNs) {}

  private record ReadOwnerActivity(long cutoff, CompletableFuture<OwnerActivity> result)
      implements Input {}

  private sealed interface Effect {}

  private record Replay() implements Effect {}

  private record Sync(WpaxosStored record, Runnable after) implements Effect {}

  private record Send(NodeId destination, WpaxosPacket packet) implements Effect {}

  private record Apply(int key, int slot, KvCommand command) implements Effect {}

  private record Capture(Save request, int[] prefixes, long sequence) implements Effect {}

  private sealed interface Result {}

  private record Replayed(List<WpaxosStored> records) implements Result {}

  private record Applied(KvResult result, IllegalArgumentException failure) implements Result {}

  private static final class Assigned {
    final Request request;
    final long proposed;
    long committed;

    Assigned(Request request, long proposed) {
      this.request = request;
      this.proposed = proposed;
    }
  }

  private final class ObjectSession implements WpaxosObject.Output {
    final int key;
    final WpaxosObject object;
    final ArrayDeque<Request> queued = new ArrayDeque<>();
    final Map<Integer, Assigned> assigned = new HashMap<>();
    WpaxosDemand demand;
    long campaignAt;
    long campaignStart;
    long campaignUntil;
    long expansionDelay;
    long expandedAfter;
    boolean preferred;
    boolean retryPending;
    long lastUsed;
    long nextMove;
    long replicationAt;
    boolean wantsOwner;
    boolean moveIn;
    NodeId requestedBy;
    boolean recent;
    boolean countedOwner;

    ObjectSession(int key) {
      this.key = key;
      campaignAt = clock.nanoTime();
      nextMove = campaignAt;
      object = new WpaxosObject(key, local, quorum, settings.window(), phaseTwo, this);
    }

    @Override
    public void persist(PaxosRecord record, Runnable synced) {
      fence(
          new WpaxosStored.Transition(key, record),
          () -> {
            synced.run();
            updateHint(this);
          });
    }

    @Override
    public boolean send(NodeId destination, PaxosMessage message) {
      boolean sent =
          WpaxosNode.this.send(destination, new WpaxosPacket.ObjectMessage(key, message));
      if (sent && message instanceof PaxosMessage.Prepare) p1Prepares++;
      if (sent && message instanceof PaxosMessage.Page) p1Pages++;
      return sent;
    }

    @Override
    public Set<NodeId> available() {
      return quorum.members();
    }

    void startCampaign(long now) {
      campaigns++;
      phaseOneStarted++;
      if (retryPending) p1Retries++;
      retryPending = false;
      campaignStart = now;
      campaignUntil = now + settings.retryMax() * 4;
      expandedAfter = -1;
      preferred = object.firstBallot();
      if (preferred) p1PreferredStarts++;
      expansionDelay =
          preferred && !moveIn && failedOwner() == null
              ? settings.phaseOnePolicy().expansionNanos(settings.heartbeat(), settings.retryMax())
              : settings.retryMax();
      object.acquire();
    }

    NodeId failedOwner() {
      for (var request : queued) {
        if (request.failedOwner() != null) return request.failedOwner();
      }
      return null;
    }

    void campaignEvent(String event, long now, long count) {
      if (count > EVENT_LIMIT) {
        p1EventsDropped++;
        return;
      }
      LOG.atInfo()
          .addKeyValue("event", event)
          .addKeyValue("node", local.value())
          .addKeyValue("mono", now)
          .addKeyValue("key", key)
          .addKeyValue("preferred", preferred ? 1 : 0)
          .addKeyValue("elapsedNs", now - campaignStart)
          .log("wpaxos_phase1");
    }

    void retryCampaign(long now) {
      p1RetryRounds++;
      boolean widen = now - campaignStart >= expansionDelay;
      if (preferred && widen && expandedAfter < 0) {
        expandedAfter = now - campaignStart;
        p1ExpansionNanos += expandedAfter;
        campaignEvent("expand", now, ++p1Expansions);
      }
      object.retransmit(widen);
    }

    @Override
    public void acquired(PaxosRecord.Ballot ballot) {
      campaigns--;
      acquisitions++;
      long elapsed = clock.nanoTime() - campaignStart;
      phaseOneNanos += elapsed;
      if (expandedAfter >= 0) p1ExpandedCompleted++;
      else if (preferred) p1PreferredCompleted++;
      keysOwned++;
      countedOwner = true;
      NodeId failedOwner = failedOwner();
      String reason;
      if (moveIn) {
        reason = "adaptive";
      } else if (failedOwner != null) {
        reason = "failover";
        p1Failover++;
      } else if (object.hasPriorCommands()) {
        reason = "history_recovery";
        p1HistoryRecovery++;
      } else {
        reason = "first_access";
        p1FirstAccess++;
      }
      ownershipEvent(
          "acquired", reason, this, moveIn ? requestedBy : failedOwner, local, ballot, elapsed);
      wantsOwner = false;
      if (moveIn) {
        adaptiveAcquisitions++;
        nextMove = clock.nanoTime() + settings.transferCooldown();
        moveIn = false;
        requestedBy = null;
      }
    }

    @Override
    public void preempted() {
      if (countedOwner) {
        keysOwned--;
        countedOwner = false;
      } else {
        campaigns--;
        retryPending = true;
        campaignEvent("preempted", clock.nanoTime(), ++p1Preempted);
        if (moveIn) {
          moveIn = false;
          requestedBy = null;
          wantsOwner = queued.stream().anyMatch(Request::canAcquire);
        }
      }
      assigned
          .values()
          .forEach(assignment ->
              assignment
                  .request
                  .reply()
                  .completeExceptionally(
                      new OwnershipException("WPaxos ownership changed, outcome unknown", true)));
      assigned.clear();
      demand = null;
      campaignAt = clock.nanoTime() + randomDelay();
    }

    @Override
    public void learned(Decision decision) {
      journal.add(new WpaxosStored.Transition(key, decision));
      var assignment = assigned.get(decision.value().slot());
      if (assignment != null) {
        assignment.committed = clock.nanoTime();
        proposalCommitCount++;
        proposalCommitNanos += assignment.committed - assignment.proposed;
      }
      applyKeys.add(key);
    }
  }

  private final NodeId local;
  private final WpaxosQuorums quorum;
  private final Settings settings;
  private final PhaseTwo phaseTwo;
  private final TimerScheduler timers;
  private final MonotonicClock clock;
  private final RandomGenerator random;
  private final WpaxosSnapshot.Restored recovery;
  private final WpaxosDemand.Policy policy;
  private final ProtocolRuntime<Input, Effect, Result> runtime;
  private final Semaphore intake;
  private final Semaphore historyIntake;
  private final Semaphore historyReplies;
  private final Semaphore historyLearnIntake;
  private final Semaphore callers;
  private final Semaphore snapshots = new Semaphore(1);
  private final Set<CompletableFuture<?>> waiters = ConcurrentHashMap.newKeySet();
  private final CompletableFuture<Void> ready = new CompletableFuture<>();
  private final Map<Integer, PaxosRecord.Ballot> hints = new ConcurrentHashMap<>();
  private final ObjectSession[] objects;
  private final int[] prefixes;
  private final List<WpaxosStored.Transition> journal = new ArrayList<>();
  private final LinkedHashSet<Integer> work = new LinkedHashSet<>();
  private final LinkedHashSet<Integer> recent = new LinkedHashSet<>();
  private final LinkedHashSet<Integer> applyKeys = new LinkedHashSet<>();
  private final Map<NodeId, Integer> histories = new HashMap<>();
  private final List<NodeId> historyPeers;
  private final Map<NodeId, Set<WpaxosPacket>> sends = new HashMap<>();
  private final ArrayDeque<Input> deferred = new ArrayDeque<>();
  private final ArrayDeque<Incoming> historyLearns = new ArrayDeque<>();
  private final int sendSlots;

  private Consumer<Effect> emit;
  private Effect waiting;
  private Apply applying;
  private Capture capturing;
  private Save snapshot;
  private int historyPeer;
  private WpaxosHistory history;
  private volatile NodeId historySource;
  private boolean serveHistoryLearn = true;
  private int restartHistoryOffset;
  private boolean scanningSuffix;
  private long historyPositions;
  private long historyFetches;
  private long phaseOneStarted;
  private long p1PreferredStarts;
  private long p1Expansions;
  private long p1ExpansionNanos;
  private long p1PreferredCompleted;
  private long p1ExpandedCompleted;
  private long p1RetryRounds;
  private long p1Retries;
  private long p1Abandoned;
  private long p1Preempted;
  private long p1Prepares;
  private long p1Pages;
  private long p1FirstAccess;
  private long p1Failover;
  private long p1HistoryRecovery;
  private long p1EventsDropped;

  private long phaseOneNanos;
  private int campaigns;
  private int keysOwned;
  private long sequence;
  private long moves;
  private long acquisitions;
  private long adaptiveAcquisitions;
  private long proposalCommitCount;
  private long proposalCommitNanos;
  private long commitExecutionCount;
  private long commitExecutionNanos;
  private long localRequests;
  private long requests;
  private int applied;
  private Map<RequestId, OwnerRequest> ownerRequests;
  private OwnerActivity capturedOwnerActivity;
  private volatile Progress progress;

  public WpaxosNode(
      NodeId local,
      WpaxosQuorums quorum,
      int keys,
      Settings settings,
      Executor eventLoop,
      Executor execution,
      TimerScheduler timers,
      MonotonicClock clock,
      RandomGenerator random,
      DurableStore<WpaxosStored> store,
      PeerTransport<WpaxosPacket> transport,
      WpaxosSnapshot.Restored recovery) {
    this.local = local;
    this.quorum = quorum;
    quorum.region(local);
    this.settings = settings;
    phaseTwo =
        new PhaseTwo(
            settings.strategy(),
            settings.strategy().fallbackNanos(settings.heartbeat(), settings.retryMin()),
            clock);
    LOG.atInfo()
        .addKeyValue("node", local.value())
        .addKeyValue("strategy", settings.strategy())
        .addKeyValue("fallbackNs", phaseTwo.fallback)
        .addKeyValue("phaseOnePolicy", settings.phaseOnePolicy())
        .addKeyValue(
            "initialExpansionNs",
            settings.phaseOnePolicy().expansionNanos(settings.heartbeat(), settings.retryMax()))
        .log("wpaxos_replication");
    progress = sampleProgress();
    this.timers = timers;
    this.clock = clock;
    this.random = random;
    this.recovery = recovery;
    if (keys < 1 || recovery.prefixes.length != keys) {
      throw new IllegalArgumentException("WPaxos keyspace and snapshot key counts differ");
    }
    objects = new ObjectSession[keys];
    prefixes = recovery.prefixes.clone();
    for (var member : quorum.members()) {
      if (!member.equals(local)) {
        histories.put(member, 0);
      }
    }
    historyPeers =
        histories.keySet().stream()
            .sorted(java.util.Comparator.comparingInt(NodeId::value))
            .toList();
    intake = new Semaphore(settings.capacity());
    historyIntake = new Semaphore(settings.window());
    historyReplies = new Semaphore(settings.window());
    historyLearnIntake = new Semaphore(settings.window());
    callers = new Semaphore(settings.capacity());
    sendSlots = 3 * settings.window() + 8;
    policy =
        new WpaxosDemand.Policy(
            settings.demandSamples(),
            settings.demandMinimum(),
            settings.demandWindow(),
            settings.transferCooldown());
    runtime =
        new ProtocolRuntime<>(
            eventLoop,
            this::onEvent,
            effect ->
                switch (effect) {
                  case Replay ignored -> store.replay().thenApply(Replayed::new);
                  case Sync sync -> store.appendAndSync(sync.record()).thenApply(ignored -> null);
                  case Send send ->
                      transport.send(send.destination(), send.packet()).thenApply(ignored -> null);
                  case Apply apply ->
                      CompletableFuture.supplyAsync(
                          () -> {
                            try {
                              return new Applied(
                                  apply.command() == null
                                      ? null
                                      : recovery.machine.apply(apply.command()),
                                  null);
                            } catch (IllegalArgumentException failure) {
                              return new Applied(null, failure);
                            }
                          },
                          execution);
                  case Capture cut ->
                      CompletableFuture.supplyAsync(
                          () -> {
                            try {
                              WpaxosSnapshot.publish(
                                  cut.request().path(),
                                  cut.prefixes(),
                                  cut.sequence(),
                                  recovery.machine);
                            } catch (IOException failure) {
                              throw new UncheckedIOException(failure);
                            }
                            return null;
                          },
                          execution);
                },
            settings.capacity() + 3 * settings.window() + 2,
            sendSlots * histories.size() + 4);
    runtime
        .termination()
        .whenComplete((ignored, failure) -> {
          if (failure != null) {
            ready.completeExceptionally(failure);
            waiters.forEach(reply -> reply.completeExceptionally(failure));
          }
        });
  }

  /** Enable once before start for the benchmark's single targeted fault. */
  public void trackOwnerRequests() {
    ownerRequests = new HashMap<>();
  }

  public CompletionStage<OwnerActivity> ownerActivity(long cutoff) {
    var reply = new CompletableFuture<OwnerActivity>();
    track(reply);
    if (submit(new ReadOwnerActivity(cutoff, reply), historyIntake) != Submission.ACCEPTED) {
      reply.completeExceptionally(
          new RejectedExecutionException("WPaxos evidence intake unavailable"));
    }
    return reply.minimalCompletionStage();
  }

  private void captureOwnerActivity(ReadOwnerActivity request) {
    if (capturedOwnerActivity != null && capturedOwnerActivity.cutoffMonoNs() == request.cutoff()) {
      request.result().complete(capturedOwnerActivity);
      return;
    }
    if (!ready.isDone() || ownerRequests == null) {
      request
          .result()
          .completeExceptionally(
              new IllegalStateException("WPaxos owner observation is unavailable"));
      return;
    }
    var keys = new ArrayList<Integer>();
    for (var session : objects) {
      if (session != null && session.object.activeBallot() != null) {
        keys.add(session.key);
      }
    }
    long begin = request.cutoff() - java.util.concurrent.TimeUnit.SECONDS.toNanos(15);
    long count =
        ownerRequests.values().stream()
            .filter(row -> row.handledMonoNs() >= begin && row.handledMonoNs() < request.cutoff())
            .filter(row -> objects[row.key()].object.activeBallot() != null)
            .count();
    capturedOwnerActivity =
        new OwnerActivity(request.cutoff(), clock.nanoTime(), count, List.copyOf(keys));
    ownerRequests = null;
    request.result().complete(capturedOwnerActivity);
  }

  @Override
  public void start() {
    runtime.start();
  }

  @Override
  public void abort(Throwable failure) {
    runtime.abort(failure);
  }

  @Override
  public CompletionStage<Void> ready() {
    return ready.minimalCompletionStage();
  }

  @Override
  public CompletionStage<Void> termination() {
    return runtime.termination();
  }

  @Override
  public ProtocolRuntime.Status status() {
    return runtime.status();
  }

  @Override
  public Progress progress() {
    return progress;
  }

  @Override
  public NodeId leaderHint() {
    return null;
  }

  public NodeId ownerHint(KvCommand command) {
    int key = keyIndex(command);
    var hint = hints.get(key);
    return hint == null ? null : hint.owner();
  }

  @Override
  public Submission receive(NodeId from, WpaxosPacket packet) {
    if (local.equals(from) || !quorum.members().contains(from)) {
      throw new IllegalArgumentException("Invalid WPaxos peer");
    }
    var incoming = new Incoming(from, Objects.requireNonNull(packet));
    // A synchronized burst of inbound probes must leave room for replies to our scan.
    if (packet instanceof WpaxosPacket.History) {
      return submit(new HistoryInput(incoming, historyReplies), historyReplies);
    }
    if (packet instanceof WpaxosPacket.ReadHistory
        || packet instanceof WpaxosPacket.ObjectMessage object
            && object.message() instanceof PaxosMessage.Fetch) {
      return submit(new HistoryInput(incoming, historyIntake), historyIntake);
    }
    if (from.equals(historySource)
        && packet instanceof WpaxosPacket.ObjectMessage object
        && object.message() instanceof PaxosMessage.Learn) {
      Submission result = submit(new HistoryLearn(incoming), historyLearnIntake);
      if (result != Submission.OVERLOADED) {
        return result;
      }
    }
    return submit(incoming);
  }

  @Override
  public CompletionStage<KvResult> propose(KvCommand command) {
    return propose(command, local, true);
  }

  /** A proxy identifies the authenticated source of a forwarded command. */
  public CompletionStage<KvResult> propose(KvCommand command, NodeId origin, boolean canAcquire) {
    return propose(command, origin, canAcquire, null);
  }

  public CompletionStage<KvResult> proposeAfterForwardFailure(KvCommand command, NodeId owner) {
    return propose(command, local, true, Objects.requireNonNull(owner));
  }

  private CompletionStage<KvResult> propose(
      KvCommand command, NodeId origin, boolean canAcquire, NodeId failedOwner) {
    int key = keyIndex(command);
    RegionId region = quorum.region(origin);
    if (!callers.tryAcquire()) {
      return CompletableFuture.failedStage(
          new RejectedExecutionException("WPaxos client capacity"));
    }
    var reply = new CompletableFuture<KvResult>();
    track(reply);
    reply.whenComplete((ignored, failure) -> callers.release());
    requireSubmitted(
        new Request(
            key,
            command,
            region,
            canAcquire,
            failedOwner,
            clock.nanoTime() + 2 * settings.retryMax(),
            reply),
        reply);
    return reply.minimalCompletionStage();
  }

  @Override
  public CompletionStage<Void> snapshot(Path path) {
    Objects.requireNonNull(path);
    if (!snapshots.tryAcquire()) {
      return CompletableFuture.failedStage(
          new RejectedExecutionException("WPaxos snapshot pending"));
    }
    var reply = new CompletableFuture<Void>();
    track(reply);
    reply.whenComplete((ignored, failure) -> snapshots.release());
    requireSubmitted(new Save(path, reply), reply);
    return reply.minimalCompletionStage();
  }

  /** Current durable decisions, including sparse slots above gaps, by key. */
  public CompletionStage<Map<Integer, List<Integer>>> frontier() {
    var reply = new CompletableFuture<Map<Integer, List<Integer>>>();
    track(reply);
    requireSubmitted(new ReadFrontier(reply), reply);
    return reply.minimalCompletionStage();
  }

  public CompletionStage<Boolean> appliedThrough(Map<Integer, Integer> reference) {
    var reply = new CompletableFuture<Boolean>();
    track(reply);
    if (submit(new CheckApplied(Map.copyOf(reference), reply), historyIntake)
        != Submission.ACCEPTED) {
      reply.completeExceptionally(
          new RejectedExecutionException("WPaxos evidence intake unavailable"));
    }
    return reply.minimalCompletionStage();
  }

  // Sample the lowest lagging key at the existing frontier check, without starting repairs.
  private boolean checkReference(Map<Integer, Integer> reference) {
    int behind = 0;
    int first = Integer.MAX_VALUE;
    for (var entry : reference.entrySet()) {
      if (prefixes[entry.getKey()] < entry.getValue()) {
        behind++;
        first = Math.min(first, entry.getKey());
      }
    }
    if (behind == 0) {
      return true;
    }
    var session = objects[first];
    LOG.atInfo()
        .addKeyValue("event", "behind")
        .addKeyValue("mono", clock.nanoTime())
        .addKeyValue("node", local.value())
        .addKeyValue("behindKeys", behind)
        .addKeyValue("key", first)
        .addKeyValue("required", reference.get(first))
        .addKeyValue("applied", prefixes[first])
        .addKeyValue("committed", session == null ? 0 : session.object.committed())
        .addKeyValue("historyPeer", history == null ? -1 : history.peer().value())
        .addKeyValue("historyCursor", history == null ? -1 : history.cursor())
        .log("wpaxos_phase2");
    return false;
  }

  private void track(CompletableFuture<?> reply) {
    waiters.add(reply);
    reply.whenComplete((ok, failure) -> waiters.remove(reply));
  }

  private void requireSubmitted(Input input, CompletableFuture<?> reply) {
    if (submit(input) != Submission.ACCEPTED) {
      reply.completeExceptionally(new RejectedExecutionException("WPaxos intake unavailable"));
    }
  }

  private Submission submit(Input input) {
    return submit(input, intake);
  }

  private Submission submit(Input input, Semaphore permits) {
    if (!permits.tryAcquire()) {
      return Submission.OVERLOADED;
    }
    var result = runtime.submit(input);
    if (result != Submission.ACCEPTED) {
      permits.release();
    }
    return result;
  }

  private void onEvent(ProtocolEvent<Input, Effect, Result> event, Consumer<Effect> emit) {
    this.emit = emit;
    try {
      switch (event) {
        case ProtocolEvent.Started<Input, Effect, Result> ignored -> {
          waiting = new Replay();
          emit.accept(waiting);
        }
        case ProtocolEvent.Input<Input, Effect, Result> input -> {
          switch (input.value()) {
            case HistoryInput repair -> {
              repair.permits().release();
              if (ready.isDone()) {
                readHistory(repair.incoming());
              }
            }
            case HistoryTick ignored -> historyTick();
            case HistoryLearn repair -> historyLearns.addLast(repair.incoming());
            case ReadOwnerActivity observation -> {
              historyIntake.release();
              captureOwnerActivity(observation);
            }
            case CheckApplied check -> {
              historyIntake.release();
              check.result().complete(ready.isDone() && checkReference(check.prefixes()));
            }
            default -> deferred.addLast(input.value());
          }
        }
        case ProtocolEvent.EffectCompleted<Input, Effect, Result> done -> completed(done);
        case ProtocolEvent.Stopped<Input, Effect, Result> ignored ->
            throw new IllegalStateException("WPaxos process stops with abort");
      }
      while (waiting == null && (!deferred.isEmpty() || !historyLearns.isEmpty())) {
        if (!historyLearns.isEmpty() && (serveHistoryLearn || deferred.isEmpty())) {
          historyLearnIntake.release();
          var repair = historyLearns.removeFirst();
          incoming(repair.from(), repair.packet());
          serveHistoryLearn = false;
        } else {
          Input input = deferred.removeFirst();
          if (!(input instanceof Tick)) {
            intake.release();
          }
          handle(input);
          serveHistoryLearn = true;
        }
      }
      if (waiting == null && ready.isDone()) {
        drive();
      }
      if (history != null) {
        pumpHistory();
      }
      applyNext();
      progress = sampleProgress();
    } finally {
      this.emit = null;
    }
  }

  private Progress sampleProgress() {
    return new Progress(
        ready.isDone(),
        keysOwned,
        recent.size(),
        moves,
        acquisitions,
        adaptiveAcquisitions,
        localRequests,
        requests,
        phaseOneStarted,
        acquisitions,
        phaseOneNanos,
        historyPositions,
        historyFetches,
        journal.size(),
        applied,
        journal.size(),
        proposalCommitCount,
        proposalCommitNanos,
        commitExecutionCount,
        commitExecutionNanos,
        phaseTwo.started,
        phaseTwo.initialSends,
        phaseTwo.sends,
        phaseTwo.retransmits,
        phaseTwo.suppressed,
        phaseTwo.remoteSends,
        phaseTwo.expansions,
        phaseTwo.expansionNanos,
        phaseTwo.completed,
        phaseTwo.completionNanos,
        phaseTwo.alternative,
        phaseTwo.preemptions,
        p1PreferredStarts,
        p1Expansions,
        p1ExpansionNanos,
        p1PreferredCompleted,
        p1ExpandedCompleted,
        p1RetryRounds,
        p1Retries,
        p1Abandoned,
        p1Preempted,
        p1Prepares,
        p1Pages,
        p1FirstAccess,
        p1Failover,
        p1HistoryRecovery,
        p1EventsDropped);
  }

  private void handle(Input input) {
    switch (input) {
      case Incoming incoming -> incoming(incoming.from(), incoming.packet());
      case Request request -> {
        var session = session(request.key());
        if (!request.canAcquire() && session.object.activeBallot() == null) {
          request
              .reply()
              .completeExceptionally(new OwnershipException("WPaxos owner is elsewhere", false));
        } else {
          session.queued.addLast(request);
          session.wantsOwner |= request.canAcquire() && session.object.activeBallot() == null;
          work.add(request.key());
        }
      }
      case Save save -> snapshot = save;
      case Tick ignored -> tick();
      case ReadFrontier read -> {
        var byKey = new HashMap<Integer, List<Integer>>();
        for (var entry : journal) {
          byKey
              .computeIfAbsent(entry.key(), ignored -> new ArrayList<>())
              .add(((Decision) entry.record()).value().slot());
        }
        byKey.replaceAll((key, slots) -> slots.stream().sorted().toList());
        read.result().complete(Map.copyOf(byKey));
      }
      default -> throw new IllegalStateException("WPaxos history input reached consensus intake");
    }
  }

  private void completed(ProtocolEvent.EffectCompleted<Input, Effect, Result> done) {
    if (done.effect() instanceof Send send) {
      sends.get(send.destination()).remove(send.packet());
      return;
    }
    if (done.effect() instanceof Capture cut) {
      capturing = null;
      if (done.failure() == null) {
        cut.request().reply().complete(null);
      } else {
        cut.request().reply().completeExceptionally(done.failure());
      }
      return;
    }
    if (done.failure() != null) {
      throw new IllegalStateException("WPaxos I/O failed", done.failure());
    }
    switch (done.effect()) {
      case Replay ignored -> {
        replay(((Replayed) done.result()).records());
        restartHistoryOffset = journal.size();
        waiting = null;
        ready.complete(null);
        scheduleTick();
        scheduleHistoryTick();
      }
      case Sync sync -> {
        if (waiting != sync) {
          throw new IllegalStateException("Unexpected WPaxos durability completion");
        }
        waiting = null;
        sequence++;
        sync.after().run();
      }
      case Apply apply -> {
        if (applying != apply || prefixes[apply.key()] + 1 != apply.slot()) {
          throw new IllegalStateException("Unexpected WPaxos execution completion");
        }
        applying = null;
        prefixes[apply.key()] = apply.slot();
        applied++;
        var session = session(apply.key());
        var assignment = session.assigned.remove(apply.slot());
        if (assignment != null) {
          commitExecutionCount++;
          commitExecutionNanos += clock.nanoTime() - assignment.committed;
          var request = assignment.request;
          var result = (Applied) done.result();
          if (result.failure() == null) {
            request.reply().complete(result.result());
          } else {
            request.reply().completeExceptionally(result.failure());
          }
        }
        if (session.object.committed() == apply.slot()) {
          applyKeys.remove(apply.key());
        }
      }
      default -> throw new IllegalStateException("Unexpected WPaxos effect");
    }
  }

  private void fence(WpaxosStored record, Runnable after) {
    if (waiting != null) {
      throw new IllegalStateException("Overlapping WPaxos WAL fences");
    }
    waiting = new Sync(record, after);
    emit.accept(waiting);
  }

  private void incoming(NodeId from, WpaxosPacket packet) {
    switch (packet) {
      case WpaxosPacket.ObjectMessage object -> message(from, object.key(), object.message());
      case WpaxosPacket.Move move -> {
        var target = session(move.key());
        if (move.owner().owner().equals(from)
            && move.owner().equals(target.object.ownerHint())
            && !target.object.campaigning()
            && target.object.activeBallot() == null) {
          target.wantsOwner = true;
          target.moveIn = true;
          target.requestedBy = from;
          work.add(move.key());
        }
      }
      default -> throw new IllegalStateException("WPaxos history message reached consensus intake");
    }
  }

  // This path reads only decisions already installed after their durable completion.
  private void readHistory(Incoming incoming) {
    var from = incoming.from();
    switch (incoming.packet()) {
      case WpaxosPacket.ReadHistory read -> {
        WpaxosPacket.Slot slot = null;
        if (read.after() < journal.size()) {
          var entry = journal.get(read.after());
          slot = new WpaxosPacket.Slot(entry.key(), ((Decision) entry.record()).value().slot());
        }
        send(from, new WpaxosPacket.History(read.after(), slot));
      }
      case WpaxosPacket.History entry -> {
        if (history != null
            && history.peer().equals(from)
            && history.advertise(entry, clock.nanoTime())) {
          historyPositions++;
        }
      }
      case WpaxosPacket.ObjectMessage object
          when object.message() instanceof PaxosMessage.Fetch fetch -> {
        var existing = objects[object.key()];
        var decision = existing == null ? null : existing.object.decision(fetch.slot());
        if (decision != null) {
          send(
              from, new WpaxosPacket.ObjectMessage(object.key(), new PaxosMessage.Learn(decision)));
        }
      }
      default -> throw new IllegalStateException("Unexpected WPaxos history message");
    }
  }

  private void message(NodeId from, int key, PaxosMessage message) {
    var session = session(key);
    session.object.receive(from, message);
    updateHint(session);
  }

  private void updateHint(ObjectSession session) {
    var owner = session.object.ownerHint();
    if (owner == null) {
      hints.remove(session.key);
    } else {
      hints.put(session.key, owner);
    }
  }

  private void drive() {
    long now = clock.nanoTime();
    for (var iterator = work.iterator(); waiting == null && iterator.hasNext(); ) {
      var session = session(iterator.next());
      var object = session.object;
      expire(session, now);
      if (object.campaigning()) {
        continue;
      }
      if (session.wantsOwner
          && object.activeBallot() == null
          && campaigns < settings.window()
          && now - session.campaignAt >= 0) {
        session.startCampaign(now);
        continue;
      }
      if (object.needsRecovery()) {
        if (!object.pending()) {
          session.replicationAt = now;
        }
        object.recoverOne();
      }
      if (waiting == null && object.nextProposalSlot() > 0 && !session.queued.isEmpty()) {
        var request = session.queued.removeFirst();
        int slot = object.nextProposalSlot();
        if (!object.pending()) {
          session.replicationAt = now;
        }
        session.assigned.put(slot, new Assigned(request, now));
        observeDemand(session, request, now);
        object.propose(slot, request.command());
      }
      if (!session.wantsOwner
          && !object.needsRecovery()
          && !object.pending()
          && session.queued.isEmpty()
          && session.assigned.isEmpty()) {
        iterator.remove();
      }
    }
  }

  private void tick() {
    long now = clock.nanoTime();
    for (int key : work) {
      var session = session(key);
      if (session.object.campaigning() && now - session.campaignUntil >= 0) {
        session.campaignEvent("abandoned", now, ++p1Abandoned);
        session.retryPending = true;
        session.object.abandonCampaign();
        campaigns--;
        session.campaignAt = now + randomDelay();
        if (session.moveIn) {
          session.moveIn = false;
          session.requestedBy = null;
          session.wantsOwner = session.queued.stream().anyMatch(Request::canAcquire);
        }
      } else if (session.object.campaigning()) {
        session.retryCampaign(now);
      } else {
        session.object.retransmit(now - session.replicationAt >= settings.retryMin());
      }
    }
    recent.removeIf(key -> {
      var session = session(key);
      return session.object.activeBallot() == null
          || now - session.lastUsed >= settings.demandWindow();
    });
    scheduleTick();
  }

  private void historyTick() {
    long now = clock.nanoTime();
    if (ready.isDone()) {
      if (history != null && history.stalled(now, settings.retryMax())) {
        finishHistory();
      }
      if (history == null) {
        NodeId peer = historyPeers.get(historyPeer);
        historyPeer = (historyPeer + 1) % historyPeers.size();
        int cursor = histories.get(peer);
        // Check one suffix for recent decisions, then resume prefix verification immediately.
        // A replay count can include later decisions while an older peer position is missing.
        scanningSuffix = restartHistoryOffset > cursor;
        historySource = peer;
        history =
            new WpaxosHistory(
                peer,
                scanningSuffix ? restartHistoryOffset : cursor,
                settings.window(),
                now,
                2 * settings.heartbeat());
        restartHistoryOffset = 0;
      } else {
        history.retry(now, 2 * settings.heartbeat());
      }
    }
    scheduleHistoryTick();
  }

  private void scheduleHistoryTick() {
    timers.schedule(
        settings.heartbeat(),
        () -> {
          if (runtime.submit(new HistoryTick()) == Submission.OVERLOADED) {
            abort(new RejectedExecutionException("WPaxos history timer intake full"));
          }
        });
  }

  private void pumpHistory() {
    var scan = history;
    scan.pump(
        clock.nanoTime(),
        slot -> session(slot.key()).object.decision(slot.slot()) != null,
        packet -> {
          if (packet instanceof WpaxosPacket.ObjectMessage && send(scan.peer(), packet)) {
            historyFetches++;
          } else if (packet instanceof WpaxosPacket.ReadHistory) {
            send(scan.peer(), packet);
          }
        });
    if (scan.finished()) {
      finishHistory();
    }
  }

  private void finishHistory() {
    if (!scanningSuffix) {
      histories.put(history.peer(), history.cursor());
    }
    history = null;
    historySource = null;
  }

  private void scheduleTick() {
    timers.schedule(
        settings.heartbeat(),
        () -> {
          if (runtime.submit(new Tick()) == Submission.OVERLOADED) {
            abort(new RejectedExecutionException("WPaxos timer intake full"));
          }
        });
  }

  private void expire(ObjectSession session, long now) {
    session.queued.removeIf(request -> {
      if (now - request.until() < 0) {
        return false;
      }
      request
          .reply()
          .completeExceptionally(new OwnershipException("WPaxos owner unavailable", false));
      return true;
    });
    session
        .assigned
        .entrySet()
        .removeIf(entry -> {
          if (now - entry.getValue().request.until() < 0) {
            return false;
          }
          entry
              .getValue()
              .request
              .reply()
              .completeExceptionally(
                  new OwnershipException("WPaxos decision timed out, outcome unknown", true));
          return true;
        });
    if (session.queued.isEmpty() && !session.moveIn) {
      session.wantsOwner = false;
      session.retryPending = false;
    }
  }

  private void observeDemand(ObjectSession session, Request request, long now) {
    if (ownerRequests != null) {
      ownerRequests.putIfAbsent(request.command().requestId(), new OwnerRequest(session.key, now));
    }
    requests++;
    var localRegion = quorum.region(local);
    if (request.origin().equals(localRegion)) {
      localRequests++;
    }
    session.lastUsed = now;
    recent.add(session.key);
    if (session.demand == null) {
      session.demand = new WpaxosDemand(policy);
    }
    RegionId target =
        session.demand.observe(request.command().requestId(), request.origin(), localRegion, now);
    if (target != null && now - session.nextMove >= 0) {
      moves++;
      session.nextMove = now + settings.transferCooldown();
      NodeId candidate =
          quorum.nodes(target).get(Math.floorMod(session.key, quorum.nodes(target).size()));
      ownershipEvent(
          "requested", "adaptive", session, local, candidate, session.object.activeBallot(), -1);
      send(candidate, new WpaxosPacket.Move(session.key, session.object.activeBallot()));
    }
  }

  private void ownershipEvent(
      String event,
      String reason,
      ObjectSession session,
      NodeId source,
      NodeId target,
      PaxosRecord.Ballot ballot,
      long elapsed) {
    var entry = LOG.atInfo();
    if (elapsed >= 0) {
      entry
          .addKeyValue("p1StartMono", session.campaignStart)
          .addKeyValue("p1ElapsedNs", elapsed)
          .addKeyValue("p1Preferred", session.preferred ? 1 : 0)
          .addKeyValue("p1ExpansionNs", session.expandedAfter);
    }
    entry
        .addKeyValue("event", event)
        .addKeyValue("reason", reason)
        .addKeyValue("mono", clock.nanoTime())
        .addKeyValue("key", session.key)
        .addKeyValue("source", source == null ? -1 : source.value())
        .addKeyValue("target", target.value())
        .addKeyValue("targetRegion", quorum.region(target).value())
        .addKeyValue("ballot", ballot.counter())
        .addKeyValue("ballotOwner", ballot.owner().value())
        .log("wpaxos_ownership");
  }

  private void applyNext() {
    if (!ready.isDone() || applying != null || capturing != null) {
      return;
    }
    if (snapshot != null) {
      capturing = new Capture(snapshot, prefixes.clone(), sequence);
      snapshot = null;
      emit.accept(capturing);
      return;
    }
    while (!applyKeys.isEmpty()) {
      int key = applyKeys.getFirst();
      int slot = prefixes[key] + 1;
      var decision = session(key).object.decision(slot);
      if (decision != null) {
        applyKeys.removeFirst();
        applyKeys.add(key);
        applying = new Apply(key, slot, decision.value().command());
        emit.accept(applying);
        return;
      }
      applyKeys.removeFirst();
    }
  }

  private boolean send(NodeId to, WpaxosPacket packet) {
    var outstanding = sends.computeIfAbsent(to, ignored -> new HashSet<>());
    if (outstanding.size() < sendSlots && outstanding.add(packet)) {
      emit.accept(new Send(to, packet));
      return true;
    }
    return false;
  }

  private void replay(List<WpaxosStored> records) {
    if (recovery.sequence > records.size()) {
      throw new IllegalStateException("WPaxos snapshot extends beyond the WAL");
    }
    for (var record : records) {
      if (record instanceof WpaxosStored.Transition entry) {
        var session = session(entry.key());
        if (entry.record() instanceof Decision decision
            && session.object.decision(decision.value().slot()) == null) {
          journal.add(entry);
          applyKeys.add(entry.key());
        }
        session.object.restore(entry.record());
      }
      sequence++;
      if (sequence == recovery.sequence) {
        for (int key = 0; key < prefixes.length; key++) {
          if (prefixes[key] != 0
              && (objects[key] == null || prefixes[key] > objects[key].object.committed())) {
            throw new IllegalStateException("Missing WPaxos snapshot decision evidence");
          }
        }
      }
    }
    for (int prefix : prefixes) {
      applied += prefix;
    }
  }

  private ObjectSession session(int key) {
    Objects.checkIndex(key, objects.length);
    if (objects[key] == null) {
      objects[key] = new ObjectSession(key);
    }
    return objects[key];
  }

  private int keyIndex(KvCommand command) {
    String name = command.key();
    if (!name.startsWith("key-")) {
      throw new IllegalArgumentException("Invalid WPaxos key");
    }
    int key = Integer.parseInt(name.substring(4));
    if (key < 0 || key >= objects.length || !BenchmarkData.key(key).equals(name)) {
      throw new IllegalArgumentException("Unknown WPaxos key");
    }
    return key;
  }

  private long randomDelay() {
    return random.nextLong(settings.retryMin(), settings.retryMax());
  }
}
