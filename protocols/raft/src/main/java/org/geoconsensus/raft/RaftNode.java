package org.geoconsensus.raft;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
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
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.random.RandomGenerator;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.common.runtime.ConsensusReplica;
import org.geoconsensus.common.runtime.ProtocolEvent;
import org.geoconsensus.common.runtime.ProtocolRuntime;
import org.geoconsensus.common.runtime.ProtocolRuntime.Submission;
import org.geoconsensus.common.time.MonotonicClock;
import org.geoconsensus.common.time.TimerScheduler;
import org.geoconsensus.raft.RaftMessage.Append;
import org.geoconsensus.raft.RaftMessage.Appended;
import org.geoconsensus.raft.RaftMessage.RequestVote;
import org.geoconsensus.raft.RaftMessage.TimeoutNow;
import org.geoconsensus.raft.RaftMessage.Vote;
import org.geoconsensus.raft.RaftRecord.Entry;
import org.geoconsensus.statemachine.KvStateMachine;
import org.geoconsensus.storage.DurableStore;
import org.geoconsensus.transport.PeerTransport;
import org.slf4j.LoggerFactory;

/**
 * A fixed-membership Raft core with injected asynchronous storage, timers, transport and KV
 * execution.
 */
public final class RaftNode implements ConsensusReplica<RaftMessage> {
  private static final org.slf4j.Logger LOG = LoggerFactory.getLogger(RaftNode.class);
  public static final int REPLICATION_WINDOW = 4;
  public static final int MAX_REPLICATION_WINDOW = 64;

  public record Timing(
      long heartbeatNanos,
      long electionMinNanos,
      long electionMaxNanos,
      long initialElectionNanos) {
    public Timing(long heartbeatNanos, long electionMinNanos, long electionMaxNanos) {
      this(heartbeatNanos, electionMinNanos, electionMaxNanos, 0);
    }

    public Timing {
      if (heartbeatNanos <= 0
          || heartbeatNanos >= electionMinNanos
          || electionMinNanos >= electionMaxNanos
          || initialElectionNanos < 0) {
        throw new IllegalArgumentException("Invalid Raft timer range");
      }
    }
  }

  /** Local progress at an event-loop boundary. This view does not participate in consensus. */
  public record Progress(
      long term,
      NodeId leader,
      int committed,
      int applied,
      int lastIndex,
      long proposalCommitCount,
      long proposalCommitNanos,
      long commitExecutionCount,
      long commitExecutionNanos)
      implements ConsensusReplica.Progress {}

  /** Per-node mean one-way delays and the optional benchmark startup gate. */
  public record GeographicLeadership(Map<NodeId, Double> scores, BooleanSupplier enabled) {
    public GeographicLeadership {
      scores = Map.copyOf(scores);
      Objects.requireNonNull(enabled);
      if (scores.values().stream().anyMatch(score -> !Double.isFinite(score) || score < 0)) {
        throw new IllegalArgumentException("Invalid geographic leadership score");
      }
    }
  }

  /** A proposal needs a leader. After leadership loss its outcome may be unknown. */
  public static final class LeadershipException extends ConsensusReplica.LeadershipException {
    private LeadershipException(String message, boolean outcomeUnknown) {
      super(message, outcomeUnknown);
    }
  }

  private enum Role {
    FOLLOWER,
    CANDIDATE,
    LEADER
  }

  private sealed interface Input {}

  private record Peer(NodeId from, RaftMessage message) implements Input {}

  private record Proposal(KvCommand command, CompletableFuture<KvResult> reply) implements Input {}

  private record Timeout(long generation) implements Input {}

  private record SnapshotRequest(Path path, CompletableFuture<Void> reply) implements Input {}

  private sealed interface Effect {}

  private record Recover() implements Effect {}

  private interface DurableContinuation {
    void resume(Consumer<Effect> emit);
  }

  private record Sync(List<RaftRecord> records, DurableContinuation after) implements Effect {}

  private record Send(NodeId destination, RaftMessage message) implements Effect {
    Lane lane() {
      return new Lane(destination, message.getClass());
    }
  }

  private record Apply(int index, Entry entry) implements Effect {}

  private record Capture(SnapshotRequest request, RaftSnapshot.Frontier frontier)
      implements Effect {}

  private record Lane(NodeId destination, Class<? extends RaftMessage> kind) {}

  private sealed interface Result {}

  private record Replayed(List<RaftRecord> records) implements Result {}

  private record Applied(KvResult result, IllegalArgumentException invalid) implements Result {}

  private static final class PendingProposal {
    private final CompletableFuture<KvResult> reply;
    private final long proposed;
    private long committed;

    PendingProposal(CompletableFuture<KvResult> reply, long proposed) {
      this.reply = reply;
      this.proposed = proposed;
    }
  }

  private record PendingAppend(Append message, long started) {}

  private record Transfer(NodeId target, int lastIndex, long started, boolean triggered) {}

  private static final class FollowerProgress {
    private int match;
    private int next;
    private boolean probing = true;
    private Long lastProof;
    private final Map<Long, PendingAppend> pending = new LinkedHashMap<>();

    FollowerProgress(int next) {
      this.next = next;
    }
  }

  private final NodeId id;
  private final List<NodeId> peers;
  private final int majority;
  private final int replicationWindow;
  private final TimerScheduler timers;
  private final MonotonicClock clock;
  private final RandomGenerator random;
  private final Timing timing;
  private final GeographicLeadership geographic;
  private final List<NodeId> betterLeaders;
  private final ProtocolRuntime<Input, Effect, Result> runtime;
  private final CompletableFuture<Void> ready = new CompletableFuture<>();
  private final Semaphore intake;
  private final Semaphore clientSlots;
  private final Semaphore snapshotSlot = new Semaphore(1);
  private final RaftSnapshot.Frontier restored;
  private final Set<CompletableFuture<?>> waiters = ConcurrentHashMap.newKeySet();
  private final Map<KvCommand, CompletableFuture<KvResult>> pendingCommands =
      new ConcurrentHashMap<>();

  // The event loop publishes this routing hint to the RPC handlers.
  private volatile NodeId leaderHint;
  private volatile Progress progress = new Progress(0, null, 0, 0, 0, 0, 0, 0, 0);

  // All state below is owned by the protocol event loop.
  private final List<Entry> log = new ArrayList<>();
  private final ArrayDeque<Input> deferred = new ArrayDeque<>();
  private final Set<NodeId> votes = new HashSet<>();
  private final Map<NodeId, FollowerProgress> followers = new HashMap<>();
  private final Map<Lane, Set<RaftMessage>> sends = new HashMap<>();
  private final Map<Integer, PendingProposal> proposals = new HashMap<>();
  private Role role = Role.FOLLOWER;
  private long term;
  private NodeId votedFor;
  private int commitIndex;
  private int lastApplied;
  private long proposalCommitCount;
  private long proposalCommitNanos;
  private long commitExecutionCount;
  private long commitExecutionNanos;
  private Apply applying;
  private long walSequence;
  private SnapshotRequest snapshotRequest;
  private Capture capturing;
  private Effect waiting;
  private TimerScheduler.Timer timer;
  private long timerGeneration;
  private long requestId;
  private Transfer transfer;
  private long nextOptimization;

  /**
   * The supplied state machine starts at genesis and is owned by the execution executor after
   * construction. As with the event loop, the execution executor must enqueue work without
   * blocking.
   */
  public RaftNode(
      NodeId id,
      List<NodeId> members,
      Executor eventLoop,
      Executor execution,
      TimerScheduler timers,
      RandomGenerator random,
      Timing timing,
      DurableStore<RaftRecord> store,
      PeerTransport<RaftMessage> transport,
      KvStateMachine stateMachine,
      int capacity) {
    this(
        id,
        members,
        eventLoop,
        execution,
        timers,
        random,
        timing,
        store,
        transport,
        new RaftSnapshot.Restored(new RaftSnapshot.Frontier(0, 0, 0), stateMachine),
        capacity);
  }

  /** Restores the supplied cut after checking it against the retained durable log. */
  public RaftNode(
      NodeId id,
      List<NodeId> members,
      Executor eventLoop,
      Executor execution,
      TimerScheduler timers,
      RandomGenerator random,
      Timing timing,
      DurableStore<RaftRecord> store,
      PeerTransport<RaftMessage> transport,
      RaftSnapshot.Restored recovery,
      int capacity) {
    this(
        id,
        members,
        eventLoop,
        execution,
        timers,
        random,
        timing,
        store,
        transport,
        recovery,
        capacity,
        System::nanoTime);
  }

  public RaftNode(
      NodeId id,
      List<NodeId> members,
      Executor eventLoop,
      Executor execution,
      TimerScheduler timers,
      RandomGenerator random,
      Timing timing,
      DurableStore<RaftRecord> store,
      PeerTransport<RaftMessage> transport,
      RaftSnapshot.Restored recovery,
      int capacity,
      MonotonicClock clock) {
    this(
        id,
        members,
        eventLoop,
        execution,
        timers,
        random,
        timing,
        store,
        transport,
        recovery,
        capacity,
        clock,
        REPLICATION_WINDOW);
  }

  public RaftNode(
      NodeId id,
      List<NodeId> members,
      Executor eventLoop,
      Executor execution,
      TimerScheduler timers,
      RandomGenerator random,
      Timing timing,
      DurableStore<RaftRecord> store,
      PeerTransport<RaftMessage> transport,
      RaftSnapshot.Restored recovery,
      int capacity,
      MonotonicClock clock,
      int replicationWindow) {
    this(
        id,
        members,
        eventLoop,
        execution,
        timers,
        random,
        timing,
        store,
        transport,
        recovery,
        capacity,
        clock,
        replicationWindow,
        null);
  }

  public RaftNode(
      NodeId id,
      List<NodeId> members,
      Executor eventLoop,
      Executor execution,
      TimerScheduler timers,
      RandomGenerator random,
      Timing timing,
      DurableStore<RaftRecord> store,
      PeerTransport<RaftMessage> transport,
      RaftSnapshot.Restored recovery,
      int capacity,
      MonotonicClock clock,
      int replicationWindow,
      GeographicLeadership geographic) {
    this.id = Objects.requireNonNull(id);
    List<NodeId> membership = List.copyOf(members);
    if (!membership.contains(id)
        || Set.copyOf(membership).size() != membership.size()
        || capacity <= 0
        || replicationWindow < 1
        || replicationWindow > MAX_REPLICATION_WINDOW) {
      throw new IllegalArgumentException("Invalid Raft membership or capacity");
    }
    this.peers = membership.stream().filter(peer -> !peer.equals(id)).toList();
    this.replicationWindow = replicationWindow;
    this.majority = membership.size() / 2 + 1;
    this.timers = Objects.requireNonNull(timers);
    this.clock = Objects.requireNonNull(clock);
    this.random = Objects.requireNonNull(random);
    this.timing = Objects.requireNonNull(timing);
    this.geographic = geographic;
    if (geographic == null) {
      betterLeaders = List.of();
    } else {
      if (!geographic.scores().keySet().equals(Set.copyOf(membership))) {
        throw new IllegalArgumentException("Geographic scores must cover the fixed membership");
      }
      var preference =
          Comparator.comparingDouble((NodeId n) -> geographic.scores().get(n))
              .thenComparingInt(NodeId::value);
      betterLeaders =
          peers.stream()
              .filter(peer -> preference.compare(peer, id) < 0)
              .sorted(preference)
              .toList();
    }
    Objects.requireNonNull(execution);
    Objects.requireNonNull(store);
    Objects.requireNonNull(transport);
    restored = recovery.frontier;
    var stateMachine = recovery.machine;
    intake = new Semaphore(capacity);
    clientSlots = new Semaphore(capacity);
    // Peer/client events reserve intake slots even if deferred behind disk. Timers use a spare
    // slot.
    runtime =
        new ProtocolRuntime<>(
            eventLoop,
            this::onEvent,
            effect ->
                switch (effect) {
                  case Recover ignored -> store.replay().thenApply(Replayed::new);
                  case Sync sync ->
                      store.appendAllAndSync(sync.records()).thenApply(ignored -> null);
                  case Send send ->
                      transport.send(send.destination(), send.message()).thenApply(ignored -> null);
                  case Apply apply ->
                      CompletableFuture.supplyAsync(() -> execute(stateMachine, apply), execution);
                  case Capture capture ->
                      CompletableFuture.supplyAsync(
                          () -> {
                            try {
                              RaftSnapshot.publish(
                                  capture.request().path(), capture.frontier(), stateMachine);
                            } catch (IOException cause) {
                              throw new UncheckedIOException(cause);
                            }
                            return null;
                          },
                          execution);
                },
            Math.incrementExact(capacity),
            Math.addExact(
                Math.multiplyExact(
                    peers.size(), 2 * replicationWindow + (geographic == null ? 2 : 3)),
                4));
    runtime
        .termination()
        .whenComplete((ignored, failure) -> {
          if (failure != null) {
            ready.completeExceptionally(failure);
            failWaiters(failure);
          }
        });
  }

  public void start() {
    runtime.start();
  }

  public CompletionStage<Void> ready() {
    return ready.minimalCompletionStage();
  }

  public CompletionStage<Void> termination() {
    return runtime.termination();
  }

  public ProtocolRuntime.Status status() {
    return runtime.status();
  }

  /** Ends this incarnation so outstanding I/O completions cannot resume it. */
  public void abort(Throwable cause) {
    runtime.abort(cause);
  }

  /** The transport maps rejection to an intake failure. */
  public Submission receive(NodeId from, RaftMessage message) {
    if (!peers.contains(from)) {
      throw new IllegalArgumentException("Message from outside Raft peers: " + from);
    }
    return submit(new Peer(from, Objects.requireNonNull(message)));
  }

  public Progress progress() {
    return progress;
  }

  /** Advisory leader ID based on this term's AppendEntries or a successful local election. */
  public NodeId leaderHint() {
    return leaderHint;
  }

  /**
   * Submits to the local leader. A leadership change can leave the outcome unknown. A caller can
   * retry the same logical command, and should use an async continuation for blocking reply work.
   */
  public CompletionStage<KvResult> propose(KvCommand command) {
    Objects.requireNonNull(command);
    // An RPC deadline can expire while the original command still awaits a durable quorum.
    // Share that proposal only for an exact retry. Conflicting request IDs go through execution.
    var pending = pendingCommands.get(command);
    if (pending != null) {
      return pending.minimalCompletionStage();
    }
    if (!clientSlots.tryAcquire()) {
      pending = pendingCommands.get(command);
      if (pending != null) {
        return pending.minimalCompletionStage();
      }
      return CompletableFuture.failedStage(new RejectedExecutionException("Raft proposals full"));
    }
    var reply = new CompletableFuture<KvResult>();
    pending = pendingCommands.putIfAbsent(command, reply);
    if (pending != null) {
      clientSlots.release();
      return pending.minimalCompletionStage();
    }
    waiters.add(reply);
    reply.whenComplete((result, failure) -> {
      pendingCommands.remove(command, reply);
      waiters.remove(reply);
      clientSlots.release();
    });
    Submission submission = submit(new Proposal(command, reply));
    if (submission != Submission.ACCEPTED) {
      reply.completeExceptionally(new RejectedExecutionException("Raft intake: " + submission));
    }
    return reply.minimalCompletionStage();
  }

  /** Publishes one consistent local cut on request. Call outside the measurement window. */
  public CompletionStage<Void> snapshot(Path path) {
    Objects.requireNonNull(path);
    if (!snapshotSlot.tryAcquire()) {
      return CompletableFuture.failedStage(
          new RejectedExecutionException("Snapshot already pending"));
    }
    var reply = new CompletableFuture<Void>();
    waiters.add(reply);
    reply.whenComplete((result, failure) -> {
      waiters.remove(reply);
      snapshotSlot.release();
    });
    Submission submission = submit(new SnapshotRequest(path, reply));
    if (submission != Submission.ACCEPTED) {
      reply.completeExceptionally(new RejectedExecutionException("Snapshot intake: " + submission));
    }
    return reply.minimalCompletionStage();
  }

  private Submission submit(Input input) {
    if (!intake.tryAcquire()) {
      return Submission.OVERLOADED;
    }
    Submission submission = runtime.submit(input);
    if (submission != Submission.ACCEPTED) {
      intake.release();
    }
    return submission;
  }

  private void onEvent(ProtocolEvent<Input, Effect, Result> event, Consumer<Effect> emit) {
    try {
      switch (event) {
        case ProtocolEvent.Started<Input, Effect, Result> ignored -> {
          waiting = new Recover();
          emit.accept(waiting);
        }
        case ProtocolEvent.Input<Input, Effect, Result> input -> {
          if (waiting == null) {
            handle(input.value(), emit);
          } else {
            deferred.addLast(input.value());
          }
        }
        case ProtocolEvent.EffectCompleted<Input, Effect, Result> completion ->
            completed(completion, emit);
        case ProtocolEvent.Stopped<Input, Effect, Result> ignored ->
            throw new IllegalStateException("Raft lifecycle ends with abort");
      }
      var last = progress;
      if (last.term() != term
          || !Objects.equals(last.leader(), leaderHint)
          || last.committed() != commitIndex
          || last.applied() != lastApplied
          || last.lastIndex() != log.size()) {
        progress =
            new Progress(
                term,
                leaderHint,
                commitIndex,
                lastApplied,
                log.size(),
                proposalCommitCount,
                proposalCommitNanos,
                commitExecutionCount,
                commitExecutionNanos);
      }
    } catch (RuntimeException cause) {
      if (timer != null) {
        timer.cancel();
      }
      throw cause;
    }
  }

  private void failWaiters(Throwable cause) {
    waiters.forEach(reply -> reply.completeExceptionally(cause));
  }

  private void handle(Input input, Consumer<Effect> emit) {
    if (!(input instanceof Timeout)) {
      intake.release();
    }
    switch (input) {
      case Timeout timeout -> {
        if (timeout.generation() == timerGeneration) {
          if (role == Role.LEADER) {
            replicateAll(emit, true);
            evaluateTransfer(emit);
            resetTimer();
          } else {
            startElection(emit);
          }
        }
      }
      case Peer peer -> handlePeer(peer, emit);
      case SnapshotRequest request -> {
        snapshotRequest = request;
        applyCommitted(emit);
      }
      case Proposal proposal -> {
        if (role != Role.LEADER) {
          proposal
              .reply()
              .completeExceptionally(new LeadershipException("Local node is not leader", false));
        } else if (transfer != null) {
          proposal
              .reply()
              .completeExceptionally(
                  new LeadershipException("Raft leadership transfer in progress", false));
        } else {
          appendProposals(proposal, emit);
        }
      }
    }
  }

  private void completed(
      ProtocolEvent.EffectCompleted<Input, Effect, Result> event, Consumer<Effect> emit) {
    if (event.effect() instanceof Send send) {
      sends.get(send.lane()).remove(send.message());
      if (send.message() instanceof Append && role == Role.LEADER) {
        replicate(send.destination(), followers.get(send.destination()), emit, false);
      }
      return;
    }
    if (event.effect() instanceof Capture capture) {
      if (capture != capturing) {
        throw new IllegalStateException("Unexpected Raft snapshot completion");
      }
      capturing = null;
      if (event.failure() == null) {
        capture.request().reply().complete(null);
      } else {
        capture.request().reply().completeExceptionally(event.failure());
      }
      applyCommitted(emit);
      return;
    }
    if (event.failure() != null) {
      throw new IllegalStateException("Raft I/O failed", event.failure());
    }
    if (event.effect() instanceof Apply apply) {
      if (apply != applying || apply.index() != lastApplied + 1) {
        throw new IllegalStateException("Unexpected Raft execution completion");
      }
      applying = null;
      lastApplied = apply.index();
      var result = (Applied) event.result();
      var proposal = proposals.remove(lastApplied);
      if (proposal != null) {
        commitExecutionCount++;
        commitExecutionNanos += clock.nanoTime() - proposal.committed;
        if (result.invalid() == null) {
          proposal.reply.complete(result.result());
        } else {
          proposal.reply.completeExceptionally(result.invalid());
        }
      }
      applyCommitted(emit);
      return;
    }
    if (event.effect() != waiting) {
      throw new IllegalStateException("Unexpected Raft durable completion");
    }
    waiting = null;
    switch (event.effect()) {
      case Recover ignored -> {
        replay(((Replayed) event.result()).records());
        if (walSequence == 0 && timing.initialElectionNanos() > 0) {
          scheduleTimer(timing.initialElectionNanos());
        } else {
          resetTimer();
        }
        ready.complete(null);
      }
      case Sync sync -> {
        sync.records().forEach(this::install);
        sync.after().resume(emit);
      }
      default -> throw new IllegalStateException("Expected Raft durable effect");
    }
    while (waiting == null && !deferred.isEmpty()) {
      handle(deferred.removeFirst(), emit);
    }
  }

  private void sync(RaftRecord record, DurableContinuation after, Consumer<Effect> emit) {
    waiting = new Sync(List.of(record), after);
    emit.accept(waiting);
  }

  private void replay(List<RaftRecord> records) {
    if (restored.sequence() > records.size()) {
      throw new IllegalStateException("Raft snapshot is beyond the retained WAL");
    }
    for (RaftRecord record : records) {
      install(record);
      if (walSequence == restored.sequence()) {
        if (restored.index() > log.size() || termAt(restored.index()) != restored.term()) {
          throw new IllegalStateException("Raft snapshot frontier does not match the retained WAL");
        }
        commitIndex = lastApplied = restored.index();
      }
    }
  }

  private void install(RaftRecord record) {
    if (record.term() < term
        || (record.term() == term && votedFor != null && !votedFor.equals(record.votedFor()))
        || (record.votedFor() != null
            && !record.votedFor().equals(id)
            && !peers.contains(record.votedFor()))) {
      throw new IllegalStateException("Invalid Raft durable term or vote");
    }
    if (record.entry() != null) {
      int index = record.index();
      if (index <= commitIndex
          || index > log.size() + 1
          || termAt(index - 1) > record.entry().term()) {
        throw new IllegalStateException("Invalid Raft durable log replacement");
      }
      log.subList(index - 1, log.size()).clear();
      log.add(record.entry());
    }
    term = record.term();
    votedFor = record.votedFor();
    walSequence = Math.incrementExact(walSequence);
  }

  private void handlePeer(Peer peer, Consumer<Effect> emit) {
    RaftMessage message = peer.message();
    if (message instanceof TimeoutNow trigger) {
      // Unlike an ordinary Raft message, this prompt has no authority outside the leader's term.
      if (geographic != null
          && role == Role.FOLLOWER
          && trigger.term() == term
          && peer.from().equals(leaderHint)
          && log.size() == trigger.lastIndex()
          && termAt(trigger.lastIndex()) == trigger.lastTerm()) {
        startElection(emit);
      }
      return;
    }
    if (message.term() > term) {
      stepDown();
      sync(
          new RaftRecord(message.term(), null, 0, null),
          next -> {
            // A higher term alone does not reset a follower's existing election timeout.
            handlePeer(peer, next);
          },
          emit);
      return;
    }
    switch (message) {
      case RequestVote request -> onVoteRequest(peer.from(), request, emit);
      case Vote vote -> {
        if (role == Role.CANDIDATE && vote.term() == term && vote.granted()) {
          votes.add(peer.from());
          tryElect(emit);
        }
      }
      case Append append -> onAppend(peer.from(), append, emit);
      case Appended reply -> onAppended(peer.from(), reply, emit);
      case TimeoutNow ignored -> throw new AssertionError("Election prompt handled before terms");
    }
  }

  private void startElection(Consumer<Effect> emit) {
    role = Role.CANDIDATE;
    leaderHint = null;
    votes.clear();
    resetTimer();
    sync(
        new RaftRecord(Math.incrementExact(term), id, 0, null),
        next -> {
          votes.add(id);
          var request = new RequestVote(term, log.size(), termAt(log.size()));
          for (NodeId peer : peers) {
            send(peer, request, next);
          }
          tryElect(next);
        },
        emit);
  }

  private void onVoteRequest(NodeId from, RequestVote request, Consumer<Effect> emit) {
    long lastTerm = termAt(log.size());
    boolean fresh =
        request.lastTerm() > lastTerm
            || (request.lastTerm() == lastTerm && request.lastIndex() >= log.size());
    if (request.term() < term || !fresh || (votedFor != null && !votedFor.equals(from))) {
      send(from, new Vote(term, false), emit);
    } else if (votedFor == null) {
      sync(new RaftRecord(term, from, 0, null), next -> grantVote(from, next), emit);
    } else {
      grantVote(from, emit);
    }
  }

  private void grantVote(NodeId from, Consumer<Effect> emit) {
    resetTimer();
    send(from, new Vote(term, true), emit);
  }

  private void tryElect(Consumer<Effect> emit) {
    if (votes.size() < majority) {
      return;
    }
    role = Role.LEADER;
    leaderHint = id;
    nextOptimization = clock.nanoTime() + timing.electionMaxNanos();
    int nextIndex = Math.incrementExact(log.size());
    for (NodeId peer : peers) {
      followers.put(peer, new FollowerProgress(nextIndex));
    }
    resetTimer();
    replicateAll(emit, true);
    appendLocally(nextIndex, new Entry(term, null), emit);
  }

  private void stepDown() {
    boolean wasLeader = role == Role.LEADER;
    if (transfer != null) {
      finishTransfer("stepped_down", clock.nanoTime());
    }
    role = Role.FOLLOWER;
    leaderHint = null;
    followers.clear();
    votes.clear();
    for (var proposal : proposals.values()) {
      proposal.reply.completeExceptionally(
          new LeadershipException("Raft leadership lost, outcome unknown", true));
    }
    proposals.clear();
    if (wasLeader) {
      resetTimer();
    }
  }

  private void appendProposals(Proposal first, Consumer<Effect> emit) {
    // Only contiguous local proposals can share this fence. Stop at a peer, timer, or
    // snapshot event so no dependent transition observes an unsynced log or a stale term.
    var records = new ArrayList<RaftRecord>();
    addProposal(first, records);
    while (deferred.peekFirst() instanceof Proposal next) {
      deferred.removeFirst();
      intake.release();
      addProposal(next, records);
    }
    waiting =
        new Sync(
            List.copyOf(records),
            next -> {
              advanceCommit(next);
              replicateAll(next, false);
            });
    emit.accept(waiting);
  }

  private void addProposal(Proposal proposal, List<RaftRecord> records) {
    int index = Math.incrementExact(Math.addExact(log.size(), records.size()));
    proposals.put(index, new PendingProposal(proposal.reply(), clock.nanoTime()));
    records.add(new RaftRecord(term, votedFor, index, new Entry(term, proposal.command())));
  }

  private void appendLocally(int index, Entry entry, Consumer<Effect> emit) {
    sync(
        new RaftRecord(term, votedFor, index, entry),
        next -> {
          advanceCommit(next);
          replicateAll(next, false);
        },
        emit);
  }

  private void onAppend(NodeId from, Append append, Consumer<Effect> emit) {
    if (append.term() < term) {
      send(from, new Appended(term, append.term(), append.requestId(), false), emit);
      return;
    }
    if (role == Role.LEADER) {
      throw new IllegalStateException("Two Raft leaders in the same term");
    }
    if (role == Role.CANDIDATE) {
      stepDown();
    }
    leaderHint = from;
    resetTimer();
    if (append.previousIndex() > log.size()) {
      send(
          from, new Appended(term, append.term(), append.requestId(), false, log.size() + 1), emit);
      return;
    }
    if (termAt(append.previousIndex()) != append.previousTerm()) {
      send(from, new Appended(term, append.term(), append.requestId(), false), emit);
      return;
    }
    int matched = append.lastMatchedIndex();
    Entry entry = append.entry();
    if (entry != null && (matched > log.size() || termAt(matched) != entry.term())) {
      var appends = new ArrayList<Append>();
      var records = new ArrayList<RaftRecord>();
      appends.add(append);
      records.add(new RaftRecord(term, votedFor, matched, entry));
      Append previous = append;
      while (deferred.peekFirst() instanceof Peer peer
          && peer.from().equals(from)
          && peer.message() instanceof Append next
          && next.term() == term
          && next.entry() != null
          && next.previousIndex() == previous.lastMatchedIndex()
          && next.previousTerm() == previous.entry().term()) {
        deferred.removeFirst();
        intake.release();
        records.add(new RaftRecord(term, votedFor, next.lastMatchedIndex(), next.entry()));
        appends.add(next);
        previous = next;
      }
      waiting =
          new Sync(
              List.copyOf(records),
              next -> appends.forEach(accepted -> acknowledgeAppend(from, accepted, next)));
      emit.accept(waiting);
    } else {
      if (entry != null && !entry.equals(log.get(matched - 1))) {
        throw new IllegalStateException("Different Raft entries at the same index and term");
      }
      acknowledgeAppend(from, append, emit);
    }
  }

  private void acknowledgeAppend(NodeId from, Append append, Consumer<Effect> emit) {
    commitIndex = Math.max(commitIndex, Math.min(append.leaderCommit(), append.lastMatchedIndex()));
    send(from, new Appended(term, append.term(), append.requestId(), true), emit);
    applyCommitted(emit);
  }

  private void onAppended(NodeId from, Appended reply, Consumer<Effect> emit) {
    if (role != Role.LEADER || reply.term() != term || reply.requestTerm() != term) {
      return;
    }
    FollowerProgress progress = followers.get(from);
    PendingAppend pending = progress.pending.get(reply.requestId());
    if (pending == null) {
      return;
    }
    Append request = pending.message();
    if (reply.success()) {
      progress.match = Math.max(progress.match, request.lastMatchedIndex());
      progress
          .pending
          .values()
          .removeIf(item -> item.message().lastMatchedIndex() <= progress.match);
      if (geographic != null
          && (progress.lastProof == null || pending.started() - progress.lastProof > 0)) {
        progress.lastProof = pending.started();
      }
      progress.next = Math.max(progress.next, Math.incrementExact(progress.match));
      progress.probing = false;
      advanceCommit(emit);
    } else {
      progress.pending.clear();
      // Short-log hints skip absent entries. The next probe still has to verify its prefix.
      int backtrack =
          reply.nextIndexHint() == 0
              ? request.previousIndex()
              : Math.min(request.previousIndex(), reply.nextIndexHint());
      progress.next =
          progress.probing
              ? Math.max(progress.match + 1, backtrack)
              : Math.incrementExact(progress.match);
      progress.probing = true;
    }
    replicate(from, progress, emit, false);
    if (transfer != null && transfer.target().equals(from)) {
      continueTransfer(clock.nanoTime(), emit);
    }
  }

  private void evaluateTransfer(Consumer<Effect> emit) {
    if (geographic == null) {
      return;
    }
    long now = clock.nanoTime();
    if (transfer == null
        && now - nextOptimization >= 0
        && termAt(commitIndex) == term
        && !betterLeaders.isEmpty()
        && geographic.enabled().getAsBoolean()) {
      for (NodeId peer : betterLeaders) {
        if (recentProof(followers.get(peer), now)) {
          transfer = new Transfer(peer, log.size(), now, false);
          logTransfer("started", now);
          break;
        }
      }
    }
    if (transfer != null) {
      continueTransfer(now, emit);
    }
  }

  private boolean recentProof(FollowerProgress follower, long now) {
    return follower.lastProof != null && now - follower.lastProof < timing.electionMinNanos();
  }

  private void continueTransfer(long now, Consumer<Effect> emit) {
    FollowerProgress follower = followers.get(transfer.target());
    if (now - transfer.started() >= timing.electionMinNanos()) {
      finishTransfer("deadline", now);
    } else if (!recentProof(follower, now)) {
      finishTransfer("target_unavailable", now);
    } else if (!transfer.triggered()
        && follower.match == transfer.lastIndex()
        && send(transfer.target(), new TimeoutNow(term, transfer.lastIndex(), term), emit)) {
      transfer = new Transfer(transfer.target(), transfer.lastIndex(), transfer.started(), true);
      logTransfer("triggered", now);
    }
  }

  private void finishTransfer(String event, long now) {
    logTransfer(event, now);
    transfer = null;
    nextOptimization = now + timing.electionMaxNanos();
  }

  private void logTransfer(String event, long now) {
    LOG.atInfo()
        .addKeyValue("event", event)
        .addKeyValue("mono", now)
        .addKeyValue("node", id.value())
        .addKeyValue("target", transfer.target().value())
        .addKeyValue("term", term)
        .addKeyValue("lastIndex", transfer.lastIndex())
        .addKeyValue("elapsedNs", now - transfer.started())
        .addKeyValue("leaderScoreMs", geographic.scores().get(id))
        .addKeyValue("targetScoreMs", geographic.scores().get(transfer.target()))
        .log("raft_transfer");
  }

  private void advanceCommit(Consumer<Effect> emit) {
    // The local log contains only synced records. Other match indexes come from Raft replies.
    var replicated = new ArrayList<Integer>(peers.size() + 1);
    replicated.add(log.size());
    for (NodeId peer : peers) {
      replicated.add(followers.get(peer).match);
    }
    replicated.sort(null);
    int index = replicated.get(replicated.size() - majority);
    if (index > commitIndex && termAt(index) == term) {
      long now = clock.nanoTime();
      for (int position = commitIndex + 1; position <= index; position++) {
        var proposal = proposals.get(position);
        if (proposal != null) {
          proposal.committed = now;
          proposalCommitCount++;
          proposalCommitNanos += now - proposal.proposed;
        }
      }
      commitIndex = index;
      applyCommitted(emit);
    }
  }

  private void applyCommitted(Consumer<Effect> emit) {
    if (applying != null || capturing != null) {
      return;
    }
    if (snapshotRequest != null) {
      capturing =
          new Capture(
              snapshotRequest,
              new RaftSnapshot.Frontier(lastApplied, termAt(lastApplied), walSequence));
      snapshotRequest = null;
      emit.accept(capturing);
    } else if (lastApplied < commitIndex) {
      applying = new Apply(lastApplied + 1, log.get(lastApplied));
      emit.accept(applying);
    }
  }

  private static Applied execute(KvStateMachine machine, Apply apply) {
    try {
      KvCommand command = apply.entry().command();
      return new Applied(command == null ? null : machine.apply(command), null);
    } catch (IllegalArgumentException invalid) {
      return new Applied(null, invalid);
    }
  }

  private void replicateAll(Consumer<Effect> emit, boolean heartbeat) {
    for (NodeId peer : peers) {
      replicate(peer, followers.get(peer), emit, heartbeat);
    }
  }

  private void replicate(
      NodeId peer, FollowerProgress progress, Consumer<Effect> emit, boolean heartbeat) {
    if (heartbeat && !progress.pending.isEmpty()) {
      // Retry the oldest unconfirmed prefix even when newer requests or receipts are lost.
      send(peer, progress.pending.values().iterator().next().message(), emit);
    }
    int window = progress.probing ? 1 : replicationWindow;
    while (progress.pending.size() < window && progress.next <= log.size()) {
      if (!sendAppend(peer, progress, log.get(progress.next - 1), emit)) {
        return;
      }
      progress.next = Math.incrementExact(progress.next);
    }
    if (progress.pending.isEmpty() && heartbeat) {
      sendAppend(peer, progress, null, emit);
    }
  }

  private boolean sendAppend(
      NodeId peer, FollowerProgress progress, Entry entry, Consumer<Effect> emit) {
    int previous = progress.next - 1;
    long sequence = Math.incrementExact(requestId);
    var append = new Append(term, sequence, previous, termAt(previous), entry, commitIndex);
    if (!send(peer, append, emit)) {
      return false;
    }
    requestId = sequence;
    progress.pending.put(
        sequence, new PendingAppend(append, geographic == null ? 0 : clock.nanoTime()));
    return true;
  }

  private boolean send(NodeId destination, RaftMessage message, Consumer<Effect> emit) {
    var send = new Send(destination, message);
    var inFlight = sends.computeIfAbsent(send.lane(), ignored -> new HashSet<>());
    int capacity = message instanceof Append || message instanceof Appended ? replicationWindow : 1;
    if (inFlight.size() == capacity || !inFlight.add(message)) {
      return false;
    }
    emit.accept(send);
    return true;
  }

  private long termAt(int index) {
    return index == 0 ? 0 : log.get(index - 1).term();
  }

  private void resetTimer() {
    scheduleTimer(
        role == Role.LEADER
            ? timing.heartbeatNanos()
            : random.nextLong(timing.electionMinNanos(), timing.electionMaxNanos()));
  }

  private void scheduleTimer(long delay) {
    if (timer != null) {
      timer.cancel();
    }
    long generation = timerGeneration = Math.incrementExact(timerGeneration);
    timer =
        timers.schedule(
            delay,
            () -> {
              if (runtime.submit(new Timeout(generation)) == Submission.OVERLOADED) {
                abort(new RejectedExecutionException("Raft timer intake full"));
              }
            });
  }
}
