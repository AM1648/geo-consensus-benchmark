package org.geoconsensus.paxos;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeMap;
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
import org.geoconsensus.paxos.PaxosMessage.Accept;
import org.geoconsensus.paxos.PaxosMessage.Accepted;
import org.geoconsensus.paxos.PaxosMessage.Fetch;
import org.geoconsensus.paxos.PaxosMessage.Heartbeat;
import org.geoconsensus.paxos.PaxosMessage.Learn;
import org.geoconsensus.paxos.PaxosMessage.Page;
import org.geoconsensus.paxos.PaxosMessage.Preempted;
import org.geoconsensus.paxos.PaxosMessage.Prepare;
import org.geoconsensus.paxos.PaxosRecord.Acceptance;
import org.geoconsensus.paxos.PaxosRecord.Ballot;
import org.geoconsensus.paxos.PaxosRecord.Decision;
import org.geoconsensus.paxos.PaxosRecord.Promise;
import org.geoconsensus.paxos.PaxosRecord.Value;
import org.geoconsensus.statemachine.KvStateMachine;
import org.geoconsensus.storage.DurableStore;
import org.geoconsensus.transport.PeerTransport;

/** Stable-leader Multi-Paxos with interchangeable cardinality quorum policies. */
public final class PaxosNode implements ConsensusReplica<PaxosMessage> {
  public record Timing(long heartbeat, long electionMin, long electionMax, long initialElection) {
    public Timing {
      if (heartbeat <= 0
          || heartbeat >= electionMin
          || electionMin >= electionMax
          || initialElection < 0) {
        throw new IllegalArgumentException("Invalid Paxos timer range");
      }
    }
  }

  public record Progress(
      Ballot ballot,
      NodeId leader,
      int committed,
      int applied,
      int lastIndex,
      String decidedTail,
      long phaseOneCount,
      long phaseOneNanos,
      long phaseTwoCount,
      long phaseTwoNanos,
      long proposalCommitCount,
      long proposalCommitNanos,
      long commitExecutionCount,
      long commitExecutionNanos)
      implements ConsensusReplica.Progress {
    @Override
    public long term() {
      return ballot == null ? 0 : ballot.counter();
    }

    @Override
    public NodeId ballotOwner() {
      return ballot == null ? null : ballot.owner();
    }
  }

  public static final class LeadershipException extends ConsensusReplica.LeadershipException {
    private LeadershipException(String message, boolean outcomeUnknown) {
      super(message, outcomeUnknown);
    }
  }

  private enum Role {
    FOLLOWER,
    CAMPAIGNING,
    LEADER
  }

  private sealed interface Input {}

  private record Peer(NodeId from, PaxosMessage message) implements Input {}

  private record Proposal(KvCommand command, CompletableFuture<KvResult> reply) implements Input {}

  private record Tick() implements Input {}

  private record Snapshot(Path path, CompletableFuture<Void> reply) implements Input {}

  private sealed interface Effect {}

  private record Replay() implements Effect {}

  private record Sync(PaxosRecord record, Consumer<Consumer<Effect>> after) implements Effect {}

  private record Send(NodeId destination, PaxosMessage message) implements Effect {}

  private record Apply(Decision decision) implements Effect {}

  private record Capture(Snapshot request, PaxosSnapshot.Frontier frontier) implements Effect {}

  private sealed interface Result {}

  private record Replayed(List<PaxosRecord> records) implements Result {}

  private record Applied(KvResult result, IllegalArgumentException failure) implements Result {}

  private static final class Campaign {
    private final Map<NodeId, Integer> cursors = new HashMap<>();
    private final TreeMap<Integer, Value> adopted = new TreeMap<>();
    private int complete;
  }

  private record ProposalState(Value value, Set<NodeId> votes, long started) {}

  private static final class Client {
    private final CompletableFuture<KvResult> reply;
    private final long proposed;
    private long committed;

    private Client(CompletableFuture<KvResult> reply, long proposed) {
      this.reply = reply;
      this.proposed = proposed;
    }
  }

  private final NodeId id;
  private final Set<NodeId> members;
  private final List<NodeId> peers;
  private final PaxosQuorums quorums;
  private final Timing timing;
  private final int window;
  private final int sendSlots;
  private final TimerScheduler timers;
  private final MonotonicClock clock;
  private final RandomGenerator random;
  private final PaxosSnapshot.Restored recovery;
  private final BooleanSupplier campaignEnabled;
  private final ProtocolRuntime<Input, Effect, Result> runtime;
  private final Semaphore intake;
  private final Semaphore clientSlots;
  private final Semaphore snapshotSlot = new Semaphore(1);
  private final Set<CompletableFuture<?>> waiters = ConcurrentHashMap.newKeySet();
  private final Map<KvCommand, CompletableFuture<KvResult>> pendingCommands =
      new ConcurrentHashMap<>();
  private final CompletableFuture<Void> ready = new CompletableFuture<>();

  private final ArrayDeque<Input> deferred = new ArrayDeque<>();
  private final TreeMap<Integer, Value> accepted = new TreeMap<>();
  private final TreeMap<Integer, Decision> decisions = new TreeMap<>();
  private final Map<Integer, ProposalState> active = new TreeMap<>();
  private final Map<Integer, Client> clients = new HashMap<>();
  private final Map<NodeId, Set<PaxosMessage>> sends = new HashMap<>();
  private final Set<NodeId> prepared = new HashSet<>();
  private Role role = Role.FOLLOWER;
  private Ballot promised;
  private Ballot highestSeen;
  private Ballot leadership;
  private int prepareCursor;
  private Campaign campaign;
  private PaxosMessage.CampaignProbe electionProbe;
  private final Set<NodeId> electionSupport = new HashSet<>();
  private TreeMap<Integer, Value> adopted = new TreeMap<>();
  private Effect waiting;
  private Apply applying;
  private Snapshot snapshot;
  private Capture capturing;
  private long sequence;
  private long nextCampaign;
  private long proposalCommitCount;
  private long proposalCommitNanos;
  private long commitExecutionCount;
  private long commitExecutionNanos;
  private int committed;
  private int applied;
  private int recoverThrough;
  private int nextSlot;
  private long campaignStarted;
  private long phaseOneCount;
  private long phaseOneNanos;
  private long phaseTwoCount;
  private long phaseTwoNanos;
  private int reportedDecisions;
  private volatile Progress progress =
      new Progress(null, null, 0, 0, 0, "", 0, 0, 0, 0, 0, 0, 0, 0);
  private volatile NodeId leaderHint;

  public PaxosNode(
      NodeId id,
      List<NodeId> members,
      PaxosQuorums quorums,
      Executor eventLoop,
      Executor execution,
      TimerScheduler timers,
      MonotonicClock clock,
      RandomGenerator random,
      Timing timing,
      DurableStore<PaxosRecord> store,
      PeerTransport<PaxosMessage> transport,
      PaxosSnapshot.Restored recovery,
      int capacity,
      int window,
      BooleanSupplier campaignEnabled) {
    this.id = Objects.requireNonNull(id);
    this.members = Set.copyOf(members);
    if (!this.members.contains(id)
        || this.members.size() != members.size()
        || quorums.members() != members.size()
        || capacity < 1
        || window < 1
        || window > 64) {
      throw new IllegalArgumentException("Invalid Paxos membership or capacity");
    }
    this.peers = members.stream().filter(peer -> !peer.equals(id)).toList();
    this.quorums = quorums;
    this.timers = timers;
    this.clock = clock;
    this.random = random;
    this.timing = timing;
    this.recovery = recovery;
    this.campaignEnabled = Objects.requireNonNull(campaignEnabled);
    this.window = window;
    sendSlots = 2 * window + 8;
    intake = new Semaphore(capacity);
    clientSlots = new Semaphore(capacity);
    runtime =
        new ProtocolRuntime<>(
            eventLoop,
            this::onEvent,
            effect ->
                switch (effect) {
                  case Replay ignored -> store.replay().thenApply(Replayed::new);
                  case Sync fence -> store.appendAndSync(fence.record()).thenApply(ignored -> null);
                  case Send send ->
                      transport.send(send.destination(), send.message()).thenApply(ignored -> null);
                  case Apply apply ->
                      CompletableFuture.supplyAsync(
                          () -> execute(recovery.machine, apply), execution);
                  case Capture capture ->
                      CompletableFuture.supplyAsync(
                          () -> {
                            try {
                              PaxosSnapshot.publish(
                                  capture.request().path(), capture.frontier(), recovery.machine);
                            } catch (IOException failure) {
                              throw new UncheckedIOException(failure);
                            }
                            return null;
                          },
                          execution);
                },
            Math.incrementExact(capacity),
            Math.addExact(Math.multiplyExact(peers.size(), sendSlots), 4));
    runtime
        .termination()
        .whenComplete((ignored, failure) -> {
          if (failure != null) {
            ready.completeExceptionally(failure);
            waiters.forEach(reply -> reply.completeExceptionally(failure));
          }
        });
  }

  public void start() {
    runtime.start();
  }

  public void abort(Throwable failure) {
    runtime.abort(failure);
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

  public Progress progress() {
    return progress;
  }

  public NodeId leaderHint() {
    return leaderHint;
  }

  public Submission receive(NodeId from, PaxosMessage message) {
    if (!members.contains(from) || id.equals(from)) {
      throw new IllegalArgumentException("Invalid Paxos sender");
    }
    return submit(new Peer(from, Objects.requireNonNull(message)));
  }

  public CompletionStage<KvResult> propose(KvCommand command) {
    Objects.requireNonNull(command);
    // An exact retry can use the original proposal's durable result without taking another slot.
    var pending = pendingCommands.get(command);
    if (pending != null) {
      return pending.minimalCompletionStage();
    }
    if (!clientSlots.tryAcquire()) {
      pending = pendingCommands.get(command);
      if (pending != null) {
        return pending.minimalCompletionStage();
      }
      return CompletableFuture.failedStage(
          new RejectedExecutionException("Paxos client capacity is full"));
    }
    var reply = new CompletableFuture<KvResult>();
    pending = pendingCommands.putIfAbsent(command, reply);
    if (pending != null) {
      clientSlots.release();
      return pending.minimalCompletionStage();
    }
    track(reply);
    reply.whenComplete((ignored, failure) -> {
      pendingCommands.remove(command, reply);
      clientSlots.release();
    });
    if (submit(new Proposal(command, reply)) != Submission.ACCEPTED) {
      reply.completeExceptionally(new RejectedExecutionException("Paxos intake unavailable"));
    }
    return reply.minimalCompletionStage();
  }

  public CompletionStage<Void> snapshot(Path path) {
    Objects.requireNonNull(path);
    if (!snapshotSlot.tryAcquire()) {
      return CompletableFuture.failedStage(
          new RejectedExecutionException("Paxos snapshot pending"));
    }
    var reply = new CompletableFuture<Void>();
    track(reply);
    reply.whenComplete((ignored, failure) -> snapshotSlot.release());
    if (submit(new Snapshot(path, reply)) != Submission.ACCEPTED) {
      reply.completeExceptionally(new RejectedExecutionException("Paxos intake unavailable"));
    }
    return reply.minimalCompletionStage();
  }

  private void track(CompletableFuture<?> reply) {
    waiters.add(reply);
    reply.whenComplete((ignored, failure) -> waiters.remove(reply));
  }

  private Submission submit(Input input) {
    if (!intake.tryAcquire()) {
      return Submission.OVERLOADED;
    }
    Submission result = runtime.submit(input);
    if (result != Submission.ACCEPTED) {
      intake.release();
    }
    return result;
  }

  private void onEvent(ProtocolEvent<Input, Effect, Result> event, Consumer<Effect> emit) {
    switch (event) {
      case ProtocolEvent.Started<Input, Effect, Result> ignored -> {
        waiting = new Replay();
        emit.accept(waiting);
      }
      case ProtocolEvent.Input<Input, Effect, Result> input -> deferred.addLast(input.value());
      case ProtocolEvent.EffectCompleted<Input, Effect, Result> done -> completed(done, emit);
      case ProtocolEvent.Stopped<Input, Effect, Result> ignored ->
          throw new IllegalStateException("Paxos lifecycle ends with abort");
    }
    while (waiting == null && !deferred.isEmpty()) {
      Input next = deferred.removeFirst();
      if (!(next instanceof Tick)) {
        intake.release();
      }
      handle(next, emit);
    }
    if (waiting == null && role == Role.LEADER) {
      recoverNext(emit);
    }
    applyNext(emit);
    publishProgress();
  }

  private void handle(Input input, Consumer<Effect> emit) {
    switch (input) {
      case Tick ignored -> tick(emit);
      case Peer peer -> handlePeer(peer, emit);
      case Snapshot request -> snapshot = request;
      case Proposal proposal -> {
        if (role != Role.LEADER) {
          proposal
              .reply()
              .completeExceptionally(new LeadershipException("Local node is not leader", false));
        } else if (!hasExecutionRoom(nextSlot) || nextSlot <= recoverThrough) {
          proposal
              .reply()
              .completeExceptionally(
                  new RejectedExecutionException("Paxos execution window is full"));
        } else {
          int slot = nextSlot++;
          clients.put(slot, new Client(proposal.reply(), clock.nanoTime()));
          begin(slot, proposal.command(), emit);
        }
      }
    }
  }

  private void completed(
      ProtocolEvent.EffectCompleted<Input, Effect, Result> done, Consumer<Effect> emit) {
    switch (done.effect()) {
      case Send send -> sends.get(send.destination()).remove(send.message());
      case Capture capture -> {
        if (capture != capturing) {
          throw new IllegalStateException("Unexpected Paxos snapshot completion");
        }
        capturing = null;
        if (done.failure() == null) {
          capture.request().reply().complete(null);
        } else {
          capture.request().reply().completeExceptionally(done.failure());
        }
      }
      case Apply apply -> {
        ensureSuccess(done);
        if (apply != applying || apply.decision().value().slot() != applied + 1) {
          throw new IllegalStateException("Unexpected Paxos application completion");
        }
        applying = null;
        applied++;
        Client client = clients.remove(applied);
        if (client != null) {
          Applied result = (Applied) done.result();
          commitExecutionCount++;
          commitExecutionNanos += clock.nanoTime() - client.committed;
          if (result.failure() == null) {
            client.reply.complete(result.result());
          } else {
            client.reply.completeExceptionally(result.failure());
          }
        }
      }
      case Replay ignored -> {
        ensureSuccess(done);
        replay(((Replayed) done.result()).records());
        waiting = null;
        long delay =
            sequence == 0 && timing.initialElection() > 0
                ? timing.initialElection()
                : electionDelay();
        nextCampaign = clock.nanoTime() + delay;
        scheduleTick(Math.min(timing.heartbeat(), delay));
        ready.complete(null);
      }
      case Sync fence -> {
        ensureSuccess(done);
        if (waiting != fence) {
          throw new IllegalStateException("Unexpected Paxos WAL completion");
        }
        install(fence.record());
        waiting = null;
        fence.after().accept(emit);
      }
    }
  }

  private static void ensureSuccess(ProtocolEvent.EffectCompleted<Input, Effect, Result> done) {
    if (done.failure() != null) {
      throw new IllegalStateException("Paxos I/O failed", done.failure());
    }
  }

  private void sync(PaxosRecord record, Consumer<Consumer<Effect>> after, Consumer<Effect> emit) {
    if (waiting != null) {
      throw new IllegalStateException("Overlapping Paxos WAL fences");
    }
    waiting = new Sync(record, after);
    emit.accept(waiting);
  }

  private void replay(List<PaxosRecord> records) {
    if (recovery.frontier.sequence() > records.size()) {
      throw new IllegalStateException("Paxos snapshot extends beyond the WAL");
    }
    for (PaxosRecord record : records) {
      install(record);
      if (sequence == recovery.frontier.sequence() && committed < recovery.frontier.slot()) {
        throw new IllegalStateException("Paxos snapshot prefix is missing durable decisions");
      }
    }
    applied = recovery.frontier.slot();
    highestSeen = promised;
    for (Decision decision : decisions.values()) {
      Ballot ballot = decision.value().ballot();
      if (compare(ballot, highestSeen) > 0) {
        highestSeen = ballot;
      }
    }
  }

  private void install(PaxosRecord record) {
    switch (record) {
      case Promise promise -> {
        requireMember(promise.ballot());
        if (compare(promise.ballot(), promised) <= 0) {
          throw new IllegalStateException("Paxos promise must advance");
        }
        promised = promise.ballot();
        prepareCursor = -1;
      }
      case Acceptance acceptance -> {
        Value value = acceptance.value();
        if (!value.ballot().equals(promised)) {
          throw new IllegalStateException("Paxos acceptance without matching durable promise");
        }
        validateAcceptance(value);
        accepted.put(value.slot(), value);
      }
      case Decision decision -> {
        validateDecision(decision);
        var previous = decisions.putIfAbsent(decision.value().slot(), decision);
        if (previous != null && !sameCommand(previous.value(), decision.value())) {
          throw new IllegalStateException("Conflicting Paxos decisions");
        }
        while (decisions.containsKey(committed + 1)) {
          committed++;
        }
      }
    }
    sequence++;
  }

  private void validateAcceptance(Value value) {
    var previous = accepted.get(value.slot());
    var chosen = decisions.get(value.slot());
    if ((previous != null
            && previous.ballot().equals(value.ballot())
            && !sameCommand(previous, value))
        || (chosen != null && !sameCommand(chosen.value(), value))) {
      throw new IllegalStateException("Conflicting Paxos acceptance");
    }
  }

  private void validateDecision(Decision decision) {
    requireMember(decision.value().ballot());
    if (decision.voters().size() != quorums.phaseTwo() || !members.containsAll(decision.voters())) {
      throw new IllegalArgumentException("Invalid Paxos Phase 2 evidence");
    }
    var previous = accepted.get(decision.value().slot());
    if (previous != null
        && previous.ballot().compareTo(decision.value().ballot()) >= 0
        && !sameCommand(previous, decision.value())) {
      throw new IllegalStateException("Decision contradicts a same or higher ballot acceptance");
    }
  }

  private void handlePeer(Peer peer, Consumer<Effect> emit) {
    switch (peer.message()) {
      case PaxosMessage.CampaignProbe probe -> {
        if (role != Role.LEADER && (leaderHint == null || clock.nanoTime() - nextCampaign >= 0)) {
          send(peer.from(), new PaxosMessage.CampaignSupport(probe.nonce()), emit);
        }
      }
      case PaxosMessage.CampaignSupport support -> {
        if (electionProbe != null
            && electionProbe.nonce() == support.nonce()
            && clock.nanoTime() - nextCampaign < 0
            && electionSupport.add(peer.from())
            && electionSupport.size() >= quorums.phaseOne()) {
          startCampaign(emit);
        }
      }
      case Prepare request -> prepare(peer.from(), request, emit);
      case Page reply -> page(peer.from(), reply, emit);
      case Preempted reply -> {
        requireMember(reply.promised());
        observe(reply.promised());
      }
      case Accept request -> accept(peer.from(), request.value(), emit);
      case Accepted reply -> vote(peer.from(), reply, emit);
      case Learn reply -> learn(reply.decision(), emit);
      case Heartbeat heartbeat -> heartbeat(peer.from(), heartbeat, emit);
      case Fetch request -> {
        var decision = decisions.get(request.slot());
        if (decision != null) {
          send(peer.from(), new Learn(decision), emit);
        }
      }
    }
  }

  private void startCampaign(Consumer<Effect> emit) {
    retire();
    long counter = highestSeen == null ? 1 : Math.incrementExact(highestSeen.counter());
    Ballot ballot = new Ballot(counter, id);
    highestSeen = ballot;
    leadership = ballot;
    role = Role.CAMPAIGNING;
    campaignStarted = clock.nanoTime();
    deferCampaign();
    sync(
        new Promise(ballot),
        next -> {
          campaign = new Campaign();
          campaign.complete = 1;
          campaign.adopted.putAll(accepted.tailMap(committed, false));
          for (NodeId peer : peers) {
            campaign.cursors.put(peer, committed);
          }
          requestPages(next);
          activate(next);
        },
        emit);
  }

  private void prepare(NodeId from, Prepare request, Consumer<Effect> emit) {
    if (!from.equals(request.ballot().owner())) {
      throw new IllegalArgumentException("Prepare outside ballot ownership");
    }
    int order = compare(request.ballot(), promised);
    if (order < 0) {
      send(from, new Preempted(promised), emit);
    } else if (order == 0) {
      respondPage(from, request, emit);
    } else {
      observe(request.ballot());
      deferCampaign();
      sync(new Promise(request.ballot()), next -> respondPage(from, request, next), emit);
    }
  }

  private void respondPage(NodeId from, Prepare request, Consumer<Effect> emit) {
    if (request.after() != Integer.MAX_VALUE
        && request.after() > prepareCursor
        && compare(request.ballot(), highestSeen) == 0) {
      prepareCursor = request.after();
      deferCampaign();
    }
    // Same-ballot acceptances can exist only after Phase 1 has finished at that owner.
    // Ignore superseded scan retries rather than serializing an invalid Phase 1 page.
    var next = accepted.higherEntry(request.after());
    if (next == null || next.getValue().ballot().compareTo(request.ballot()) < 0) {
      send(
          from,
          new Page(request.ballot(), request.after(), next == null ? null : next.getValue()),
          emit);
    }
  }

  private void requestPages(Consumer<Effect> emit) {
    campaign.cursors.forEach((peer, after) -> send(peer, new Prepare(leadership, after), emit));
  }

  private void page(NodeId from, Page page, Consumer<Effect> emit) {
    if (role == Role.LEADER
        && page.ballot().equals(leadership)
        && page.after() == Integer.MAX_VALUE
        && page.value() == null) {
      prepared.add(from);
      return;
    }
    if (role != Role.CAMPAIGNING
        || !page.ballot().equals(leadership)
        || !Objects.equals(campaign.cursors.get(from), page.after())) {
      return;
    }
    prepared.add(from);
    if (page.value() == null) {
      campaign.cursors.remove(from);
      campaign.complete++;
      deferCampaign();
      activate(emit);
      return;
    }
    Value value = page.value();
    requireMember(value.ballot());
    campaign.adopted.merge(
        value.slot(),
        value,
        (first, second) -> {
          int order = first.ballot().compareTo(second.ballot());
          if (order == 0 && !sameCommand(first, second)) {
            throw new IllegalStateException("Conflicting Phase 1 evidence");
          }
          return order < 0 ? second : first;
        });
    campaign.cursors.put(from, value.slot());
    deferCampaign();
    send(from, new Prepare(leadership, value.slot()), emit);
  }

  private void activate(Consumer<Effect> emit) {
    if (campaign.complete < quorums.phaseOne()) {
      return;
    }
    adopted = campaign.adopted;
    campaign = null;
    role = Role.LEADER;
    phaseOneCount++;
    phaseOneNanos += clock.nanoTime() - campaignStarted;
    leaderHint = id;
    nextSlot = committed + 1;
    recoverThrough = Math.max(lastSlot(adopted), lastSlot(decisions));
    announce(emit);
  }

  private void recoverNext(Consumer<Effect> emit) {
    if (nextSlot <= recoverThrough) {
      while (nextSlot <= recoverThrough && decisions.containsKey(nextSlot)) {
        adopted.remove(nextSlot++);
      }
      if (nextSlot <= recoverThrough && hasExecutionRoom(nextSlot)) {
        int slot = nextSlot++;
        var prior = adopted.remove(slot);
        begin(slot, prior == null ? null : prior.command(), emit);
      }
    }
  }

  private void begin(int slot, KvCommand command, Consumer<Effect> emit) {
    var value = new Value(leadership, slot, command);
    var proposal = new ProposalState(value, new HashSet<>(), clock.nanoTime());
    active.put(slot, proposal);
    validateAcceptance(value);
    sync(
        new Acceptance(value),
        next -> {
          for (NodeId peer : peers) {
            send(peer, new Accept(value), next);
          }
          vote(id, new Accepted(value.ballot(), slot), next);
        },
        emit);
  }

  private void accept(NodeId from, Value value, Consumer<Effect> emit) {
    if (!from.equals(value.ballot().owner())) {
      throw new IllegalArgumentException("Accept outside ballot ownership");
    }
    int order = compare(value.ballot(), promised);
    if (order < 0) {
      send(from, new Preempted(promised), emit);
    } else if (order == 0) {
      var chosen = decisions.get(value.slot());
      if (chosen != null
          && !sameCommand(chosen.value(), value)
          && value.ballot().compareTo(chosen.value().ballot()) < 0) {
        // A learner can know a later decision while its acceptor still holds an older promise.
        send(from, new Learn(chosen), emit);
        return;
      }
      validateAcceptance(value);
      var reply = new Accepted(value.ballot(), value.slot());
      if (value.equals(accepted.get(value.slot()))) {
        send(from, reply, emit);
      } else {
        sync(new Acceptance(value), next -> send(from, reply, next), emit);
      }
    }
    // An Accept without its Prepare will be retried after ballot maintenance.
  }

  private void vote(NodeId from, Accepted reply, Consumer<Effect> emit) {
    if (role != Role.LEADER || !reply.ballot().equals(leadership)) {
      return;
    }
    var proposal = active.get(reply.slot());
    prepared.add(from);
    if (proposal != null
        && proposal.votes().add(from)
        && proposal.votes().size() == quorums.phaseTwo()) {
      var decision = new Decision(proposal.value(), proposal.votes());
      sync(
          decision,
          next -> {
            phaseTwoCount++;
            phaseTwoNanos += clock.nanoTime() - proposal.started();
            settled(decision);
            for (NodeId peer : peers) {
              send(peer, new Learn(decision), next);
            }
          },
          emit);
    }
  }

  private void learn(Decision decision, Consumer<Effect> emit) {
    validateDecision(decision);
    observe(decision.value().ballot());
    var known = decisions.get(decision.value().slot());
    if (known == null && hasExecutionRoom(decision.value().slot())) {
      sync(decision, ignored -> settled(decision), emit);
    } else if (known != null && !sameCommand(known.value(), decision.value())) {
      throw new IllegalStateException("Conflicting learned Paxos decisions");
    }
  }

  private boolean hasExecutionRoom(int slot) {
    return (long) slot - applied <= window;
  }

  private void settled(Decision decision) {
    int slot = decision.value().slot();
    active.remove(slot);
    Client client = clients.get(slot);
    if (client != null) {
      client.committed = clock.nanoTime();
      proposalCommitCount++;
      proposalCommitNanos += client.committed - client.proposed;
    }
  }

  private void heartbeat(NodeId from, Heartbeat heartbeat, Consumer<Effect> emit) {
    if (!from.equals(heartbeat.ballot().owner())) {
      throw new IllegalArgumentException("Heartbeat outside ballot ownership");
    }
    if (compare(heartbeat.ballot(), highestSeen) >= 0) {
      observe(heartbeat.ballot());
      leaderHint = from;
      electionProbe = null;
      electionSupport.clear();
      deferCampaign();
      int through = (int) Math.min(heartbeat.committed(), (long) applied + window);
      for (int slot = committed + 1; slot <= through; slot++) {
        if (!decisions.containsKey(slot)) {
          send(from, new Fetch(slot), emit);
        }
      }
    }
  }

  private void observe(Ballot ballot) {
    if (compare(ballot, highestSeen) > 0) {
      highestSeen = ballot;
      retire();
      deferCampaign();
    }
  }

  private void retire() {
    role = Role.FOLLOWER;
    leadership = null;
    leaderHint = null;
    campaign = null;
    electionProbe = null;
    electionSupport.clear();
    adopted.clear();
    active.clear();
    prepared.clear();
    for (Client client : clients.values()) {
      client.reply.completeExceptionally(
          new LeadershipException("Paxos leadership lost, outcome unknown", true));
    }
    clients.clear();
  }

  private void tick(Consumer<Effect> emit) {
    if (role == Role.LEADER) {
      announce(emit);
      for (var entry : active.values()) {
        for (NodeId peer : peers) {
          if (!entry.votes().contains(peer)) {
            send(peer, new Accept(entry.value()), emit);
          }
        }
      }
    } else if (clock.nanoTime() - nextCampaign >= 0 && campaignEnabled.getAsBoolean()) {
      // Check whether a Phase 1 quorum is willing to hear a campaign before raising a ballot.
      // Isolated replicas cannot churn promises and preempt a healthy leader on reconnection.
      retire();
      deferCampaign();
      electionProbe = new PaxosMessage.CampaignProbe(clock.nanoTime());
      electionSupport.add(id);
      if (quorums.phaseOne() == 1) {
        startCampaign(emit);
      } else {
        peers.forEach(peer -> send(peer, electionProbe, emit));
      }
    } else if (role == Role.CAMPAIGNING) {
      requestPages(emit);
    } else if (electionProbe != null) {
      peers.forEach(peer -> send(peer, electionProbe, emit));
    }
    scheduleTick(timing.heartbeat());
  }

  private void announce(Consumer<Effect> emit) {
    for (NodeId peer : peers) {
      send(peer, new Heartbeat(leadership, committed), emit);
      // A late or restarted acceptor still needs its own durable promise before Phase 2.
      if (!prepared.contains(peer)) {
        send(peer, new Prepare(leadership, Integer.MAX_VALUE), emit);
      }
    }
  }

  private void send(NodeId peer, PaxosMessage message, Consumer<Effect> emit) {
    var outstanding = sends.computeIfAbsent(peer, ignored -> new HashSet<>());
    if (outstanding.size() < sendSlots && outstanding.add(message)) {
      emit.accept(new Send(peer, message));
    }
  }

  private void applyNext(Consumer<Effect> emit) {
    if (applying != null || capturing != null || !ready.isDone()) {
      return;
    }
    if (snapshot != null) {
      capturing = new Capture(snapshot, new PaxosSnapshot.Frontier(applied, sequence));
      snapshot = null;
      emit.accept(capturing);
    } else if (applied < committed) {
      applying = new Apply(decisions.get(applied + 1));
      emit.accept(applying);
    }
  }

  private static Applied execute(KvStateMachine machine, Apply apply) {
    try {
      KvCommand command = apply.decision().value().command();
      return new Applied(command == null ? null : machine.apply(command), null);
    } catch (IllegalArgumentException failure) {
      return new Applied(null, failure);
    }
  }

  private void publishProgress() {
    int last = Math.max(lastSlot(accepted), lastSlot(decisions));
    var previous = progress;
    if (!Objects.equals(previous.ballot(), highestSeen)
        || !Objects.equals(previous.leader(), leaderHint)
        || previous.committed() != committed
        || previous.applied() != applied
        || previous.lastIndex() != last
        || reportedDecisions != decisions.size()) {
      String decidedTail = previous.decidedTail();
      if (reportedDecisions != decisions.size()) {
        var tail = new StringJoiner(",");
        decisions.tailMap(committed, false).keySet().forEach(slot -> tail.add(slot.toString()));
        decidedTail = tail.toString();
        reportedDecisions = decisions.size();
      }
      progress =
          new Progress(
              highestSeen,
              leaderHint,
              committed,
              applied,
              last,
              decidedTail,
              phaseOneCount,
              phaseOneNanos,
              phaseTwoCount,
              phaseTwoNanos,
              proposalCommitCount,
              proposalCommitNanos,
              commitExecutionCount,
              commitExecutionNanos);
    }
  }

  private void scheduleTick(long delay) {
    timers.schedule(
        delay,
        () -> {
          if (runtime.submit(new Tick()) == Submission.OVERLOADED) {
            abort(new RejectedExecutionException("Paxos timer intake full"));
          }
        });
  }

  private void deferCampaign() {
    nextCampaign = clock.nanoTime() + electionDelay();
  }

  private long electionDelay() {
    return random.nextLong(timing.electionMin(), timing.electionMax());
  }

  private void requireMember(Ballot ballot) {
    if (!members.contains(ballot.owner())) {
      throw new IllegalArgumentException("Ballot is outside Paxos membership");
    }
  }

  private static boolean sameCommand(Value first, Value second) {
    return Objects.equals(first.command(), second.command());
  }

  private static int compare(Ballot ballot, Ballot other) {
    return other == null ? 1 : ballot.compareTo(other);
  }

  private static int lastSlot(TreeMap<Integer, ?> slots) {
    return slots.isEmpty() ? 0 : slots.lastKey();
  }
}
