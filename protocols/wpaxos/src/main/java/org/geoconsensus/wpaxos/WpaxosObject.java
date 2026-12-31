package org.geoconsensus.wpaxos;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.paxos.PaxosMessage;
import org.geoconsensus.paxos.PaxosMessage.Accept;
import org.geoconsensus.paxos.PaxosMessage.Accepted;
import org.geoconsensus.paxos.PaxosMessage.Fetch;
import org.geoconsensus.paxos.PaxosMessage.Heartbeat;
import org.geoconsensus.paxos.PaxosMessage.Learn;
import org.geoconsensus.paxos.PaxosMessage.Page;
import org.geoconsensus.paxos.PaxosMessage.Preempted;
import org.geoconsensus.paxos.PaxosMessage.Prepare;
import org.geoconsensus.paxos.PaxosRecord;
import org.geoconsensus.paxos.PaxosRecord.Acceptance;
import org.geoconsensus.paxos.PaxosRecord.Ballot;
import org.geoconsensus.paxos.PaxosRecord.Decision;
import org.geoconsensus.paxos.PaxosRecord.Promise;
import org.geoconsensus.paxos.PaxosRecord.Value;

/** One object stream. Callbacks run on the replica's event loop after its WAL fence. */
final class WpaxosObject {
  interface Output {
    void persist(PaxosRecord record, Runnable synced);

    boolean send(NodeId destination, PaxosMessage message);

    Set<NodeId> available();

    void acquired(Ballot ballot);

    void preempted();

    void learned(Decision decision);
  }

  private static final class PhaseOne {
    Set<NodeId> preferred;
    final Map<NodeId, Integer> cursors = new HashMap<>();
    final Set<NodeId> complete = new HashSet<>();
    final TreeMap<Integer, Value> adopted = new TreeMap<>();
  }

  private static final class Outstanding {
    final Value value;
    final Set<NodeId> votes = new HashSet<>();
    final Set<NodeId> sent = new HashSet<>();
    long started;
    boolean expanded;

    Outstanding(Value value) {
      this.value = value;
    }
  }

  private final PhaseTwo phaseTwo;

  private final int key;
  private final NodeId local;
  private final WpaxosQuorums quorum;
  private final int window;
  private final Output output;
  private final TreeMap<Integer, Value> accepted = new TreeMap<>();
  private final TreeMap<Integer, Decision> decisions = new TreeMap<>();
  private final TreeMap<Integer, Outstanding> pending = new TreeMap<>();
  private Ballot promised;
  private Ballot observed;
  private Ballot campaignBallot;
  private Ballot active;
  private Ballot hint;
  private PhaseOne phaseOne;
  private TreeMap<Integer, Value> adopted;
  private int committed;
  private int nextSlot;
  private int recoverThrough;
  private boolean waiting;

  WpaxosObject(
      int key, NodeId local, WpaxosQuorums quorum, int window, PhaseTwo phaseTwo, Output output) {
    if (window < 1 || window > 64 || !quorum.members().contains(local)) {
      throw new IllegalArgumentException("Invalid WPaxos membership or window");
    }
    BenchmarkData.key(key);
    this.key = key;
    this.local = local;
    this.quorum = quorum;
    this.window = window;
    this.phaseTwo = phaseTwo;
    this.output = output;
  }

  Ballot ownerHint() {
    return hint;
  }

  Ballot activeBallot() {
    return active;
  }

  boolean campaigning() {
    return campaignBallot != null;
  }

  boolean needsRecovery() {
    return active != null && nextSlot <= recoverThrough;
  }

  boolean waiting() {
    return waiting;
  }

  boolean pending() {
    return !pending.isEmpty();
  }

  int committed() {
    return committed;
  }

  Decision decision(int slot) {
    return decisions.get(slot);
  }

  int nextProposalSlot() {
    return active != null && !needsRecovery() && pending.size() < window && !waiting ? nextSlot : 0;
  }

  boolean hasPriorCommands() {
    return committed > 0 || recoverThrough > 0;
  }

  // Local knowledge only. A complete Phase 1 scan can still find prior commands.
  boolean firstBallot() {
    return observed == null;
  }

  void acquire() {
    idle();
    if (active != null || campaignBallot != null) {
      return;
    }
    boolean firstBallot = firstBallot();
    long counter = firstBallot ? 1 : Math.incrementExact(observed.counter());
    var ballot = new Ballot(counter, local);
    campaignBallot = ballot;
    observed = ballot;
    persist(
        new Promise(ballot),
        () -> {
          phaseOne = new PhaseOne();
          phaseOne.adopted.putAll(accepted.tailMap(committed, false));
          phaseOne.complete.add(local);
          for (NodeId peer : quorum.members()) {
            if (!peer.equals(local)) {
              phaseOne.cursors.put(peer, committed);
            }
          }
          phaseOne.preferred = firstBallot ? quorum.preferredPhaseOneTargets(local, key) : null;
          requestPages(false);
          activate();
        });
  }

  void abandonCampaign() {
    idle();
    if (campaignBallot != null) {
      campaignBallot = null;
      phaseOne = null;
    }
  }

  void retransmit(boolean alternatePair) {
    idle();
    if (phaseOne != null) {
      requestPages(alternatePair);
    } else if (active != null) {
      for (Outstanding proposal : pending.values()) {
        sendAccepts(proposal, false, alternatePair);
      }
    }
  }

  void announce(NodeId destination) {
    if (active != null) {
      output.send(destination, new Heartbeat(active, committed));
    }
  }

  void recoverOne() {
    idle();
    if (!needsRecovery() || pending.size() >= window) {
      return;
    }
    while (nextSlot <= recoverThrough && decisions.containsKey(nextSlot)) {
      adopted.remove(nextSlot++);
    }
    if (nextSlot <= recoverThrough) {
      var prior = adopted.remove(nextSlot);
      begin(prior == null ? null : prior.command());
    }
  }

  void propose(int slot, KvCommand command) {
    idle();
    if (slot < 1 || slot != nextProposalSlot()) {
      throw new IllegalStateException(
          "WPaxos proposal needs an active owner and an available slot");
    }
    checkCommand(command);
    begin(Objects.requireNonNull(command));
  }

  void receive(NodeId from, PaxosMessage message) {
    idle();
    quorum.region(from);
    switch (message) {
      case PaxosMessage.CampaignProbe ignored ->
          throw new IllegalArgumentException("Election probes are outside WPaxos");
      case PaxosMessage.CampaignSupport ignored ->
          throw new IllegalArgumentException("Election support is outside WPaxos");
      case Prepare prepare -> prepare(from, prepare);
      case Page page -> page(from, page);
      case Preempted preempted -> observe(preempted.promised());
      case Accept accept -> accept(from, accept.value());
      case Accepted reply -> vote(from, reply);
      case Learn learn -> learn(learn.decision());
      case Heartbeat heartbeat -> {
        requireOwner(from, heartbeat.ballot());
        observe(heartbeat.ballot());
        if (heartbeat.ballot().equals(observed)) {
          hint = heartbeat.ballot();
          int through = (int) Math.min(heartbeat.committed(), (long) committed + window);
          for (int slot = committed + 1; slot <= through; slot++) {
            if (!decisions.containsKey(slot)) {
              output.send(from, new Fetch(slot));
            }
          }
        }
      }
      case Fetch fetch -> {
        var decision = decisions.get(fetch.slot());
        if (decision != null) {
          output.send(from, new Learn(decision));
        }
      }
    }
  }

  private void prepare(NodeId from, Prepare prepare) {
    requireOwner(from, prepare.ballot());
    if (compare(prepare.ballot(), promised) < 0) {
      output.send(from, new Preempted(promised));
      return;
    }
    observe(prepare.ballot());
    if (!prepare.ballot().equals(promised)) {
      persist(new Promise(prepare.ballot()), () -> respondPage(from, prepare));
    } else {
      respondPage(from, prepare);
    }
  }

  private void respondPage(NodeId from, Prepare prepare) {
    var next = accepted.higherEntry(prepare.after());
    // During this ballot's Phase 1 no acceptor can already hold a value from the new campaign.
    // Once Phase 2 starts, the owner no longer consumes any pages from this scan.
    if (next == null || next.getValue().ballot().compareTo(prepare.ballot()) < 0) {
      output.send(
          from, new Page(prepare.ballot(), prepare.after(), next == null ? null : next.getValue()));
    }
  }

  private void requestPages(boolean widen) {
    if (widen) {
      phaseOne.preferred = null;
    }
    phaseOne.cursors.forEach((peer, cursor) -> {
      if (phaseOne.preferred == null || phaseOne.preferred.contains(peer)) {
        output.send(peer, new Prepare(campaignBallot, cursor));
      }
    });
  }

  private void page(NodeId from, Page page) {
    if (phaseOne == null
        || !page.ballot().equals(campaignBallot)
        || !Objects.equals(phaseOne.cursors.get(from), page.after())) {
      return;
    }
    if (page.value() == null) {
      phaseOne.cursors.remove(from);
      phaseOne.complete.add(from);
      activate();
      return;
    }
    var value = page.value();
    checkValue(value);
    phaseOne.adopted.merge(
        value.slot(),
        value,
        (first, second) -> {
          int order = first.ballot().compareTo(second.ballot());
          if (order == 0 && !sameCommand(first, second)) {
            throw new IllegalStateException("Conflicting WPaxos Phase 1 evidence");
          }
          return order < 0 ? second : first;
        });
    phaseOne.cursors.put(from, value.slot());
    output.send(from, new Prepare(campaignBallot, value.slot()));
  }

  private void activate() {
    if (!quorum.hasPhaseOne(phaseOne.complete)) {
      return;
    }
    active = campaignBallot;
    campaignBallot = null;
    hint = active;
    adopted = phaseOne.adopted;
    phaseOne = null;
    nextSlot = committed + 1;
    recoverThrough = Math.max(lastSlot(adopted), lastSlot(decisions));
    output.acquired(active);
    for (NodeId peer : quorum.members()) {
      if (!peer.equals(local)) {
        announce(peer);
      }
    }
  }

  private void begin(KvCommand command) {
    var value = new Value(active, nextSlot++, command);
    var proposal = new Outstanding(value);
    pending.put(value.slot(), proposal);
    validateAcceptance(value);
    persist(
        new Acceptance(value),
        () -> {
          sendAccepts(proposal, true, false);
          vote(local, new Accepted(value.ballot(), value.slot()));
        });
  }

  private void sendAccepts(Outstanding proposal, boolean initial, boolean legacyWiden) {
    long now = phaseTwo.clock.nanoTime();
    if (initial) {
      proposal.started = now;
      phaseTwo.started++;
    }
    long elapsed = now - proposal.started;
    boolean broadcast =
        switch (phaseTwo.strategy) {
          case EXISTING -> legacyWiden;
          case EARLY_FALLBACK -> elapsed >= phaseTwo.fallback;
          case IMMEDIATE_BROADCAST -> true;
        };
    var targets = broadcast ? quorum.members() : quorum.phaseTwoTargets(local, output.available());
    if (targets.isEmpty()) {
      targets = quorum.members();
      broadcast = true;
    }
    if (broadcast && !proposal.expanded) {
      proposal.expanded = true;
      if (!initial) {
        phaseTwo.expanded(key, proposal.value, now, elapsed);
      }
    }
    for (NodeId peer : targets) {
      if (peer.equals(local) || proposal.votes.contains(peer)) {
        continue;
      }
      if (!output.send(peer, new Accept(proposal.value))) {
        phaseTwo.suppressed++;
        continue;
      }
      phaseTwo.sends++;
      if (initial) phaseTwo.initialSends++;
      if (!proposal.sent.add(peer)) phaseTwo.retransmits++;
      if (!quorum.region(local).equals(quorum.region(peer))) phaseTwo.remoteSends++;
    }
  }

  private void accept(NodeId from, Value value) {
    requireOwner(from, value.ballot());
    checkValue(value);
    if (compare(value.ballot(), promised) < 0) {
      output.send(from, new Preempted(promised));
      return;
    }
    var chosen = decisions.get(value.slot());
    if (chosen != null
        && !sameCommand(chosen.value(), value)
        && compare(value.ballot(), chosen.value().ballot()) < 0) {
      output.send(from, new Learn(chosen));
      return;
    }
    observe(value.ballot());
    validateAcceptance(value);
    Runnable respond =
        () -> {
          if (value.ballot().equals(observed)) {
            hint = value.ballot();
          }
          output.send(from, new Accepted(value.ballot(), value.slot()));
        };
    if (value.equals(accepted.get(value.slot()))) {
      respond.run();
    } else {
      // R6 Algorithm 4 installs the advancing promise and acceptance together.
      persist(new Acceptance(value), respond);
    }
  }

  private void vote(NodeId from, Accepted vote) {
    if (!vote.ballot().equals(active)) {
      return;
    }
    var proposal = pending.get(vote.slot());
    if (proposal == null || !proposal.votes.add(from)) {
      return;
    }
    var certificate = quorum.phaseTwoCertificate(local, proposal.votes);
    if (!certificate.isEmpty()) {
      var decision = new Decision(proposal.value, certificate);
      persist(
          decision,
          () -> {
            phaseTwo.decided(key, proposal.value, proposal.started, certificate, quorum);
            learned(decision);
            for (NodeId peer : quorum.members()) {
              if (!peer.equals(local)) {
                output.send(peer, new Learn(decision));
              }
            }
          });
    }
  }

  private void learn(Decision decision) {
    validateDecision(decision);
    observe(decision.value().ballot());
    if (!decisions.containsKey(decision.value().slot())) {
      persist(decision, () -> learned(decision));
    }
  }

  private void learned(Decision decision) {
    pending.remove(decision.value().slot());
    output.learned(decision);
  }

  private void observe(Ballot ballot) {
    quorum.region(ballot.owner());
    if (compare(ballot, observed) > 0) {
      boolean owned = active != null || campaignBallot != null;
      observed = ballot;
      campaignBallot = null;
      active = null;
      hint = null;
      phaseOne = null;
      adopted = null;
      for (var proposal : pending.values()) {
        phaseTwo.preempted(key, proposal.value, proposal.started);
      }
      pending.clear();
      if (owned) {
        output.preempted();
      }
    }
  }

  /** Replay before participation. A recovered promise never makes this process an owner. */
  void restore(PaxosRecord record) {
    idle();
    install(record);
    Ballot ballot =
        switch (record) {
          case Promise promise -> promise.ballot();
          case Acceptance acceptance -> acceptance.value().ballot();
          case Decision decision -> decision.value().ballot();
        };
    if (compare(ballot, observed) > 0) {
      observed = ballot;
    }
  }

  private void persist(PaxosRecord record, Runnable after) {
    idle();
    waiting = true;
    output.persist(
        record,
        () -> {
          install(record);
          waiting = false;
          after.run();
        });
  }

  private void install(PaxosRecord record) {
    switch (record) {
      case Promise promise -> {
        quorum.region(promise.ballot().owner());
        if (compare(promise.ballot(), promised) <= 0) {
          throw new IllegalStateException("WPaxos promise must advance");
        }
        promised = promise.ballot();
      }
      case Acceptance acceptance -> {
        var value = acceptance.value();
        checkValue(value);
        if (compare(value.ballot(), promised) < 0) {
          throw new IllegalStateException("WPaxos acceptance below the durable promise");
        }
        validateAcceptance(value);
        promised = value.ballot();
        accepted.put(value.slot(), value);
      }
      case Decision decision -> {
        validateDecision(decision);
        decisions.putIfAbsent(decision.value().slot(), decision);
        while (decisions.containsKey(committed + 1)) {
          committed++;
        }
      }
    }
  }

  private void validateAcceptance(Value value) {
    var previous = accepted.get(value.slot());
    var chosen = decisions.get(value.slot());
    if ((previous != null
            && previous.ballot().equals(value.ballot())
            && !sameCommand(previous, value))
        || (chosen != null && !sameCommand(chosen.value(), value))) {
      throw new IllegalStateException("Conflicting WPaxos acceptance");
    }
  }

  private void validateDecision(Decision decision) {
    Value value = decision.value();
    checkValue(value);
    if (!quorum.isPhaseTwoCertificate(decision.voters())) {
      throw new IllegalArgumentException("Invalid WPaxos Phase 2 evidence");
    }
    var previous = accepted.get(value.slot());
    var chosen = decisions.get(value.slot());
    if ((previous != null
            && compare(previous.ballot(), value.ballot()) >= 0
            && !sameCommand(previous, value))
        || (chosen != null && !sameCommand(chosen.value(), value))) {
      throw new IllegalStateException("Conflicting WPaxos decision");
    }
  }

  private void checkValue(Value value) {
    quorum.region(value.ballot().owner());
    checkCommand(value.command());
  }

  private void checkCommand(KvCommand command) {
    if (command != null && !BenchmarkData.key(key).equals(command.key())) {
      throw new IllegalArgumentException("WPaxos command is outside the object stream");
    }
  }

  private static void requireOwner(NodeId from, Ballot ballot) {
    if (!from.equals(ballot.owner())) {
      throw new IllegalArgumentException("WPaxos request is outside ballot ownership");
    }
  }

  private void idle() {
    if (waiting) {
      throw new IllegalStateException("WPaxos object is waiting for its WAL fence");
    }
  }

  private static int compare(Ballot ballot, Ballot other) {
    return other == null ? 1 : ballot.compareTo(other);
  }

  private static boolean sameCommand(Value first, Value second) {
    return Objects.equals(first.command(), second.command());
  }

  private static int lastSlot(TreeMap<Integer, ?> slots) {
    return slots.isEmpty() ? 0 : slots.lastKey();
  }
}
