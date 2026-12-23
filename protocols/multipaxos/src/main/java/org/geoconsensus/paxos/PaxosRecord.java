package org.geoconsensus.paxos;

import java.util.Objects;
import java.util.Set;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.kv.KvCommand;

/** Ordered durable records for the co-located proposer, acceptor and learner. */
public sealed interface PaxosRecord {
  record Ballot(long counter, NodeId owner) implements Comparable<Ballot> {
    public Ballot {
      if (counter < 1) {
        throw new IllegalArgumentException("Invalid Paxos ballot counter");
      }
      Objects.requireNonNull(owner);
    }

    @Override
    public int compareTo(Ballot other) {
      int order = Long.compare(counter, other.counter);
      return order == 0 ? Integer.compare(owner.value(), other.owner.value()) : order;
    }
  }

  /** A null command is a recovery no-op. */
  record Value(Ballot ballot, int slot, KvCommand command) {
    public Value {
      Objects.requireNonNull(ballot);
      if (slot < 1 || slot == Integer.MAX_VALUE) {
        throw new IllegalArgumentException("Invalid Paxos slot");
      }
    }
  }

  record Promise(Ballot ballot) implements PaxosRecord {
    public Promise {
      Objects.requireNonNull(ballot);
    }
  }

  record Acceptance(Value value) implements PaxosRecord {
    public Acceptance {
      Objects.requireNonNull(value);
    }
  }

  record Decision(Value value, Set<NodeId> voters) implements PaxosRecord {
    public Decision {
      Objects.requireNonNull(value);
      voters = Set.copyOf(voters);
      if (voters.isEmpty()) {
        throw new IllegalArgumentException("Missing Paxos decision evidence");
      }
    }
  }
}
