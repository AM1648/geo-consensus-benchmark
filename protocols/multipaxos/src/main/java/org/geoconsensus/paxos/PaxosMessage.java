package org.geoconsensus.paxos;

import java.util.Objects;
import org.geoconsensus.paxos.PaxosRecord.Ballot;
import org.geoconsensus.paxos.PaxosRecord.Decision;
import org.geoconsensus.paxos.PaxosRecord.Value;

/** Consensus messages independent of the delivery protocol. */
public sealed interface PaxosMessage {
  /** Volatile election traffic. Neither message is a promise or a vote. */
  record CampaignProbe(long nonce) implements PaxosMessage {}

  record CampaignSupport(long nonce) implements PaxosMessage {}

  record Prepare(Ballot ballot, int after) implements PaxosMessage {
    public Prepare {
      Objects.requireNonNull(ballot);
      if (after < 0) {
        throw new IllegalArgumentException("Invalid Phase 1 cursor");
      }
    }
  }

  /** A null value terminates this acceptor's ordered response stream. */
  record Page(Ballot ballot, int after, Value value) implements PaxosMessage {
    public Page {
      Objects.requireNonNull(ballot);
      if (after < 0
          || (value != null && (value.slot() <= after || value.ballot().compareTo(ballot) >= 0))) {
        throw new IllegalArgumentException("Invalid Phase 1 page");
      }
    }
  }

  record Preempted(Ballot promised) implements PaxosMessage {
    public Preempted {
      Objects.requireNonNull(promised);
    }
  }

  record Accept(Value value) implements PaxosMessage {
    public Accept {
      Objects.requireNonNull(value);
    }
  }

  record Accepted(Ballot ballot, int slot) implements PaxosMessage {
    public Accepted {
      Objects.requireNonNull(ballot);
      if (slot < 1 || slot == Integer.MAX_VALUE) {
        throw new IllegalArgumentException("Invalid Phase 2 acknowledgment");
      }
    }
  }

  record Learn(Decision decision) implements PaxosMessage {
    public Learn {
      Objects.requireNonNull(decision);
    }
  }

  record Heartbeat(Ballot ballot, int committed) implements PaxosMessage {
    public Heartbeat {
      Objects.requireNonNull(ballot);
      if (committed < 0 || committed == Integer.MAX_VALUE) {
        throw new IllegalArgumentException("Invalid Paxos commit frontier");
      }
    }
  }

  record Fetch(int slot) implements PaxosMessage {
    public Fetch {
      if (slot < 1 || slot == Integer.MAX_VALUE) {
        throw new IllegalArgumentException("Invalid requested slot");
      }
    }
  }
}
