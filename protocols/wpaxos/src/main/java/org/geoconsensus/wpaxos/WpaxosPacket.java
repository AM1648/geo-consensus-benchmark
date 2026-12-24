package org.geoconsensus.wpaxos;

import java.util.Objects;
import org.geoconsensus.paxos.PaxosMessage;
import org.geoconsensus.paxos.PaxosRecord;

/** Protocol messages transfer at most one command. */
public sealed interface WpaxosPacket {
  record ObjectMessage(int key, PaxosMessage message) implements WpaxosPacket {
    public ObjectMessage {
      checkKey(key);
      Objects.requireNonNull(message);
    }
  }

  record Move(int key, PaxosRecord.Ballot owner) implements WpaxosPacket {
    public Move {
      checkKey(key);
      Objects.requireNonNull(owner);
    }
  }

  record ReadHistory(int after) implements WpaxosPacket {
    public ReadHistory {
      if (after < 0) {
        throw new IllegalArgumentException("Invalid WPaxos history cursor");
      }
    }
  }

  /** One local decision-journal position. A null record means end of the available journal. */
  record History(int after, WpaxosStored.Transition entry) implements WpaxosPacket {
    public History {
      if (after < 0 || (entry != null && !(entry.record() instanceof PaxosRecord.Decision))) {
        throw new IllegalArgumentException("Invalid WPaxos history entry");
      }
    }
  }

  private static void checkKey(int key) {
    if (key < 0) {
      throw new IllegalArgumentException("Invalid WPaxos key");
    }
  }
}
