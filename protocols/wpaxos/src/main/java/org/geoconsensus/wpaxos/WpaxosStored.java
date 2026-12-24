package org.geoconsensus.wpaxos;

import java.util.Objects;
import org.geoconsensus.paxos.PaxosRecord;

/** Key-scoped records in one replica WAL. */
public sealed interface WpaxosStored {
  record Transition(int key, PaxosRecord record) implements WpaxosStored {
    public Transition {
      if (key < 0) {
        throw new IllegalArgumentException("Invalid WPaxos key");
      }
      Objects.requireNonNull(record);
    }
  }

  /** Local setup is finished. This record never restores ownership. */
  record Initialized() implements WpaxosStored {}
}
