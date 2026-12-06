package org.geoconsensus.raft;

import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.kv.KvCommand;

/**
 * An atomic Raft durable transition. An entry, when present, replaces the log suffix starting at
 * index. Index zero denotes a term/vote update without a log change.
 */
public record RaftRecord(long term, NodeId votedFor, int index, Entry entry) {
  public RaftRecord {
    if (term <= 0
        || index < 0
        || (index == 0) != (entry == null)
        || (entry != null && entry.term() > term)) {
      throw new IllegalArgumentException("Invalid Raft durable transition");
    }
  }

  /** A null command is a leader's no-op. */
  public record Entry(long term, KvCommand command) {
    public Entry {
      if (term <= 0) {
        throw new IllegalArgumentException("Invalid entry term");
      }
    }
  }
}
