package org.geoconsensus.raft;

import org.geoconsensus.raft.RaftRecord.Entry;

/** Raft messages exchanged by fixed members. The transport supplies the sending node. */
public sealed interface RaftMessage {
  long term();

  record RequestVote(long term, int lastIndex, long lastTerm) implements RaftMessage {
    public RequestVote {
      checkPosition(term, lastIndex, lastTerm);
    }
  }

  record Vote(long term, boolean granted) implements RaftMessage {
    public Vote {
      if (term < 0 || (granted && term == 0)) {
        throw new IllegalArgumentException("Invalid vote term");
      }
    }
  }

  /** A null entry is a heartbeat. The request ID correlates replies within the leader's term. */
  record Append(
      long term,
      long requestId,
      int previousIndex,
      long previousTerm,
      Entry entry,
      int leaderCommit)
      implements RaftMessage {
    public Append {
      checkPosition(term, previousIndex, previousTerm);
      if (requestId <= 0
          || leaderCommit < 0
          || (entry != null
              && (previousIndex == Integer.MAX_VALUE
                  || entry.term() < previousTerm
                  || entry.term() > term))) {
        throw new IllegalArgumentException("Invalid AppendEntries");
      }
    }

    int lastMatchedIndex() {
      return entry == null ? previousIndex : Math.incrementExact(previousIndex);
    }
  }

  record Appended(long term, long requestTerm, long requestId, boolean success, int nextIndexHint)
      implements RaftMessage {
    public Appended(long term, long requestTerm, long requestId, boolean success) {
      this(term, requestTerm, requestId, success, 0);
    }

    public Appended {
      if (requestTerm <= 0
          || term < requestTerm
          || requestId <= 0
          || nextIndexHint < 0
          || (success && (term != requestTerm || nextIndexHint != 0))) {
        throw new IllegalArgumentException("Invalid AppendEntries reply");
      }
    }
  }

  /** Directed election prompt scoped to the sending leader's term and final durable prefix. */
  record TimeoutNow(long term, int lastIndex, long lastTerm) implements RaftMessage {
    public TimeoutNow {
      checkPosition(term, lastIndex, lastTerm);
      if (lastIndex == 0 || lastTerm != term) {
        throw new IllegalArgumentException("Invalid leadership transfer position");
      }
    }
  }

  private static void checkPosition(long term, int index, long entryTerm) {
    if (term <= 0
        || index < 0
        || entryTerm < 0
        || entryTerm > term
        || (index == 0) != (entryTerm == 0)) {
      throw new IllegalArgumentException("Invalid Raft log position");
    }
  }
}
