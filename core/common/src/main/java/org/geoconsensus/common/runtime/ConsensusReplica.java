package org.geoconsensus.common.runtime;

import java.nio.file.Path;
import java.util.concurrent.CompletionStage;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;

/** Operations needed by the process hosting a single fixed-membership consensus replica. */
public interface ConsensusReplica<M> {
  void start();

  void abort(Throwable failure);

  CompletionStage<Void> ready();

  CompletionStage<Void> termination();

  ProtocolRuntime.Status status();

  ProtocolRuntime.Submission receive(NodeId from, M message);

  NodeId leaderHint();

  CompletionStage<KvResult> propose(KvCommand command);

  CompletionStage<Void> snapshot(Path path);

  Progress progress();

  interface Progress {
    long term();

    default NodeId ballotOwner() {
      return null;
    }

    default String decidedTail() {
      return "";
    }

    NodeId leader();

    int committed();

    int applied();

    int lastIndex();

    long proposalCommitCount();

    long proposalCommitNanos();

    long commitExecutionCount();

    long commitExecutionNanos();
  }

  class LeadershipException extends IllegalStateException {
    private final boolean outcomeUnknown;

    protected LeadershipException(String message, boolean outcomeUnknown) {
      super(message);
      this.outcomeUnknown = outcomeUnknown;
    }

    public boolean outcomeUnknown() {
      return outcomeUnknown;
    }
  }
}
