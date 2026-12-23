package org.geoconsensus.paxos;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.paxos.PaxosRecord.Ballot;
import org.geoconsensus.paxos.PaxosRecord.Decision;
import org.geoconsensus.paxos.PaxosRecord.Value;
import org.geoconsensus.paxos.proto.v1.Peer;
import org.geoconsensus.storage.FileWal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PaxosWireTest {
  private static final NodeId FIRST = new NodeId(0);
  private static final NodeId SECOND = new NodeId(1);
  private static final Ballot BALLOT = new Ballot(3, FIRST);
  private static final Value VALUE =
      new Value(
          BALLOT,
          4,
          new KvCommand.Get(new RequestId(new ClientId("wire"), 12), BenchmarkData.key(0)));

  @Test
  void roundTripsEveryMessageAndRejectsDuplicateDecisionVoters() throws Exception {
    var decision = new Decision(VALUE, Set.of(FIRST, SECOND));
    for (PaxosMessage message :
        List.of(
            new PaxosMessage.Prepare(BALLOT, 2),
            new PaxosMessage.Page(new Ballot(4, SECOND), 2, VALUE),
            new PaxosMessage.Page(BALLOT, 3, null),
            new PaxosMessage.Preempted(BALLOT),
            new PaxosMessage.Accept(VALUE),
            new PaxosMessage.Accept(new Value(BALLOT, 2, null)),
            new PaxosMessage.Accepted(BALLOT, 2),
            new PaxosMessage.Learn(decision),
            new PaxosMessage.Heartbeat(BALLOT, 3),
            new PaxosMessage.Fetch(4))) {
      assertThat(PaxosWire.decode(Peer.Packet.parseFrom(PaxosWire.encode(message).toByteArray())))
          .isEqualTo(message);
    }
    var duplicate = PaxosWire.encode(decision).toBuilder().addVoters(FIRST.value()).build();
    assertThatIllegalArgumentException().isThrownBy(() -> PaxosWire.decode(duplicate));
  }

  @Test
  void replaysVersionedPromisesAcceptancesAndDecisionsFromTheFileWal(@TempDir Path directory)
      throws Exception {
    var path = directory.resolve("paxos.wal");
    List<PaxosRecord> expected =
        List.of(
            new PaxosRecord.Promise(BALLOT),
            new PaxosRecord.Acceptance(VALUE),
            new Decision(VALUE, Set.of(FIRST, SECOND)));
    try (var file = FileWal.open(path, FileWal.Mode.GROUP_COMMIT, 16, ignored -> {})) {
      var writer = new PaxosWal(file);
      for (PaxosRecord record : expected) {
        writer.appendAndSync(record).toCompletableFuture().get(5, TimeUnit.SECONDS);
      }
    }
    try (var file = FileWal.open(path, FileWal.Mode.STRICT, 16, ignored -> {})) {
      assertThat(new PaxosWal(file).replay().toCompletableFuture().get(5, TimeUnit.SECONDS))
          .containsExactlyElementsOf(expected);
    }
  }
}
