package org.geoconsensus.raft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.util.List;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.raft.proto.v1.Packet;
import org.junit.jupiter.api.Test;

class RaftPeerTransportTest {
  @Test
  void roundTripsEachRaftMessageAndDistinguishesHeartbeatFromNoOp() throws Exception {
    var id = new RequestId(new ClientId("test"), Long.MAX_VALUE);
    var get = new KvCommand.Get(id, BenchmarkData.key(0));
    var put = new KvCommand.Put(id, BenchmarkData.key(0), BenchmarkData.writeValue(1));
    List<RaftMessage> messages =
        List.of(
            new RaftMessage.RequestVote(3, 1, 2),
            new RaftMessage.Vote(3, true),
            new RaftMessage.Append(3, 9, 1, 2, null, 1),
            new RaftMessage.Append(3, 10, 1, 2, new RaftRecord.Entry(3, null), 1),
            new RaftMessage.Append(3, 11, 1, 2, new RaftRecord.Entry(3, get), 1),
            new RaftMessage.Append(3, 12, 1, 2, new RaftRecord.Entry(3, put), 1),
            new RaftMessage.Appended(3, 3, 12, true),
            new RaftMessage.Appended(4, 3, 12, false),
            new RaftMessage.TimeoutNow(3, 2, 3));
    for (RaftMessage message : messages) {
      var packet = Packet.parseFrom(RaftPeerTransport.encode(message).toByteArray());
      assertThat(RaftPeerTransport.decode(packet)).isEqualTo(message);
    }
    assertThatIllegalArgumentException()
        .isThrownBy(() -> RaftPeerTransport.decode(Packet.getDefaultInstance()));
  }
}
