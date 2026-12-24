package org.geoconsensus.wpaxos;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.HashSet;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.paxos.PaxosMessage.Fetch;
import org.geoconsensus.wpaxos.WpaxosPacket.History;
import org.geoconsensus.wpaxos.WpaxosPacket.ObjectMessage;
import org.geoconsensus.wpaxos.WpaxosPacket.ReadHistory;
import org.geoconsensus.wpaxos.WpaxosPacket.Slot;
import org.junit.jupiter.api.Test;

class WpaxosHistoryTest {
  @Test
  void pipelinesMissingSlotsWithoutRefetchingKnownHistoryOrSkippingAGap() {
    var history = new WpaxosHistory(new NodeId(2), 0, 3, 0, 10);
    var sent = new ArrayList<WpaxosPacket>();
    var known = new HashSet<Slot>();
    var first = new Slot(4, 1);
    var second = new Slot(1, 2);
    var third = new Slot(1, 3);
    known.add(second);

    history.pump(0, known::contains, sent::add);
    assertThat(sent).containsExactly(new ReadHistory(0), new ReadHistory(1), new ReadHistory(2));
    sent.clear();
    assertThat(history.advertise(new History(2, third), 1)).isTrue();
    assertThat(history.advertise(new History(1, second), 1)).isTrue();
    assertThat(history.advertise(new History(0, first), 1)).isTrue();
    assertThat(history.advertise(new History(2, third), 2)).isFalse();
    history.pump(2, known::contains, sent::add);
    history.pump(3, known::contains, sent::add);
    assertThat(sent)
        .containsExactly(new ObjectMessage(4, new Fetch(1)), new ObjectMessage(1, new Fetch(3)));

    sent.clear();
    known.add(third);
    history.pump(4, known::contains, sent::add);
    assertThat(history.cursor()).isZero();
    assertThat(sent).isEmpty();
    history.retry(10, 10);
    history.pump(10, known::contains, sent::add);
    assertThat(sent).containsExactly(new ObjectMessage(4, new Fetch(1)));

    sent.clear();
    known.add(first);
    history.pump(11, known::contains, sent::add);
    assertThat(history.cursor()).isEqualTo(3);
    assertThat(sent).containsExactly(new ReadHistory(3), new ReadHistory(4), new ReadHistory(5));
    history.advertise(new History(3, null), 12);
    assertThat(history.finished()).isTrue();
  }
}
