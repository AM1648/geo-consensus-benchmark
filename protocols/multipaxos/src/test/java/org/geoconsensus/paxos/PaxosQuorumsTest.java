package org.geoconsensus.paxos;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import org.junit.jupiter.api.Test;

class PaxosQuorumsTest {
  @Test
  void validatesProductionAndSmallQuorumBoundaries() {
    assertThat(PaxosQuorums.majority(21)).isEqualTo(new PaxosQuorums(21, 11, 11));
    assertThat(PaxosQuorums.majority(25)).isEqualTo(new PaxosQuorums(25, 13, 13));
    assertThat(PaxosQuorums.productionFlexible(21)).isEqualTo(new PaxosQuorums(21, 14, 8));
    assertThat(PaxosQuorums.productionFlexible(25)).isEqualTo(new PaxosQuorums(25, 18, 8));
    assertThat(new PaxosQuorums(5, 4, 2).phaseTwo()).isEqualTo(2);
    assertThatIllegalArgumentException().isThrownBy(() -> new PaxosQuorums(5, 3, 2));
    assertThatIllegalArgumentException().isThrownBy(() -> PaxosQuorums.productionFlexible(5));
  }
}
