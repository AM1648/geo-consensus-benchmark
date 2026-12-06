package org.geoconsensus.statemachine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.geoconsensus.common.kv.BenchmarkData.key;
import static org.geoconsensus.common.kv.BenchmarkData.writeValue;

import java.nio.ByteBuffer;
import java.util.List;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.junit.jupiter.api.Test;

class KvStateMachineTest {
  private static final ClientId CLIENT = new ClientId("client");

  @Test
  void initializesTheFullKeyspaceWithoutExecutingRequests() {
    var state = KvStateMachine.withGenesis();

    assertThat(state.keyCount()).isEqualTo(100_000);
    assertThat(state.appliedRequestCount()).isZero();
    assertThat(state.apply(new KvCommand.Get(id(0), key(0))))
        .isEqualTo(new KvResult.Get(BenchmarkData.initialValue(0)));
    assertThat(state.apply(new KvCommand.Get(id(1), key(99_999))))
        .isEqualTo(new KvResult.Get(BenchmarkData.initialValue(99_999)));
  }

  @Test
  void embedsValueIdsInSeparateGenesisAndWriteNamespaces() {
    byte[] initial = BenchmarkData.initialValue(17).bytes();
    byte[] written = writeValue(17).bytes();

    assertThat(initial).hasSize(1_024);
    assertThat(written).hasSize(1_024).containsExactly(writeValue(17).bytes());
    assertThat(initial[0]).isNotEqualTo(written[0]);
    assertThat(ByteBuffer.wrap(initial).getLong(1)).isEqualTo(17);
    assertThat(ByteBuffer.wrap(written).getLong(1)).isEqualTo(17);
    assertThat(writeValue(18)).isNotEqualTo(writeValue(17));
  }

  @Test
  void returnsTheOriginalGetResultAfterAnInterveningPutAndReplay() {
    var get = new KvCommand.Get(id(0), key(0));
    var put = new KvCommand.Put(id(1), key(0), writeValue(15));
    var original = KvStateMachine.withGenesisPrefix(1);
    var recovered = KvStateMachine.withGenesisPrefix(1);

    assertThat(recovered.stateHash()).isEqualTo(original.stateHash());
    List<KvCommand> committed = List.of(get, put);
    committed.forEach(original::apply);
    committed.forEach(recovered::apply);
    assertThat(recovered.stateHash()).isEqualTo(original.stateHash());

    assertThat(recovered.apply(new KvCommand.Get(id(0), key(0))))
        .isEqualTo(new KvResult.Get(BenchmarkData.initialValue(0)));
    assertThat(recovered.appliedRequestCount()).isEqualTo(2);
    assertThat(recovered.apply(new KvCommand.Get(id(2), key(0))))
        .isEqualTo(new KvResult.Get(writeValue(15)));
  }

  @Test
  void deduplicatesPutByContentWithoutReapplyingItOrRequiringSequenceOrder() {
    var state = KvStateMachine.withGenesisPrefix(1);
    var first = new KvCommand.Put(id(10), key(0), writeValue(44));
    var newer = new KvCommand.Put(id(4), key(0), writeValue(45));
    state.apply(first);
    state.apply(newer);
    var beforeRetry = state.stateHash();

    assertThat(state.apply(new KvCommand.Put(id(10), key(0), writeValue(44))))
        .isEqualTo(KvResult.Put.OK);
    assertThat(state.stateHash()).isEqualTo(beforeRetry);
    assertThat(state.appliedRequestCount()).isEqualTo(2);
    assertThat(state.apply(new KvCommand.Get(new RequestId(new ClientId("other"), 10), key(0))))
        .isEqualTo(new KvResult.Get(writeValue(45)));
  }

  @Test
  void rejectsConflictingRequestIdsAndUnknownKeysWithoutMutatingState() {
    var state = KvStateMachine.withGenesisPrefix(2);
    state.apply(new KvCommand.Put(id(0), key(0), writeValue(12)));
    var before = state.stateHash();

    assertThatIllegalArgumentException()
        .isThrownBy(() -> state.apply(new KvCommand.Put(id(0), key(0), writeValue(13))));
    assertThatIllegalArgumentException()
        .isThrownBy(() -> state.apply(new KvCommand.Put(id(0), key(1), writeValue(12))));
    assertThatIllegalArgumentException()
        .isThrownBy(() -> state.apply(new KvCommand.Get(id(0), key(0))));
    assertThatIllegalArgumentException()
        .isThrownBy(() -> state.apply(new KvCommand.Get(id(1), "unknown")));
    assertThatIllegalArgumentException()
        .isThrownBy(() -> state.apply(new KvCommand.Put(id(2), "unknown", writeValue(14))));

    assertThat(state.stateHash()).isEqualTo(before);
    assertThat(state.appliedRequestCount()).isEqualTo(1);
  }

  @Test
  void hashesEquivalentStateIdenticallyAcrossIndependentExecutionOrders() {
    var left = KvStateMachine.withGenesisPrefix(2);
    var right = KvStateMachine.withGenesisPrefix(2);
    // The client labels share a Java hash code, exercising ordering within a hash bucket.
    var a = new KvCommand.Put(new RequestId(new ClientId("Aa"), 1), key(0), writeValue(1));
    var b = new KvCommand.Put(new RequestId(new ClientId("BB"), 1), key(1), writeValue(2));
    List.of(a, b).forEach(left::apply);
    List.of(b, a).forEach(right::apply);

    assertThat(left.stateHash()).isEqualTo(right.stateHash());
  }

  @Test
  void hashIncludesOriginalReadResultsAsWellAsCurrentRegisters() {
    var beforeWrite = KvStateMachine.withGenesisPrefix(1);
    var afterWrite = KvStateMachine.withGenesisPrefix(1);
    var put = new KvCommand.Put(id(0), key(0), writeValue(1));
    var get = new KvCommand.Get(id(1), key(0));
    beforeWrite.apply(get);
    beforeWrite.apply(put);
    afterWrite.apply(put);
    afterWrite.apply(get);

    assertThat(beforeWrite.stateHash()).isNotEqualTo(afterWrite.stateHash());
  }

  private static RequestId id(long sequence) {
    return new RequestId(CLIENT, sequence);
  }
}
