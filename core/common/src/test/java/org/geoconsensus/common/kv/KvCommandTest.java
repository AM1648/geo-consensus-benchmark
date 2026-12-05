package org.geoconsensus.common.kv;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.RequestId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class KvCommandTest {
  private static final RequestId REQUEST = new RequestId(new ClientId("west-1"), 7);

  @Test
  void putIdentityUsesPayloadContent() {
    var original = new KvCommand.Put(REQUEST, "key", new KvValue(new byte[1_024]));
    var retry = new KvCommand.Put(REQUEST, "key", new KvValue(new byte[1_024]));
    var changed = new byte[1_024];
    changed[1_023] = 1;

    assertEquals(KvResult.Put.OK, Map.of(original, KvResult.Put.OK).get(retry));
    assertNotEquals(original, new KvCommand.Put(REQUEST, "key", new KvValue(changed)));
    assertNotEquals(original, new KvCommand.Put(REQUEST, "another-key", original.value()));
    assertNotEquals(original, new KvCommand.Get(REQUEST, "key"));
  }

  @Test
  void getResultKeepsItsOriginalBytes() {
    var input = new byte[1_024];
    input[0] = 42;
    var result = new KvResult.Get(new KvValue(input));

    input[0] = 0;
    byte[] returned = result.value().bytes();
    assertEquals(42, returned[0]);
    returned[0] = 1;
    assertEquals(42, result.value().bytes()[0]);
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1_023, 1_025})
  void rejectsValuesWithWrongSize(int size) {
    assertThrows(IllegalArgumentException.class, () -> new KvValue(new byte[size]));
  }

  @Test
  void rejectsMissingFields() {
    var value = new KvValue(new byte[1_024]);
    assertAll(
        () -> assertThrows(NullPointerException.class, () -> new KvCommand.Get(null, "key")),
        () -> assertThrows(NullPointerException.class, () -> new KvCommand.Get(REQUEST, null)),
        () -> assertThrows(NullPointerException.class, () -> new KvCommand.Put(null, "key", value)),
        () ->
            assertThrows(NullPointerException.class, () -> new KvCommand.Put(REQUEST, null, value)),
        () ->
            assertThrows(NullPointerException.class, () -> new KvCommand.Put(REQUEST, "key", null)),
        () -> assertThrows(NullPointerException.class, () -> new KvResult.Get(null)),
        () -> assertThrows(NullPointerException.class, () -> new KvValue(null)));
  }
}
