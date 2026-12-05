package org.geoconsensus.common;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;
import org.junit.jupiter.api.Test;

class RequestIdTest {
  @Test
  void equivalentRequestIdsFindTheSameEntryAcrossAttempts() {
    var original = new RequestId(new ClientId("west-1"), 0);
    var retry = new RequestId(new ClientId("west-1"), 0);

    assertEquals("original result", Map.of(original, "original result").get(retry));
    assertNotEquals(original, new RequestId(new ClientId("west-2"), 0));
    assertNotEquals(original, new RequestId(new ClientId("west-1"), 1));
  }

  @Test
  void rejectsInvalidIdentifiers() {
    assertAll(
        () -> assertThrows(IllegalArgumentException.class, () -> new NodeId(-1)),
        () -> assertThrows(IllegalArgumentException.class, () -> new RegionId(" \t")),
        () -> assertThrows(IllegalArgumentException.class, () -> new ClientId("")),
        () -> assertThrows(NullPointerException.class, () -> new RegionId(null)),
        () -> assertThrows(NullPointerException.class, () -> new ClientId(null)),
        () -> assertThrows(NullPointerException.class, () -> new RequestId(null, 0)),
        () ->
            assertThrows(
                IllegalArgumentException.class, () -> new RequestId(new ClientId("west-1"), -1)));
  }
}
