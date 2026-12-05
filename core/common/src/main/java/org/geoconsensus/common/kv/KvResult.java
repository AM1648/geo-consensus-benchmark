package org.geoconsensus.common.kv;

import java.util.Objects;

/** The result of a successfully executed register operation. */
public sealed interface KvResult permits KvResult.Get, KvResult.Put {
  record Get(KvValue value) implements KvResult {
    public Get {
      Objects.requireNonNull(value, "value");
    }
  }

  enum Put implements KvResult {
    OK
  }
}
