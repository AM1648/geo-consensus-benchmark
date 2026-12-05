package org.geoconsensus.common.kv;

import java.util.Objects;
import org.geoconsensus.common.RequestId;

/** A logical register operation before protocol-specific routing and execution. */
public sealed interface KvCommand permits KvCommand.Get, KvCommand.Put {
  RequestId requestId();

  String key();

  record Get(RequestId requestId, String key) implements KvCommand {
    public Get {
      Objects.requireNonNull(requestId, "requestId");
      Objects.requireNonNull(key, "key");
    }
  }

  record Put(RequestId requestId, String key, KvValue value) implements KvCommand {
    public Put {
      Objects.requireNonNull(requestId, "requestId");
      Objects.requireNonNull(key, "key");
      Objects.requireNonNull(value, "value");
    }
  }
}
