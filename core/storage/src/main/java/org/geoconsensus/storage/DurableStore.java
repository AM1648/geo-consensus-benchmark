package org.geoconsensus.storage;

import java.util.List;
import java.util.concurrent.CompletionStage;

/** Asynchronous storage for immutable, protocol-owned records. */
public interface DurableStore<R> {
  /** Appends a record and completes successfully only once the record is durable. */
  CompletionStage<Void> appendAndSync(R record);

  /** Reads the durable records in append order for recovery. */
  CompletionStage<List<R>> replay();
}
