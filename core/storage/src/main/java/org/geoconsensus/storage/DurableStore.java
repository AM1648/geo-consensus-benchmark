package org.geoconsensus.storage;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Asynchronous storage for immutable, protocol-owned records. */
public interface DurableStore<R> {
  /** Appends a record and completes successfully only once the record is durable. */
  CompletionStage<Void> appendAndSync(R record);

  /** Submits consecutive records in order, and completes only after all are durable. */
  default CompletionStage<Void> appendAllAndSync(List<R> records) {
    var writes = new CompletableFuture<?>[records.size()];
    for (int i = 0; i < records.size(); i++) {
      writes[i] = appendAndSync(records.get(i)).toCompletableFuture();
    }
    return CompletableFuture.allOf(writes);
  }

  /** Reads the durable records in append order for recovery. */
  CompletionStage<List<R>> replay();
}
