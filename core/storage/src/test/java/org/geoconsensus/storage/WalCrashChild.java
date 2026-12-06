package org.geoconsensus.storage;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

/** Separate JVM used by the process-crash test. */
public final class WalCrashChild {
  static final String BEFORE_SECOND_SYNC = "before second sync";

  private WalCrashChild() {}

  public static void main(String[] args) throws Exception {
    var syncs = new AtomicInteger();
    try (var wal =
        FileWal.open(
            Path.of(args[0]),
            FileWal.Mode.STRICT,
            1,
            ignored -> {},
            channel -> {
              if (syncs.incrementAndGet() == 2) {
                System.out.println(BEFORE_SECOND_SYNC);
                System.out.flush();
                try {
                  new CountDownLatch(1).await();
                } catch (InterruptedException cause) {
                  Thread.currentThread().interrupt();
                  throw new IOException("Interrupted crash fixture", cause);
                }
              }
              channel.force(true);
            })) {
      wal.appendAndSync(new WalRecord(1, "first".getBytes(StandardCharsets.UTF_8)))
          .toCompletableFuture()
          .join();
      wal.appendAndSync(new WalRecord(1, "second".getBytes(StandardCharsets.UTF_8)))
          .toCompletableFuture()
          .join();
    }
  }
}
