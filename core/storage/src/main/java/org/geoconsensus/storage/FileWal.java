package org.geoconsensus.storage;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;

/**
 * A durable FIFO writer for a WAL on a local filesystem. Open and close on the lifecycle thread.
 * Completion and metric callbacks run on the writer and should return promptly. Use replay to
 * inspect the records while the writer owns the file.
 */
public final class FileWal implements DurableStore<WalRecord>, AutoCloseable {
  public enum Mode {
    STRICT,
    GROUP_COMMIT
  }

  /** Queue depth before the batch was taken, sync time, on-disk bytes, and record count. */
  public record SyncSample(int queueDepth, long syncNanos, long bytes, int groupSize) {}

  @FunctionalInterface
  interface Syncer {
    void sync(FileChannel file) throws IOException;
  }

  private final WalFile file;
  private final Mode mode;
  private final int capacity;
  private final Consumer<SyncSample> samples;
  private final Syncer syncer;
  private final Thread writer;
  private final ArrayDeque<Work<?>> queue = new ArrayDeque<>();
  private boolean accepting = true;
  private Throwable failure;

  /** Opens and validates a WAL in an existing node directory before starting its writer. */
  public static FileWal open(Path path, Mode mode, int capacity, Consumer<SyncSample> samples)
      throws IOException {
    return open(path, mode, capacity, samples, channel -> channel.force(true));
  }

  static FileWal open(
      Path path, Mode mode, int capacity, Consumer<SyncSample> samples, Syncer syncer)
      throws IOException {
    Objects.requireNonNull(path, "path");
    Objects.requireNonNull(mode, "mode");
    Objects.requireNonNull(samples, "samples");
    Objects.requireNonNull(syncer, "syncer");
    if (capacity <= 0) {
      throw new IllegalArgumentException("WAL queue capacity must be positive");
    }

    var file = WalFile.open(path);
    try {
      return new FileWal(file, mode, capacity, samples, syncer);
    } catch (RuntimeException | Error cause) {
      try {
        file.close();
      } catch (IOException closeFailure) {
        cause.addSuppressed(closeFailure);
      }
      throw cause;
    }
  }

  private FileWal(
      WalFile file, Mode mode, int capacity, Consumer<SyncSample> samples, Syncer syncer) {
    this.file = file;
    this.mode = mode;
    this.capacity = capacity;
    this.samples = samples;
    this.syncer = syncer;
    writer = Thread.ofPlatform().name("wal-writer").unstarted(this::runWriter);
    writer.start();
  }

  @Override
  public CompletionStage<Void> appendAndSync(WalRecord record) {
    return enqueue(new Append(Objects.requireNonNull(record, "record"), new CompletableFuture<>()));
  }

  @Override
  public synchronized CompletionStage<Void> appendAllAndSync(List<WalRecord> records) {
    var batch = List.copyOf(records);
    if (failure != null) {
      return CompletableFuture.failedStage(failure);
    }
    if (!accepting || batch.size() > capacity - queue.size()) {
      return CompletableFuture.failedStage(
          new RejectedExecutionException("WAL batch cannot be admitted"));
    }
    // Hold the queue lock until the entire ordered group is visible to the writer.
    return DurableStore.super.appendAllAndSync(batch);
  }

  @Override
  public CompletionStage<List<WalRecord>> replay() {
    return enqueue(new Replay(new CompletableFuture<>()));
  }

  private synchronized <T> CompletionStage<T> enqueue(Work<T> work) {
    if (failure != null) {
      return CompletableFuture.failedStage(failure);
    }
    if (!accepting || queue.size() == capacity) {
      return CompletableFuture.failedStage(
          new RejectedExecutionException(accepting ? "WAL queue is full" : "WAL is closing"));
    }
    queue.addLast(work);
    notifyAll();
    return work.result().minimalCompletionStage();
  }

  /** Drains accepted work and closes the file, or reports the writer's terminal failure. */
  @Override
  public void close() throws IOException, InterruptedException {
    if (Thread.currentThread() == writer) {
      throw new IllegalStateException("Close the WAL from outside the writer thread");
    }
    synchronized (this) {
      accepting = false;
      notifyAll();
    }
    writer.join();
    if (failure != null) {
      throw new IOException("WAL writer failed", failure);
    }
  }

  private void runWriter() {
    Batch batch = null;
    try (file) {
      while ((batch = takeBatch()) != null) {
        if (batch.work().getFirst() instanceof Replay replay) {
          replay.result().complete(file.replay());
        } else {
          appendBatch(batch);
        }
      }
    } catch (IOException | InterruptedException | RuntimeException | Error cause) {
      fail(batch, cause);
      if (cause instanceof Error error) {
        throw error;
      }
    }
  }

  private synchronized Batch takeBatch() throws InterruptedException {
    while (queue.isEmpty() && accepting) {
      wait();
    }
    if (queue.isEmpty()) {
      return null;
    }
    int depth = queue.size();
    var first = queue.removeFirst();
    if (mode == Mode.STRICT || first instanceof Replay) {
      return new Batch(List.of(first), depth);
    }
    List<Work<?>> group = new ArrayList<>();
    group.add(first);
    while (queue.peekFirst() instanceof Append) {
      group.add(queue.removeFirst());
    }
    return new Batch(group, depth);
  }

  private void appendBatch(Batch batch) throws IOException {
    long bytes = 0;
    for (var work : batch.work()) {
      bytes += file.append(((Append) work).record());
    }
    long beforeSync = System.nanoTime();
    file.sync(syncer);
    samples.accept(
        new SyncSample(batch.depth(), System.nanoTime() - beforeSync, bytes, batch.work().size()));
    for (var work : batch.work()) {
      work.result().complete(null);
    }
  }

  private void fail(Batch batch, Throwable cause) {
    List<Work<?>> waiting;
    synchronized (this) {
      accepting = false;
      failure = cause;
      waiting = List.copyOf(queue);
      queue.clear();
    }
    if (batch != null) {
      batch.work().forEach(work -> work.result().completeExceptionally(cause));
    }
    waiting.forEach(work -> work.result().completeExceptionally(cause));
  }

  private sealed interface Work<T> {
    CompletableFuture<T> result();
  }

  private record Append(WalRecord record, CompletableFuture<Void> result) implements Work<Void> {}

  private record Replay(CompletableFuture<List<WalRecord>> result)
      implements Work<List<WalRecord>> {}

  private record Batch(List<Work<?>> work, int depth) {}
}
