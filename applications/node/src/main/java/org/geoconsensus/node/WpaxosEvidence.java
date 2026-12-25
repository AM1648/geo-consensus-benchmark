package org.geoconsensus.node;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.geoconsensus.wpaxos.WpaxosNode;

/** One out-of-band frontier capture and catch-up observation for the benchmark attempt. */
final class WpaxosEvidence {
  private final Path sync;
  private final Path data;
  private Map<Integer, Integer> reference;
  private boolean captured;
  private boolean caughtUp;

  WpaxosEvidence(Path sync, Path data) {
    this.sync = sync;
    this.data = data;
  }

  void sample(WpaxosNode node) throws Exception {
    Path target = sync.resolve("target-cutoff");
    if (Files.exists(target) && Files.notExists(data.resolve("target-activity.json"))) {
      long cutoff = Long.parseLong(Files.readString(target).strip());
      var activity = node.ownerActivity(cutoff).toCompletableFuture().get(2, TimeUnit.SECONDS);
      write(
          "target-activity.json",
          "{\"cutoffMonoNs\":"
              + activity.cutoffMonoNs()
              + ",\"sampledMonoNs\":"
              + activity.sampledMonoNs()
              + ",\"distinctRequests\":"
              + activity.distinctRequests()
              + ",\"ownedKeys\":"
              + activity.ownedKeys()
              + "}\n");
    }
    if (!captured && Files.exists(sync.resolve("wpaxos-capture"))) {
      long start = System.nanoTime();
      var frontier = node.frontier().toCompletableFuture().get(2, TimeUnit.SECONDS);
      String slots =
          new TreeMap<>(frontier)
              .entrySet().stream()
                  .map(entry -> "\"" + entry.getKey() + "\":" + entry.getValue())
                  .collect(Collectors.joining(","));
      write(
          "wpaxos-frontier.json",
          "{\"startMonoNs\":"
              + start
              + ",\"endMonoNs\":"
              + System.nanoTime()
              + ",\"decisions\":{"
              + slots
              + "}}\n");
      captured = true;
    }
    Path catchup = sync.resolve("wpaxos-reference");
    if (reference == null && Files.exists(catchup)) {
      reference = new HashMap<>();
      for (String line : Files.readAllLines(catchup)) {
        String[] parts = line.split(" ", 2);
        reference.put(Integer.parseInt(parts[0]), Integer.parseInt(parts[1]));
      }
    }
    if (!caughtUp
        && reference != null
        && node.appliedThrough(reference).toCompletableFuture().get(2, TimeUnit.SECONDS)) {
      write("wpaxos-catchup", System.nanoTime() + "\n");
      caughtUp = true;
    }
  }

  private void write(String name, String content) throws IOException {
    Path pending = Files.writeString(data.resolve(name + ".tmp"), content);
    Files.move(
        pending,
        data.resolve(name),
        StandardCopyOption.ATOMIC_MOVE,
        StandardCopyOption.REPLACE_EXISTING);
  }
}
