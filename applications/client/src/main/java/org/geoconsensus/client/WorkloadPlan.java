package org.geoconsensus.client;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RegionId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.config.NodeConfig;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.common.kv.KvCommand;

/** A streaming arrival plan whose draws depend only on the effective workload and region. */
final class WorkloadPlan {
  record Arrival(
      long scheduledNanos,
      long sequence,
      int keyIndex,
      boolean read,
      long payloadSeed,
      Long writeId) {}

  private final ClientSettings settings;
  private final ClientId clientId;
  private final List<RegionId> regions;
  private final int home;
  private final SplittableRandom arrivals;
  private final SplittableRandom keys;
  private final SplittableRandom operations;
  private final SplittableRandom values;
  private final List<NodeId> proxies;
  private final Map<Integer, double[]> zipf = new HashMap<>();
  private final double meanNanos;
  private final double rampNanos;
  private long sequence;
  private double fullRateNanos;

  WorkloadPlan(ClientSettings settings) {
    this.settings = settings;
    clientId = settings.clientId();
    regions =
        settings.cluster().nodes().stream()
            .map(NodeConfig::regionId)
            .distinct()
            .sorted(Comparator.comparing(RegionId::value))
            .toList();
    home = regions.indexOf(settings.region());
    if (regions.size() > settings.workload().keys()
        || (regions.size() == 1
            && settings.workload().locality() != ClientSettings.Locality.GLOBAL)) {
      throw new IllegalArgumentException("Key locality requires a valid multi-region keyspace");
    }
    var root = new SplittableRandom(settings.workload().seed());
    var regional = root.split();
    for (int i = 0; i < home; i++) {
      regional = root.split();
    }
    arrivals = regional.split();
    keys = regional.split();
    operations = regional.split();
    values = regional.split();
    var permutation = regional.split();
    var local =
        new ArrayList<>(
            settings.cluster().nodes().stream()
                .filter(node -> settings.region().equals(node.regionId()))
                .map(NodeConfig::id)
                .sorted(Comparator.comparingInt(NodeId::value))
                .toList());
    for (int i = local.size() - 1; i > 0; i--) {
      Collections.swap(local, i, permutation.nextInt(i + 1));
    }
    proxies = List.copyOf(local);
    meanNanos = 1_000_000_000.0 * regions.size() / settings.workload().globalRate();
    rampNanos = 1_000_000_000.0 * settings.workload().rampUpSeconds();
    if (settings.workload().distribution() == ClientSettings.Distribution.ZIPF) {
      for (int i = 0; i < regions.size(); i++) {
        zipf.computeIfAbsent(
            poolSize(i), size -> cumulativeZipf(size, settings.workload().zipfExponent()));
      }
    }
  }

  int regionIndex() {
    return home;
  }

  int regionCount() {
    return regions.size();
  }

  List<NodeId> proxies() {
    return proxies;
  }

  Arrival next() {
    fullRateNanos += -StrictMath.log1p(-arrivals.nextDouble()) * meanNanos;
    // Invert the cumulative intensity in full-rate time. Inside the ramp it is
    // t²/(2D), and after the ramp it is t - D/2.
    double elapsedNanos =
        fullRateNanos < rampNanos / 2
            ? StrictMath.sqrt(2 * rampNanos * fullRateNanos)
            : fullRateNanos + rampNanos / 2;
    if (!(elapsedNanos < settings.durationNanos())) {
      return null;
    }
    return at((long) elapsedNanos);
  }

  Arrival at(long scheduledNanos) {
    int pool = choosePool();
    int size = poolSize(pool);
    boolean read = operations.nextInt(100) < settings.workload().readPercent();
    long ordinal = sequence;
    sequence = Math.incrementExact(sequence);
    Long writeId = read ? null : writeId(ordinal);
    return new Arrival(
        scheduledNanos, ordinal, poolStart(pool) + rank(size), read, values.nextLong(), writeId);
  }

  KvCommand command(Arrival arrival) {
    var id = new RequestId(clientId, arrival.sequence());
    String key = BenchmarkData.key(arrival.keyIndex());
    return arrival.read()
        ? new KvCommand.Get(id, key)
        : new KvCommand.Put(
            id, key, BenchmarkData.writeValue(arrival.writeId(), arrival.payloadSeed()));
  }

  private int choosePool() {
    int homePercent = settings.workload().locality().homePercent;
    if (homePercent == 0) {
      return keys.nextInt(regions.size());
    }
    if (keys.nextInt(100) < homePercent) {
      return home;
    }
    int other = keys.nextInt(regions.size() - 1);
    return other < home ? other : other + 1;
  }

  private int poolStart(int pool) {
    return pool * (settings.workload().keys() / regions.size())
        + Math.min(pool, settings.workload().keys() % regions.size());
  }

  private int poolSize(int pool) {
    return poolStart(pool + 1) - poolStart(pool);
  }

  private int rank(int size) {
    var cumulative = zipf.get(size);
    if (cumulative == null) {
      return keys.nextInt(size);
    }
    int index = Arrays.binarySearch(cumulative, keys.nextDouble(cumulative[size - 1]));
    return index >= 0 ? index : -index - 1;
  }

  private long writeId(long ordinal) {
    long request = Math.addExact(Math.multiplyExact(ordinal, 65_536), settings.incarnation());
    return Math.addExact(Math.multiplyExact(request, regions.size()), home);
  }

  private static double[] cumulativeZipf(int size, double exponent) {
    var cumulative = new double[size];
    double total = 0;
    for (int i = 0; i < size; i++) {
      total += 1.0 / StrictMath.pow(i + 1, exponent);
      cumulative[i] = total;
    }
    return cumulative;
  }
}
