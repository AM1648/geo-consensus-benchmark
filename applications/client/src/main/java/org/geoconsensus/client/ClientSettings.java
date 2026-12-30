package org.geoconsensus.client;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RegionId;
import org.geoconsensus.common.config.ClusterConfig;
import org.geoconsensus.common.config.NodeConfig;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.transport.grpc.GrpcLimits;
import org.snakeyaml.engine.v2.api.Load;
import org.snakeyaml.engine.v2.api.LoadSettings;

record ClientSettings(
    String runId,
    RegionId region,
    int incarnation,
    ClusterConfig cluster,
    Path outputDirectory,
    long startEpochMillis,
    long durationNanos,
    Workload workload,
    int maxOutstanding,
    int journalCapacity,
    GrpcLimits grpc,
    int closedLoopConcurrency,
    int closedLoopRampSeconds,
    List<Integer> retryBackoffMs) {

  static final List<Integer> OFFICIAL_BACKOFF = List.of(100, 200, 400);

  private static List<Integer> retryBackoff(Map<?, ?> config) {
    if (!config.containsKey("diagnosticRetry")) {
      return OFFICIAL_BACKOFF;
    }
    var retry =
        fields(
            config.get("diagnosticRetry"),
            "diagnosticRetry",
            "policy",
            "backoffMs",
            "totalAttempts",
            "attemptTimeoutMs",
            "logicalDeadlineMs",
            "jitter");
    List<Integer> backoff =
        switch (string(retry, "policy")) {
          case "A" -> OFFICIAL_BACKOFF;
          case "B" -> List.of(100);
          case "C" -> List.of(500);
          case "D" -> List.of();
          default -> throw new IllegalArgumentException("Invalid diagnostic retry policy");
        };
    if (!backoff.equals(retry.get("backoffMs"))
        || integer(retry, "totalAttempts") != backoff.size() + 1
        || integer(retry, "attemptTimeoutMs") != 2000
        || integer(retry, "logicalDeadlineMs") != 9000
        || !Boolean.FALSE.equals(retry.get("jitter"))
        || config.containsKey("closedLoopConcurrency")
            && integer(config, "closedLoopConcurrency") != 0) {
      throw new IllegalArgumentException("Invalid open-loop diagnostic retry settings");
    }
    return backoff;
  }

  record Workload(
      long seed,
      double globalRate,
      int readPercent,
      Distribution distribution,
      Locality locality,
      int keys,
      double zipfExponent,
      int rampUpSeconds) {
    Workload(
        long seed,
        double globalRate,
        int readPercent,
        Distribution distribution,
        Locality locality) {
      this(seed, globalRate, readPercent, distribution, locality, BenchmarkData.KEY_COUNT, 0.99, 0);
    }

    Workload {
      if (!Double.isFinite(zipfExponent) || zipfExponent <= 0) {
        throw new IllegalArgumentException("Zipf exponent must be finite and positive");
      }
      if (keys < 1 || keys > BenchmarkData.KEY_COUNT) {
        throw new IllegalArgumentException("Invalid workload key count");
      }
      if (!Double.isFinite(globalRate) || globalRate <= 0) {
        throw new IllegalArgumentException("globalRate must be finite and positive");
      }
      if (rampUpSeconds < 0) {
        throw new IllegalArgumentException("rampUpSeconds must be nonnegative");
      }
      if (readPercent != 10 && readPercent != 50 && readPercent != 90) {
        throw new IllegalArgumentException("readPercent must be 10, 50, or 90");
      }
    }
  }

  enum Distribution {
    UNIFORM,
    ZIPF
  }

  enum Locality {
    GLOBAL(0),
    LOCAL_80(80),
    LOCAL_95(95);

    final int homePercent;

    Locality(int homePercent) {
      this.homePercent = homePercent;
    }
  }

  ClientSettings {
    if (cluster.nodes().stream().noneMatch(node -> node.regionId().equals(region))) {
      throw new IllegalArgumentException("The selected region has no replicas");
    }
    if (incarnation < 0
        || incarnation > 65535
        || startEpochMillis < 0
        || durationNanos <= 0
        || maxOutstanding <= 0
        || journalCapacity <= 0
        || closedLoopConcurrency < 0
        || closedLoopConcurrency > maxOutstanding) {
      throw new IllegalArgumentException("Invalid incarnation, schedule, or capacity");
    }
    if (grpc.messageBytes() < 2048) {
      throw new IllegalArgumentException("limits.messageBytes must fit a full register response");
    }
    if (closedLoopRampSeconds < 0
        || (closedLoopRampSeconds > 0
            && (closedLoopConcurrency == 0
                || Duration.ofSeconds(closedLoopRampSeconds).toNanos() >= durationNanos))) {
      throw new IllegalArgumentException(
          "Concurrency ramp requires a closed-loop workload longer than the ramp");
    }
    if (workload.rampUpSeconds() > 0
        && (closedLoopConcurrency > 0
            || Duration.ofSeconds(workload.rampUpSeconds()).toNanos() >= durationNanos)) {
      throw new IllegalArgumentException(
          "Ramp-up requires an open-loop workload longer than the ramp");
    }
  }

  ClientId clientId() {
    return new ClientId(runId + ":" + region.value() + ":" + incarnation);
  }

  static ClientSettings load(Path path) throws IOException {
    var loader = new Load(LoadSettings.builder().build());
    Map<?, ?> config;
    try (var reader = Files.newBufferedReader(path)) {
      config =
          fields(
              loader.loadFromReader(reader),
              "client configuration",
              Set.of("closedLoopConcurrency", "closedLoopRampSeconds", "diagnosticRetry"),
              "runId",
              "region",
              "incarnation",
              "outputDirectory",
              "startEpochMillis",
              "durationMs",
              "workload",
              "limits",
              "members");
    }
    if (!(config.get("members") instanceof List<?> members)) {
      throw new IllegalArgumentException("members must be a list");
    }
    var nodes = new ArrayList<NodeConfig>();
    for (Object member : members) {
      var node = fields(member, "member", "id", "region", "host", "port");
      nodes.add(
          new NodeConfig(
              new NodeId(integer(node, "id")),
              new RegionId(string(node, "region")),
              new InetSocketAddress(string(node, "host"), integer(node, "port"))));
    }
    var workload =
        fields(
            config.get("workload"),
            "workload",
            Set.of("keys", "zipfExponent", "rampUpSeconds"),
            "seed",
            "globalRate",
            "readPercent",
            "distribution",
            "locality");
    if (!(workload.get("globalRate") instanceof Number rate)) {
      throw new IllegalArgumentException("globalRate must be a number");
    }
    var exponent = workload.containsKey("zipfExponent") ? workload.get("zipfExponent") : 0.99;
    if (!(exponent instanceof Number zipfExponent)) {
      throw new IllegalArgumentException("zipfExponent must be a number");
    }
    var limits =
        fields(config.get("limits"), "limits", "outstanding", "journalRows", "messageBytes");
    int outstanding = integer(limits, "outstanding");
    return new ClientSettings(
        string(config, "runId"),
        new RegionId(string(config, "region")),
        integer(config, "incarnation"),
        new ClusterConfig(nodes),
        path.toAbsolutePath().getParent().resolve(string(config, "outputDirectory")).normalize(),
        number(config, "startEpochMillis"),
        Duration.ofMillis(number(config, "durationMs")).toNanos(),
        new Workload(
            number(workload, "seed"),
            rate.doubleValue(),
            integer(workload, "readPercent"),
            Distribution.valueOf(string(workload, "distribution")),
            Locality.valueOf(string(workload, "locality")),
            workload.containsKey("keys") ? integer(workload, "keys") : BenchmarkData.KEY_COUNT,
            zipfExponent.doubleValue(),
            workload.containsKey("rampUpSeconds") ? integer(workload, "rampUpSeconds") : 0),
        outstanding,
        integer(limits, "journalRows"),
        new GrpcLimits(outstanding, integer(limits, "messageBytes")),
        config.containsKey("closedLoopConcurrency") ? integer(config, "closedLoopConcurrency") : 0,
        config.containsKey("closedLoopRampSeconds") ? integer(config, "closedLoopRampSeconds") : 0,
        retryBackoff(config));
  }

  private static Map<?, ?> fields(Object value, String label, String... names) {
    return fields(value, label, Set.of(), names);
  }

  private static Map<?, ?> fields(
      Object value, String label, Set<String> optional, String... names) {
    if (value instanceof Map<?, ?> map) {
      var required = new java.util.HashSet<>(map.keySet());
      required.removeAll(optional);
      if (required.equals(Set.of(names))) {
        return map;
      }
    }
    throw new IllegalArgumentException(label + " requires fields " + List.of(names));
  }

  private static String string(Map<?, ?> map, String field) {
    if (map.get(field) instanceof String value && !value.isBlank()) {
      return value;
    }
    throw new IllegalArgumentException(field + " must be a nonblank string");
  }

  private static long number(Map<?, ?> map, String field) {
    return switch (map.get(field)) {
      case Integer n -> n.longValue();
      case Long n -> n;
      case null, default -> throw new IllegalArgumentException(field + " must be an integer");
    };
  }

  private static int integer(Map<?, ?> map, String field) {
    return Math.toIntExact(number(map, field));
  }
}
