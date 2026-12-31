package org.geoconsensus.node;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.RegionId;
import org.geoconsensus.common.config.ClusterConfig;
import org.geoconsensus.common.config.NodeConfig;
import org.geoconsensus.common.kv.BenchmarkData;
import org.geoconsensus.paxos.PaxosQuorums;
import org.geoconsensus.raft.RaftNode;
import org.geoconsensus.storage.FileWal;
import org.geoconsensus.storage.WalRecord;
import org.geoconsensus.transport.grpc.GrpcLimits;
import org.geoconsensus.wpaxos.PhaseOnePolicy;
import org.geoconsensus.wpaxos.PhaseTwoStrategy;
import org.geoconsensus.wpaxos.WpaxosQuorums;
import org.snakeyaml.engine.v2.api.Load;
import org.snakeyaml.engine.v2.api.LoadSettings;

record NodeSettings(
    NodeConfig local,
    Path dataDirectory,
    ClusterConfig cluster,
    RaftNode.Timing timing,
    Duration peerTimeout,
    long seed,
    FileWal.Mode walMode,
    int keys,
    int intakeCapacity,
    int replicationWindow,
    GrpcLimits grpc,
    Map<NodeId, Double> geoScoresMs,
    PaxosQuorums paxosQuorums,
    WpaxosSettings wpaxos) {
  record WpaxosSettings(
      WpaxosQuorums quorums, int keys, PhaseTwoStrategy strategy, PhaseOnePolicy phaseOnePolicy) {}

  static NodeSettings load(Path path) throws IOException {
    var loader = new Load(LoadSettings.builder().build());
    Map<?, ?> config;
    try (var reader = Files.newBufferedReader(path)) {
      Object raw = loader.loadFromReader(reader);
      var required =
          new ArrayList<>(
              List.of(
                  "nodeId", "dataDirectory", "members", "timingMs", "seed", "walMode", "limits"));
      if (raw instanceof Map<?, ?> map) {
        for (String optional :
            List.of("geoScoresMs", "protocol", "simulationQuorums", "wpaxos", "keys")) {
          if (map.containsKey(optional)) {
            required.add(optional);
          }
        }
      }
      config = fields(raw, "node configuration", required.toArray(String[]::new));
    }
    var id = new NodeId(integer(config, "nodeId"));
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
    var cluster = new ClusterConfig(nodes);
    var local =
        cluster.nodes().stream()
            .filter(node -> node.id().equals(id))
            .findFirst()
            .orElseThrow(() -> new IllegalArgumentException("nodeId is outside fixed membership"));
    var timing =
        optionalFields(
            config.get("timingMs"),
            "timingMs",
            "initialElection",
            "heartbeat",
            "electionMin",
            "electionMax",
            "peerTimeout");
    long initialElectionNanos =
        timing.containsKey("initialElection") ? duration(timing, "initialElection").toNanos() : 0;
    var limits =
        optionalFields(
            config.get("limits"), "limits", "replicationWindow", "intake", "calls", "messageBytes");
    int window =
        limits.containsKey("replicationWindow")
            ? integer(limits, "replicationWindow")
            : RaftNode.REPLICATION_WINDOW;
    int intake = integer(limits, "intake");
    var grpc = new GrpcLimits(integer(limits, "calls"), integer(limits, "messageBytes"));
    if (intake <= 0 || intake >= grpc.inFlightCalls()) {
      throw new IllegalArgumentException("limits.calls must exceed positive limits.intake");
    }
    if (limits.containsKey("replicationWindow")
        && (window < 1
            || window > RaftNode.MAX_REPLICATION_WINDOW
            || window > intake
            || 2 * window > grpc.inFlightCalls() - intake)) {
      throw new IllegalArgumentException(
          "Invalid replication window or insufficient peer call capacity");
    }
    if (grpc.messageBytes() < 2048 || grpc.messageBytes() > WalRecord.MAX_PAYLOAD_BYTES / 4) {
      throw new IllegalArgumentException("limits.messageBytes is outside the Raft frame bounds");
    }
    String protocol = config.containsKey("protocol") ? string(config, "protocol") : "raft";
    if (config.containsKey("simulationQuorums") && !protocol.equals("flexible-multipaxos")) {
      throw new IllegalArgumentException("Only Flexible Multi-Paxos accepts test quorum sizes");
    }
    PaxosQuorums paxos =
        switch (protocol) {
          case "raft", "raft-geolm", "wpaxos" -> null;
          case "multipaxos" -> PaxosQuorums.majority(nodes.size());
          case "flexible-multipaxos" -> {
            if (config.containsKey("simulationQuorums")) {
              if (nodes.size() > 7) {
                throw new IllegalArgumentException("Test quorums require at most seven members");
              }
              var sizes =
                  fields(
                      config.get("simulationQuorums"), "simulationQuorums", "phaseOne", "phaseTwo");
              yield new PaxosQuorums(
                  nodes.size(), integer(sizes, "phaseOne"), integer(sizes, "phaseTwo"));
            }
            yield PaxosQuorums.productionFlexible(nodes.size());
          }
          default -> throw new IllegalArgumentException("Unknown node protocol: " + protocol);
        };
    if (config.containsKey("geoScoresMs") && (paxos != null || protocol.equals("wpaxos"))
        || protocol.equals("raft-geolm") && !config.containsKey("geoScoresMs")) {
      throw new IllegalArgumentException("Geographic scores apply only to GeoLM");
    }
    if (paxos != null && (2 * window + 8 > grpc.inFlightCalls() - intake || window > intake)) {
      throw new IllegalArgumentException("Insufficient Paxos peer call capacity");
    }
    if (config.containsKey("wpaxos") != protocol.equals("wpaxos")) {
      throw new IllegalArgumentException("Only WPaxos uses the wpaxos node settings");
    }
    WpaxosSettings wpaxos = null;
    if (protocol.equals("wpaxos")) {
      var raw = config.get("wpaxos");
      var wp =
          raw instanceof Map<?, ?> map && map.containsKey("phaseOne")
              ? fields(raw, "wpaxos", "phaseOne", "phaseTwo", "seed", "keys", "nearby")
              : optionalFields(raw, "wpaxos", "phaseTwo", "seed", "keys", "nearby");
      var phaseOnePolicy = PhaseOnePolicy.EXISTING;
      if (wp.containsKey("phaseOne")) {
        var phaseOne = fields(wp.get("phaseOne"), "phaseOne", "policy", "expansionMs");
        phaseOnePolicy = PhaseOnePolicy.valueOf(string(phaseOne, "policy"));
        if (phaseOnePolicy.expansionNanos(
                duration(timing, "heartbeat").toNanos(), duration(timing, "electionMax").toNanos())
            != Duration.ofMillis(number(phaseOne, "expansionMs")).toNanos()) {
          throw new IllegalArgumentException("Inconsistent WPaxos Phase 1 expansion");
        }
      }
      var strategy = PhaseTwoStrategy.EARLY_FALLBACK;
      if (wp.containsKey("phaseTwo")) {
        var replication = fields(wp.get("phaseTwo"), "phaseTwo", "strategy", "fallbackMs");
        strategy = PhaseTwoStrategy.valueOf(string(replication, "strategy"));
        if (strategy.fallbackNanos(
                duration(timing, "heartbeat").toNanos(), duration(timing, "electionMin").toNanos())
            != Duration.ofMillis(number(replication, "fallbackMs")).toNanos()) {
          throw new IllegalArgumentException("Inconsistent WPaxos Phase 2 fallback");
        }
      }
      if (!(wp.get("nearby") instanceof Map<?, ?> distances)) {
        throw new IllegalArgumentException(
            "wpaxos.nearby must contain every region's ordered neighbors");
      }
      var nearby = new HashMap<RegionId, List<RegionId>>();
      for (var entry : distances.entrySet()) {
        if (!(entry.getKey() instanceof String region)
            || !(entry.getValue() instanceof List<?> order)
            || order.stream().anyMatch(value -> !(value instanceof String))) {
          throw new IllegalArgumentException("Invalid WPaxos neighbors");
        }
        nearby.put(
            new RegionId(region),
            order.stream().map(value -> new RegionId((String) value)).toList());
      }
      int keys = integer(wp, "keys");
      if (keys < 1
          || keys > BenchmarkData.KEY_COUNT
          || window > intake
          || 3 * window + 8 > grpc.inFlightCalls() - intake) {
        throw new IllegalArgumentException("Invalid WPaxos key or peer capacity");
      }
      wpaxos =
          new WpaxosSettings(new WpaxosQuorums(cluster, nearby), keys, strategy, phaseOnePolicy);
    }
    int keys =
        config.containsKey("keys")
            ? integer(config, "keys")
            : wpaxos == null ? BenchmarkData.KEY_COUNT : wpaxos.keys();
    if (keys < 1 || keys > BenchmarkData.KEY_COUNT || wpaxos != null && keys != wpaxos.keys()) {
      throw new IllegalArgumentException("Invalid or inconsistent benchmark key count");
    }
    var peerTimeout = duration(timing, "peerTimeout");
    var geoScores = new HashMap<NodeId, Double>();
    if (config.containsKey("geoScoresMs")) {
      if (!(config.get("geoScoresMs") instanceof Map<?, ?> scores)
          || scores.size() != nodes.size()
          || nodes.stream()
              .anyMatch(
                  node -> !(scores.get(Integer.toString(node.id().value())) instanceof Number))) {
        throw new IllegalArgumentException("geoScoresMs must specify every member ID");
      }
      for (var node : nodes) {
        double score = ((Number) scores.get(Integer.toString(node.id().value()))).doubleValue();
        if (!Double.isFinite(score) || score < 0) {
          throw new IllegalArgumentException("geoScoresMs must be finite and nonnegative");
        }
        geoScores.put(node.id(), score);
      }
      if (grpc.inFlightCalls() - intake < 2 * window + 1) {
        throw new IllegalArgumentException("GeoLM requires a peer call slot for TimeoutNow");
      }
    }
    return new NodeSettings(
        local,
        path.toAbsolutePath().getParent().resolve(string(config, "dataDirectory")).normalize(),
        cluster,
        new RaftNode.Timing(
            duration(timing, "heartbeat").toNanos(),
            duration(timing, "electionMin").toNanos(),
            duration(timing, "electionMax").toNanos(),
            initialElectionNanos),
        peerTimeout,
        number(config, "seed"),
        FileWal.Mode.valueOf(string(config, "walMode")),
        keys,
        intake,
        window,
        grpc,
        Map.copyOf(geoScores),
        paxos,
        wpaxos);
  }

  private static Map<?, ?> fields(Object value, String label, String... names) {
    if (!(value instanceof Map<?, ?> map) || !map.keySet().equals(Set.of(names))) {
      throw new IllegalArgumentException(label + " requires fields " + List.of(names));
    }
    return map;
  }

  private static Map<?, ?> optionalFields(
      Object value, String label, String optional, String... names) {
    if (value instanceof Map<?, ?> map && map.containsKey(optional)) {
      var required = new ArrayList<>(List.of(names));
      required.add(optional);
      return fields(value, label, required.toArray(String[]::new));
    }
    return fields(value, label, names);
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

  private static Duration duration(Map<?, ?> map, String field) {
    var duration = Duration.ofMillis(number(map, field));
    if (duration.toNanos() <= 0) {
      throw new IllegalArgumentException(field + " must be positive");
    }
    return duration;
  }
}
