package org.geoconsensus.transport;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.time.TimerScheduler;

/** Peer channels and link faults driven on the single simulation thread. */
public final class SimulatedNetwork<M> {
  @FunctionalInterface
  public interface DeliveryPlan<M> {
    /** Returns each copy's delay in nanoseconds. An empty list models a dropped message. */
    List<Long> delays(NodeId source, NodeId destination, M message);
  }

  private final TimerScheduler scheduler;
  private final Set<NodeId> members;
  private final DeliveryPlan<M> plan;
  private final Map<NodeId, Endpoint> endpoints = new HashMap<>();
  private final Set<Link> blockedLinks = new HashSet<>();

  public SimulatedNetwork(TimerScheduler scheduler, Set<NodeId> members, DeliveryPlan<M> plan) {
    this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
    this.members = Set.copyOf(members);
    this.plan = Objects.requireNonNull(plan, "plan");
  }

  /** Opens a new endpoint incarnation. Receivers should throw on rejected intake. */
  public Endpoint open(NodeId node, BiConsumer<NodeId, M> receiver) {
    requireMember(node);
    var endpoint = new Endpoint(node, Objects.requireNonNull(receiver, "receiver"));
    if (endpoints.putIfAbsent(node, endpoint) != null) {
      throw new IllegalStateException("Endpoint already open: " + node);
    }
    return endpoint;
  }

  /** Blocks or heals both directions. The link is checked at send and at delivery. */
  public void setLinkBlocked(NodeId a, NodeId b, boolean blocked) {
    requireMember(a);
    requireMember(b);
    var link = Link.between(a, b);
    if (blocked) {
      blockedLinks.add(link);
    } else {
      blockedLinks.remove(link);
    }
  }

  public final class Endpoint implements PeerTransport<M>, AutoCloseable {
    private final NodeId node;
    private final BiConsumer<NodeId, M> receiver;

    private Endpoint(NodeId node, BiConsumer<NodeId, M> receiver) {
      this.node = node;
      this.receiver = receiver;
    }

    /**
     * Completes after all planned copies are attempted. At least one copy must be accepted by the
     * destination's original endpoint. Packets sent before a source closes may still arrive.
     */
    @Override
    public CompletionStage<Void> send(NodeId destination, M message) {
      requireMember(destination);
      Objects.requireNonNull(message, "message");
      if (node.equals(destination)) {
        if (endpoints.get(node) != this) {
          return CompletableFuture.failedStage(new IOException("Endpoint closed: " + node));
        }
        try {
          receiver.accept(node, message);
          return CompletableFuture.completedStage(null);
        } catch (RuntimeException cause) {
          return CompletableFuture.failedStage(cause);
        }
      }
      var link = Link.between(node, destination);
      var target = endpoints.get(destination);
      if (endpoints.get(node) != this || target == null || blockedLinks.contains(link)) {
        return CompletableFuture.failedStage(new IOException("Peer link unavailable: " + link));
      }

      List<Long> delays = List.copyOf(plan.delays(node, destination, message));
      if (delays.isEmpty()) {
        return CompletableFuture.failedStage(new IOException("Simulated packet loss: " + link));
      }

      var send = new PendingSend(delays.size());
      var timers = new ArrayList<TimerScheduler.Timer>();
      try {
        for (long delay : delays) {
          timers.add(
              scheduler.schedule(delay, () -> send.finishCopy(deliver(target, link, message))));
        }
      } catch (RuntimeException cause) {
        timers.forEach(TimerScheduler.Timer::cancel);
        send.result.completeExceptionally(cause);
      }
      return send.result.minimalCompletionStage();
    }

    private Throwable deliver(Endpoint target, Link link, M message) {
      if (endpoints.get(target.node) != target || blockedLinks.contains(link)) {
        return new IOException("Peer link unavailable at delivery: " + link);
      }
      try {
        target.receiver.accept(node, message);
        return null;
      } catch (RuntimeException cause) {
        return cause;
      }
    }

    @Override
    public void close() {
      endpoints.remove(node, this);
    }
  }

  private void requireMember(NodeId node) {
    if (!members.contains(Objects.requireNonNull(node, "node"))) {
      throw new IllegalArgumentException("Unknown node: " + node);
    }
  }

  private record Link(NodeId first, NodeId second) {
    static Link between(NodeId a, NodeId b) {
      if (a.equals(b)) {
        throw new IllegalArgumentException("Peer link requires two distinct nodes");
      }
      return a.value() < b.value() ? new Link(a, b) : new Link(b, a);
    }
  }

  private static final class PendingSend {
    private final CompletableFuture<Void> result = new CompletableFuture<>();
    private int remaining;
    private boolean accepted;
    private Throwable failure;

    private PendingSend(int copies) {
      remaining = copies;
    }

    private void finishCopy(Throwable cause) {
      if (cause == null) {
        accepted = true;
      } else if (failure == null) {
        failure = cause;
      }
      if (--remaining == 0) {
        if (accepted) {
          result.complete(null);
        } else {
          result.completeExceptionally(failure);
        }
      }
    }
  }
}
