package org.geoconsensus.wpaxos;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.paxos.PaxosMessage.Fetch;
import org.geoconsensus.wpaxos.WpaxosPacket.History;
import org.geoconsensus.wpaxos.WpaxosPacket.Slot;

/** A bounded inventory and fetch window for one peer's append-only decision journal. */
final class WpaxosHistory {
  private final NodeId peer;
  private final int window;
  private final Map<Integer, Slot> advertised = new HashMap<>();
  private final Set<Integer> probes = new HashSet<>();
  private final Set<Slot> fetches = new HashSet<>();
  private int cursor;
  private int end = Integer.MAX_VALUE;
  private long lastProgress;
  private long retryAt;

  WpaxosHistory(NodeId peer, int cursor, int window, long now, long retryDelay) {
    this.peer = peer;
    this.cursor = cursor;
    this.window = window;
    lastProgress = now;
    retryAt = now + retryDelay;
  }

  NodeId peer() {
    return peer;
  }

  int cursor() {
    return cursor;
  }

  boolean finished() {
    return cursor >= end;
  }

  boolean stalled(long now, long timeout) {
    return now - lastProgress >= timeout;
  }

  boolean advertise(History history, long now) {
    int index = history.after();
    if (index < cursor || (long) index >= (long) cursor + window) {
      return false;
    }
    if (history.slot() == null) {
      end = Math.min(end, index);
      return false;
    }
    if (index >= end || advertised.putIfAbsent(index, history.slot()) != null) {
      return false;
    }
    lastProgress = now;
    return true;
  }

  void retry(long now, long delay) {
    if (now - retryAt >= 0) {
      probes.clear();
      fetches.clear();
      retryAt = now + delay;
    }
  }

  void pump(long now, Predicate<Slot> known, Consumer<WpaxosPacket> send) {
    Slot head = advertised.get(cursor);
    while (cursor < end && head != null && known.test(head)) {
      advertised.remove(cursor);
      probes.remove(cursor++);
      fetches.remove(head);
      lastProgress = now;
      head = advertised.get(cursor);
    }
    int through = (int) Math.min(end, (long) cursor + window);
    for (int index = cursor; index < through; index++) {
      Slot slot = advertised.get(index);
      if (slot == null) {
        if (probes.add(index)) {
          send.accept(new WpaxosPacket.ReadHistory(index));
        }
      } else if (!known.test(slot) && fetches.add(slot)) {
        send.accept(new WpaxosPacket.ObjectMessage(slot.key(), new Fetch(slot.slot())));
      }
    }
  }
}
