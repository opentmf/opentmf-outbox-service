package org.opentmf.outbox.internal;

import java.util.List;
import org.opentmf.outbox.OutboxEvent;

/**
 * The candidates of a claim while the pod leaves rows (1.13.0): those with an ordering key and
 * those without, gone through in turns. A turn ends when a row is TAKEN - on its turn a kind is
 * read past every row that is left - and whose turn it is carries over to the next claim. So
 * neither a backlog that is left nor healthy rows that fill the room, even a room of one, keep the
 * other kind's rows from being read past.
 */
final class OutboxTwoKinds {

  private final List<OutboxEvent> keyed;
  private final List<OutboxEvent> unkeyed;
  private int keyedSeen;
  private int unkeyedSeen;
  private boolean unkeyedNext;

  /**
   * @param candidates the rows of both kinds, each kind in its own order
   * @param unkeyedNext whether the rows without a key have the first turn
   */
  OutboxTwoKinds(List<OutboxEvent> candidates, boolean unkeyedNext) {
    this.keyed = candidates.stream().filter(row -> row.getOrderingKey() != null).toList();
    this.unkeyed = candidates.stream().filter(row -> row.getOrderingKey() == null).toList();
    this.unkeyedNext = unkeyedNext;
  }

  /** Whether the claim has rows of either kind to go through. */
  boolean anyLeft() {
    return !left(false).isEmpty() || !left(true).isEmpty();
  }

  /**
   * Begins a turn: the rows not gone through of the kind whose turn it is - or of the other, which
   * takes the turn over when none is left.
   */
  List<OutboxEvent> turn() {
    if (left(unkeyedNext).isEmpty()) {
      unkeyedNext = !unkeyedNext;
    }
    return left(unkeyedNext);
  }

  /** The turn is over: the claim went through the first {@code rows} rows of it. */
  void over(int rows) {
    if (unkeyedNext) {
      unkeyedSeen += rows;
    } else {
      keyedSeen += rows;
    }
    unkeyedNext = !unkeyedNext;
  }

  /** Whether the rows without a key have the next turn: the next claim's first. */
  boolean unkeyedNext() {
    return unkeyedNext;
  }

  /** The rows of one kind the claim did not go through. */
  List<OutboxEvent> left(boolean withoutKey) {
    return withoutKey
        ? unkeyed.subList(unkeyedSeen, unkeyed.size())
        : keyed.subList(keyedSeen, keyed.size());
  }

  /** The last row with a key the claim went through; null = none. */
  OutboxEvent lastKeyed() {
    return keyedSeen == 0 ? null : keyed.get(keyedSeen - 1);
  }

  /** The last row without a key the claim went through; null = none. */
  OutboxEvent lastUnkeyed() {
    return unkeyedSeen == 0 ? null : unkeyed.get(unkeyedSeen - 1);
  }
}
