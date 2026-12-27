package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.opentmf.outbox.OutboxEvent;
import org.opentmf.outbox.OutboxProperties;

/** Whose turn it is among the rows with a key and those without, while the pod leaves rows. */
class OutboxTwoKindsTests {

  private static final OutboxEvent KEYED_1 = row("a");
  private static final OutboxEvent KEYED_2 = row("b");
  private static final OutboxEvent UNKEYED_1 = row(null);
  private static final OutboxEvent UNKEYED_2 = row(null);
  private static final List<OutboxEvent> ALL = List.of(KEYED_1, KEYED_2, UNKEYED_1, UNKEYED_2);

  private static OutboxEvent row(String key) {
    OutboxEvent row = new OutboxEvent();
    row.setOrderingKey(key);
    return row;
  }

  @Test
  void aTurnOver_isTheOtherKinds_andGoesOnBehindTheRowsGoneThrough() {
    OutboxTwoKinds kinds = new OutboxTwoKinds(ALL, false);

    assertThat(kinds.turn()).containsExactly(KEYED_1, KEYED_2);
    kinds.over(1);
    assertThat(kinds.turn()).containsExactly(UNKEYED_1, UNKEYED_2);
    kinds.over(2);
    assertThat(kinds.turn()).containsExactly(KEYED_2);

    assertThat(kinds.lastKeyed()).isSameAs(KEYED_1);
    assertThat(kinds.lastUnkeyed()).isSameAs(UNKEYED_2);
    assertThat(kinds.left(false)).containsExactly(KEYED_2);
    assertThat(kinds.left(true)).isEmpty();
  }

  @Test
  void theNextClaim_beginsWithTheKindWhoseTurnItIs() {
    OutboxTwoKinds first = new OutboxTwoKinds(ALL, false);
    first.turn();
    first.over(1);
    assertThat(first.unkeyedNext()).isTrue();

    OutboxTwoKinds next = new OutboxTwoKinds(ALL, first.unkeyedNext());
    assertThat(next.turn()).containsExactly(UNKEYED_1, UNKEYED_2);
    next.over(1);
    assertThat(next.unkeyedNext()).isFalse();
  }

  /**
   * A window of rows left, then a healthy row that fills the room: the rows without a key are next
   * again, though this claim has gone through all it had read of them.
   */
  @Test
  void aKindReadToItsEnd_keepsItsNextTurn() {
    OutboxTwoKinds kinds = new OutboxTwoKinds(ALL, true);
    kinds.over(kinds.turn().size()); // left, every one
    kinds.turn();
    kinds.over(1); // taken: the room is full

    assertThat(kinds.anyLeft()).isTrue();
    assertThat(kinds.unkeyedNext()).isTrue();
  }

  @Test
  void aKindWithNoRowLeft_givesItsTurnToTheOther() {
    OutboxTwoKinds kinds = new OutboxTwoKinds(List.of(KEYED_1, KEYED_2), true);

    assertThat(kinds.turn()).containsExactly(KEYED_1, KEYED_2);
    kinds.over(1);
    assertThat(kinds.turn()).containsExactly(KEYED_2);
    kinds.over(1);
    assertThat(kinds.anyLeft()).isFalse();
    assertThat(kinds.lastUnkeyed()).isNull();
  }

  /** With the priority classes on each class has a turn of its own, kept while rows are left. */
  @Test
  void theTurnOfOneClass_isNotAnothers_andIsForgottenOnceThePodLeavesNothing() {
    OutboxPriorityTurns turns =
        new OutboxPriorityTurns(new OutboxProperties.Priority.ReservedShare());
    turns.owe(1, true);
    turns.unkeyedNext(OutboxPriorityTurns.NORMAL, true);

    assertThat(turns.unkeyedNext(OutboxPriorityTurns.HIGH)).isFalse();
    assertThat(turns.unkeyedNext(OutboxPriorityTurns.NORMAL)).isTrue();
    assertThat(turns.unkeyedNext(OutboxPriorityTurns.LOW)).isFalse();

    turns.owe(1, false); // a claim of a pod that leaves nothing
    turns.unkeyedNext(OutboxPriorityTurns.NORMAL, true);
    assertThat(turns.unkeyedNext(OutboxPriorityTurns.NORMAL)).isFalse();
  }
}
