package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.opentmf.outbox.OutboxEvent;
import org.opentmf.outbox.OutboxProperties;
import org.opentmf.outbox.internal.OutboxPriorityTurns.Pick;

/** The claim by priority class's per-pod state: the owed rows, the cursors, the sweep. */
class OutboxPriorityTurnsTests {

  private static final String[] NO_SWEEP = new String[4];

  private static OutboxPriorityTurns turns() {
    return new OutboxPriorityTurns(new OutboxProperties().getPriority().getReservedShare());
  }

  private static Pick pick(long id, String key, int walk, long pos, Integer keyPos) {
    OutboxEvent row = new OutboxEvent();
    row.setId(id);
    row.setOrderingKey(key);
    return new Pick(row, walk, pos, keyPos);
  }

  private static String[] until(String high, String normal, String low) {
    return new String[] {null, high, normal, low};
  }

  /** The owed rows of one claim, leased: what a standing flood of every class does. */
  private static int[] claimTakingWhatIsOwed(OutboxPriorityTurns turns, int room) {
    turns.owe(room);
    int normal = turns.owed(OutboxPriorityTurns.NORMAL);
    int low = turns.owed(OutboxPriorityTurns.LOW);
    List<Pick> picks = new ArrayList<>();
    Set<Long> leased = new HashSet<>();
    long id = 1;
    for (int i = 1; i <= normal; i++) {
      picks.add(pick(id, null, OutboxPriorityTurns.NORMAL, i, null));
      leased.add(id++);
    }
    for (int i = 1; i <= low; i++) {
      picks.add(pick(id, null, OutboxPriorityTurns.LOW, i, null));
      leased.add(id++);
    }
    turns.settle(picks, Set.of(), leased, NO_SWEEP);
    return new int[] {normal, low};
  }

  @Test
  void aRoomOfOne_owesTheLowClassEveryTenthClaim_andTheNormalClassEveryFifth() {
    OutboxPriorityTurns turns = turns();
    int normal = 0;
    int low = 0;
    List<Integer> lowAt = new ArrayList<>();
    for (int claim = 1; claim <= 100; claim++) {
      int[] owed = claimTakingWhatIsOwed(turns, 1);
      normal += owed[0];
      low += owed[1];
      if (owed[1] > 0) {
        lowAt.add(claim);
      }
    }
    assertThat(normal).isEqualTo(20);
    assertThat(low).isEqualTo(10);
    assertThat(lowAt).containsExactly(10, 20, 30, 40, 50, 60, 70, 80, 90, 100);
  }

  @Test
  void aRoomOfSixtyFour_owesTheSharesOnAverage_theRemainderCarried() {
    OutboxPriorityTurns turns = turns();
    int normal = 0;
    int low = 0;
    for (int claim = 1; claim <= 100; claim++) {
      int[] owed = claimTakingWhatIsOwed(turns, 64);
      assertThat(owed[0]).isBetween(12, 13);
      assertThat(owed[1]).isBetween(6, 7);
      normal += owed[0];
      low += owed[1];
    }
    assertThat(normal).isEqualTo(1280); // 20 percent of 6,400
    assertThat(low).isEqualTo(640);
  }

  @Test
  void aClassWithNothingDue_isOwedOneClaimsShareWhenItsRowsCome_notItsWholeAbsence() {
    OutboxPriorityTurns turns = turns();
    for (int claim = 1; claim <= 1_000; claim++) {
      turns.owe(8);
      turns.settle(List.of(), Set.of(), Set.of(), NO_SWEEP); // nothing of the class was due
    }
    turns.owe(8);
    // one claim's share and the part of a row carried, whatever the absence: 1.6 rows + 0.99
    assertThat(turns.owed(OutboxPriorityTurns.NORMAL)).isEqualTo(2);
    assertThat(turns.owed(OutboxPriorityTurns.LOW)).isEqualTo(1); // 0.8 rows: one row at least
  }

  @Test
  void anOwedRowNotLeased_isStillOwed() {
    OutboxPriorityTurns turns = turns();
    for (int claim = 1; claim <= 10; claim++) {
      turns.owe(1);
      if (claim < 10) {
        turns.settle(List.of(), Set.of(), Set.of(), NO_SWEEP);
      }
    }
    assertThat(turns.owed(OutboxPriorityTurns.LOW)).isEqualTo(1);
    Pick owed = pick(7, null, OutboxPriorityTurns.LOW, 1, null);
    assertThat(turns.isOwed(owed)).isTrue();
    turns.settle(List.of(owed), Set.of(), Set.of(), NO_SWEEP); // another pod took it: not leased
    turns.owe(1);
    assertThat(turns.owed(OutboxPriorityTurns.LOW)).isEqualTo(1);
    turns.settle(List.of(owed), Set.of(), Set.of(7L), NO_SWEEP);
    turns.owe(1);
    assertThat(turns.owed(OutboxPriorityTurns.LOW)).isZero();
  }

  @Test
  void theRowsOwedComeFirst_thenTheMostUrgentClass_thenThePlace() {
    OutboxPriorityTurns turns = turns();
    for (int claim = 1; claim <= 10; claim++) {
      turns.owe(1); // by now one NORMAL and one LOW row are owed
    }
    List<Pick> picks =
        new ArrayList<>(
            List.of(
                pick(1, null, OutboxPriorityTurns.LOW, 2, null),
                pick(2, null, OutboxPriorityTurns.HIGH, 2, null),
                pick(3, null, OutboxPriorityTurns.LOW, 1, null),
                pick(4, null, OutboxPriorityTurns.NORMAL, 1, null),
                pick(5, null, OutboxPriorityTurns.HIGH, 1, null),
                pick(6, null, OutboxPriorityTurns.NORMAL, 2, null)));
    picks.sort(turns.picked());
    assertThat(picks.stream().map(pick -> pick.row().getId()))
        .containsExactly(4L, 3L, 5L, 2L, 6L, 1L);
  }

  @Test
  void aClassesCursor_movesToTheLastKeyOfItsOwnWalk_andOnlyItsOwn() {
    OutboxPriorityTurns turns = turns();
    turns.owe(8);
    turns.settle(
        List.of(
            pick(1, "h-b", OutboxPriorityTurns.HIGH, 2, 2),
            pick(2, "h-a", OutboxPriorityTurns.HIGH, 1, 1),
            pick(3, null, OutboxPriorityTurns.HIGH, 3, null),
            pick(4, "l-z", OutboxPriorityTurns.LOW, 1, 7)),
        Set.of(),
        Set.of(1L, 2L, 3L, 4L),
        NO_SWEEP);
    assertThat(turns.cursor(OutboxPriorityTurns.HIGH)).isEqualTo("h-b");
    assertThat(turns.cursor(OutboxPriorityTurns.NORMAL)).isEmpty();
    assertThat(turns.cursor(OutboxPriorityTurns.LOW)).isEqualTo("l-z");
    assertThat(turns.sweeping()).isFalse();
  }

  @Test
  void theKeysTheClaimDidNotGoThrough_keepTheirTurn() {
    OutboxPriorityTurns turns = turns();
    turns.owe(2);
    turns.settle(
        List.of(
            pick(1, "a", OutboxPriorityTurns.HIGH, 1, 1),
            pick(2, "b", OutboxPriorityTurns.HIGH, 2, 2),
            pick(3, "c", OutboxPriorityTurns.HIGH, 3, 3),
            pick(4, "d", OutboxPriorityTurns.HIGH, 4, 4)),
        Set.of(3L, 4L), // the room filled after "b"
        Set.of(1L, 2L),
        until("zzz", null, null)); // never past a key not gone through
    assertThat(turns.cursor(OutboxPriorityTurns.HIGH)).isEqualTo("b");
    assertThat(turns.sweeping()).isFalse();
  }

  /** The room was full before the walk's first key: the cursor stays, that key is next again. */
  @Test
  void aWalkWhoseFirstKeyWasNotGoneThrough_keepsItsCursor() {
    OutboxPriorityTurns turns = turns();
    turns.owe(2);
    turns.settle(
        List.of(pick(1, "k", OutboxPriorityTurns.HIGH, 1, 1)), Set.of(), Set.of(1L), NO_SWEEP);
    turns.owe(2);
    turns.settle(
        List.of(
            pick(2, "m", OutboxPriorityTurns.HIGH, 1, 1),
            pick(3, "n", OutboxPriorityTurns.HIGH, 2, 2)),
        Set.of(2L, 3L),
        Set.of(),
        NO_SWEEP);
    assertThat(turns.cursor(OutboxPriorityTurns.HIGH)).isEqualTo("k");
    assertThat(turns.sweeping()).isFalse();
  }

  /** A walk its step bound stopped exactly where the round began has been round: no more. */
  @Test
  void aSweepThatComesBackExactlyToItsStart_isOver() {
    OutboxPriorityTurns turns = turns();
    turns.owe(8);
    turns.settle(
        List.of(pick(1, "k-250", OutboxPriorityTurns.LOW, 1, 1)), Set.of(), Set.of(1L), NO_SWEEP);
    turns.owe(8);
    turns.settle(List.of(), Set.of(), Set.of(), until(null, null, "k-400"));
    turns.owe(8);
    turns.settle(List.of(), Set.of(), Set.of(), until(null, null, "k-100"));
    assertThat(turns.sweeping()).isTrue();
    turns.owe(8);
    turns.settle(List.of(), Set.of(), Set.of(), until(null, null, "k-250"));
    assertThat(turns.sweeping()).isFalse();
  }

  /** A walk stopped at the very key it began after went past every other key in one claim. */
  @Test
  void aWalkStoppedAtItsOwnCursor_hasBeenRound() {
    OutboxPriorityTurns turns = turns();
    turns.owe(8);
    turns.settle(
        List.of(pick(1, "k-250", OutboxPriorityTurns.LOW, 1, 1)), Set.of(), Set.of(1L), NO_SWEEP);
    turns.owe(8);
    turns.settle(List.of(), Set.of(), Set.of(), until(null, null, "k-250"));
    assertThat(turns.cursor(OutboxPriorityTurns.LOW)).isEqualTo("k-250");
    assertThat(turns.sweeping()).isFalse();
  }

  /** A round that began at the first key is over the moment the walk goes round the last. */
  @Test
  void aRoundBegunAtTheFirstKey_isOverWhenTheWalkWraps() {
    OutboxPriorityTurns turns = turns();
    turns.owe(8);
    turns.settle(List.of(), Set.of(), Set.of(), until(null, null, "k-200"));
    assertThat(turns.cursor(OutboxPriorityTurns.LOW)).isEqualTo("k-200");
    assertThat(turns.sweeping()).isTrue();
    turns.owe(8);
    turns.settle(List.of(), Set.of(), Set.of(), until(null, null, "k-400"));
    assertThat(turns.sweeping()).isTrue();
    turns.owe(8);
    turns.settle(List.of(), Set.of(), Set.of(), until(null, null, "k-100")); // round the last key
    assertThat(turns.cursor(OutboxPriorityTurns.LOW)).isEqualTo("k-100");
    assertThat(turns.sweeping()).isFalse();
  }

  @Test
  void aWalkStoppedByItsStepBound_movesOn_untilItHasBeenRoundEveryKeyOnce() {
    OutboxPriorityTurns turns = turns();
    turns.owe(8);
    turns.settle(
        List.of(pick(1, "k-250", OutboxPriorityTurns.LOW, 1, 1)), Set.of(), Set.of(1L), NO_SWEEP);
    assertThat(turns.cursor(OutboxPriorityTurns.LOW)).isEqualTo("k-250");
    assertThat(turns.sweeping()).isFalse();
    turns.owe(8);
    turns.settle(List.of(), Set.of(), Set.of(), until(null, null, "k-400")); // the round begins
    assertThat(turns.cursor(OutboxPriorityTurns.LOW)).isEqualTo("k-400");
    assertThat(turns.sweeping()).isTrue();
    turns.owe(8);
    turns.settle(List.of(), Set.of(), Set.of(), until(null, null, "k-100")); // round the last key
    assertThat(turns.sweeping()).isTrue();
    turns.owe(8);
    turns.settle(List.of(), Set.of(), Set.of(), until(null, null, "k-300")); // past its start
    assertThat(turns.cursor(OutboxPriorityTurns.LOW)).isEqualTo("k-300");
    assertThat(turns.sweeping()).isFalse();
    // the next pass begins a new round
    turns.owe(8);
    turns.settle(List.of(), Set.of(), Set.of(), until(null, null, "k-500"));
    assertThat(turns.sweeping()).isTrue();
  }

  @Test
  void aSweepFromTheFirstKey_isRoundOnceItHasPassedTheLastKey() {
    OutboxPriorityTurns turns = turns();
    turns.owe(8);
    turns.settle(List.of(), Set.of(), Set.of(), until("k-200", null, null));
    assertThat(turns.sweeping()).isTrue();
    turns.owe(8);
    turns.settle(List.of(), Set.of(), Set.of(), until("k-050", null, null));
    assertThat(turns.sweeping()).isFalse();
  }

  @Test
  void aWalkThatFoundItsRows_endsTheSweep() {
    OutboxPriorityTurns turns = turns();
    turns.owe(8);
    turns.settle(List.of(), Set.of(), Set.of(), until(null, "k-200", null));
    assertThat(turns.sweeping()).isTrue();
    turns.owe(8);
    Pick found = pick(1, "k-250", OutboxPriorityTurns.NORMAL, 1, 1);
    turns.settle(List.of(found), Set.of(), Set.of(1L), NO_SWEEP);
    assertThat(turns.cursor(OutboxPriorityTurns.NORMAL)).isEqualTo("k-250");
    assertThat(turns.sweeping()).isFalse();
  }

  @Test
  void theStepBound_isTheStatementsOwn_fourKeysARowAskedFor_andNeverFewerThan200() {
    assertThat(OutboxPriorityClaimSql.STEPS_PER_ROW).isEqualTo(4);
    assertThat(OutboxPriorityClaimSql.STEP_FLOOR).isEqualTo(200);
    assertThat(OutboxPriorityClaimSql.CLAIM)
        .contains("greatest(200, cast(:limit as integer) * 4)")
        .doesNotContain(":steps");
  }

  /**
   * Keys are compared as the database walks them, by their UTF-8 bytes: a character beyond the
   * basic plane sorts AFTER one near the plane's end, where {@link String#compareTo} says before.
   */
  @Test
  void keysAreComparedInTheDatabasesOrder_notInUtf16Order() {
    String nearTheEndOfThePlane = "\uFF61";
    String beyondThePlane = "\uD800\uDC00";

    assertThat(nearTheEndOfThePlane).isGreaterThan(beyondThePlane);
    assertThat(OutboxPriorityTurns.compare(nearTheEndOfThePlane, beyondThePlane)).isNegative();
    assertThat(OutboxPriorityTurns.compare(beyondThePlane, nearTheEndOfThePlane)).isPositive();
    assertThat(OutboxPriorityTurns.compare("hub:a", "hub:a")).isZero();
    assertThat(OutboxPriorityTurns.compare("", "hub:a")).isNegative();
    assertThat(OutboxPriorityTurns.compare("hub:a", "hub:b")).isNegative();
    assertThat(OutboxPriorityTurns.compare("hub:b", "hub:a0")).isPositive();
  }
}
