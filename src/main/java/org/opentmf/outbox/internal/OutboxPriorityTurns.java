package org.opentmf.outbox.internal;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import org.opentmf.outbox.OutboxEvent;
import org.opentmf.outbox.OutboxProperties;

/**
 * One pod's state of the claim by priority class (1.13.0): each class's round-robin key cursor,
 * the rows the two lower classes are OWED, and how far a class's walk has swept. Read and moved on
 * the relay thread only, like the cursor of the claim without classes.
 *
 * <p><strong>The reserved share</strong> is kept as a credit, in hundredths of a row. Every claim
 * adds {@code share x room} to a lower class's credit and owes it the whole rows in it; a row
 * picked as owed and leased takes one whole row off. A claim's room is often one to eight rows,
 * where ten percent is no row at all: the credit is what makes the share hold over consecutive
 * claims - with a room of one and a share of ten, every tenth claim's row is the class's. The
 * credit is capped at one claim's worth (one row at least) and the part of a row carried over, so
 * a class that had nothing due for an hour is owed one claim's share when its rows come, not an
 * hour's - and a share that is no whole number of rows (twenty percent of 64) is still met on
 * average, the remainder carried from claim to claim.
 *
 * <p><strong>A class's cursor</strong> moves to the last key of its walk that the claim went
 * through, so the keys behind it are the next claim's first - round-robin inside the class. When
 * the walk was stopped by its step bound with every head it found picked, the cursor moves to
 * where the walk got instead, past the keys it stepped over, and the claim is repeated at once
 * ({@link #sweeping}) until the walk has been once round all the class's keys - then the relay
 * goes back to its own pace: a class whose keys are all stepped over (held, backing off, a more
 * urgent class's) costs one bounded walk per claim and never a busy loop.
 */
final class OutboxPriorityTurns {

  /** The walks, as the claim numbers them. */
  static final int HIGH = 1;

  static final int NORMAL = 2;
  static final int LOW = 3;

  /** A class's walk reads at most this many keys per row asked for, and never fewer than... */
  static final int STEPS_PER_ROW = 4;

  /** ...this many: stepping over one key costs about four index descents. */
  static final int STEP_FLOOR = 200;

  private static final int WHOLE = 100;

  /** One row the claim returned: the walk that picked it, its place, a keyed head's key place. */
  record Pick(OutboxEvent row, int walk, long pos, Integer keyPos) {}

  /** Percent of the claimed rows, by walk: the HIGH class reserves nothing. */
  private final int[] share = new int[LOW + 1];

  private final int[] credit = new int[LOW + 1];
  private final int[] owed = new int[LOW + 1];
  private final String[] cursor = {"", "", "", ""};

  /** Where a class's sweep began, while one runs; whether it has gone round the last key. */
  private final String[] anchor = new String[LOW + 1];

  private final boolean[] wrapped = new boolean[LOW + 1];
  private boolean sweeping;

  OutboxPriorityTurns(OutboxProperties.Priority.ReservedShare reserved) {
    share[NORMAL] = reserved.getNormal();
    share[LOW] = reserved.getLow();
  }

  /** The keys a class's walk reads at most, for a claim of {@code limit} rows. */
  static int steps(int limit) {
    return Math.max(STEP_FLOOR, limit * STEPS_PER_ROW);
  }

  String cursor(int walk) {
    return cursor[walk];
  }

  /** The rows the walk's class is owed in the claim under way; none for the HIGH class. */
  int owed(int walk) {
    return owed[walk];
  }

  /** A new claim of {@code room} rows: each lower class's credit grows, and it is owed its rows. */
  void owe(int room) {
    for (int walk = NORMAL; walk <= LOW; walk++) {
      int grown = share[walk] * room;
      // one claim's worth, one row at least - and the part of a row carried from the claim before
      int cap = Math.max(WHOLE, grown) + WHOLE - 1;
      credit[walk] = Math.min(cap, credit[walk] + grown);
      owed[walk] = credit[walk] / WHOLE;
    }
  }

  /** Whether the row was picked as one its class is owed. */
  boolean isOwed(Pick pick) {
    return pick.pos() <= owed[pick.walk()];
  }

  /**
   * The order the rows were picked in - the rows owed first, then the most urgent class, then the
   * place in the walk: the order a claim with a paused transport goes through its candidates.
   */
  Comparator<Pick> picked() {
    return Comparator.comparing((Pick pick) -> isOwed(pick) ? 0 : 1)
        .thenComparing(Pick::walk)
        .thenComparing(Pick::pos);
  }

  /**
   * The claim is over: the credits pay for the owed rows that were leased, and every class's
   * cursor moves.
   *
   * @param picks every row the claim returned
   * @param unseen the ids of the rows the claim did not go through: its room filled first
   * @param leased the ids of the rows it leased
   * @param until per walk, where a walk stopped by its step bound got, every head of it picked
   */
  void settle(List<Pick> picks, Set<Long> unseen, Set<Long> leased, String[] until) {
    sweeping = false;
    for (int walk = HIGH; walk <= LOW; walk++) {
      int rank = walk;
      List<Pick> mine = picks.stream().filter(pick -> pick.walk() == rank).toList();
      long paid =
          mine.stream()
              .filter(pick -> isOwed(pick) && leased.contains(pick.row().getId()))
              .count();
      credit[walk] -= (int) paid * WHOLE;
      owed[walk] = 0;
      move(walk, mine, unseen, until[walk]);
    }
  }

  private void move(int walk, List<Pick> mine, Set<Long> unseen, String until) {
    List<Pick> heads =
        mine.stream()
            .filter(pick -> pick.keyPos() != null)
            .sorted(Comparator.comparing(Pick::keyPos))
            .toList();
    int seen = 0;
    while (seen < heads.size() && !unseen.contains(heads.get(seen).row().getId())) {
      seen++;
    }
    if (seen < heads.size()) { // the room filled first: the keys not gone through keep their turn
      anchor[walk] = null;
      if (seen > 0) {
        cursor[walk] = heads.get(seen - 1).row().getOrderingKey();
      }
    } else if (until != null) {
      sweep(walk, until);
    } else {
      anchor[walk] = null;
      if (seen > 0) {
        cursor[walk] = heads.get(seen - 1).row().getOrderingKey();
      }
    }
  }

  /** The walk was stopped by its step bound: on from where it got, until it has been round. */
  private void sweep(int walk, String until) {
    String from = cursor[walk];
    if (anchor[walk] == null) {
      anchor[walk] = from;
      wrapped[walk] = false;
    }
    if (compare(until, from) <= 0) {
      wrapped[walk] = true;
    }
    cursor[walk] = until;
    if (wrapped[walk] && compare(until, anchor[walk]) >= 0) {
      anchor[walk] = null; // once round every key of the class: nothing more to find this pass
    } else {
      sweeping = true;
    }
  }

  /**
   * Two keys in the order the claim walks them: the database's {@code "C"} collation, which is
   * the order of the keys' UTF-8 bytes. {@link String#compareTo} orders UTF-16 units and differs
   * for a character beyond the basic plane against one near its end.
   */
  static int compare(String key, String other) {
    return Arrays.compareUnsigned(
        key.getBytes(StandardCharsets.UTF_8), other.getBytes(StandardCharsets.UTF_8));
  }

  /**
   * Whether a class's walk stopped at its step bound with keys still ahead that it has not seen
   * in this round: the claim is worth repeating at once.
   */
  boolean sweeping() {
    return sweeping;
  }
}
