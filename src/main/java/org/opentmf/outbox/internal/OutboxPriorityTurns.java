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
 * through, so the keys behind it are the next claim's first - round-robin inside the class; past
 * heads another transaction holds locked too, as the claim without classes does. When the walk was
 * stopped by its step bound with every head it found picked, the cursor moves to where the walk got
 * instead, past the keys it stepped over, and the claim is repeated at once ({@link #sweeping})
 * until the walk has been once round all the class's keys. The classes' rounds run side by side: a
 * class that has been round starts no new round while another is still on its own, and after {@link
 * #SWEEPS} repeated claims the relay goes back to its own pace whatever is left - its next pass
 * goes on from there. So classes whose keys are all stepped over (held, backing off, a more urgent
 * class's) cost a pass the round of the largest of them at most, and never a busy loop.
 *
 * <p><strong>While the pod leaves rows</strong> (a receiver is limited or a transport paused here)
 * a claim reads a skip window. Its places are then divided among the classes ({@link #reserved}),
 * so the rows left of one class never fill it, and each class's rows without a key are read on from
 * a cursor of their own ({@link #idCursor}).
 */
final class OutboxPriorityTurns {

  /** The walks, as the claim numbers them. */
  static final int HIGH = 1;

  static final int NORMAL = 2;
  static final int LOW = 3;

  private static final int WHOLE = 100;

  private static final int CLASSES = 3;

  /** The claims repeated at once for sweeping walks alone, at most, before the pass ends. */
  static final int SWEEPS = 50;

  /** One row the claim returned: the walk that picked it, its place, a keyed head's key place. */
  record Pick(OutboxEvent row, int walk, long pos, Integer keyPos) {}

  /** How far a claim got, by walk - whether or not the rows were locked by someone else. */
  static final class Reached {

    /** Where a walk stopped by its step bound got, every head of it picked; else null. */
    final String[] until = new String[LOW + 1];

    /** The key of the last head picked; null = none was. */
    final String[] key = new String[LOW + 1];

    /** The id of the last row without a key that was picked; null = none was. */
    final Long[] id = new Long[LOW + 1];
  }

  /** Percent of the claimed rows, by walk: the HIGH class reserves nothing. */
  private final int[] share = new int[LOW + 1];

  private final int[] credit = new int[LOW + 1];
  private final int[] owed = new int[LOW + 1];
  private final String[] cursor = {"", "", "", ""};

  /** The rows without a key, while the pod leaves rows: read on above this id; 0 = the first. */
  private final long[] idCursor = new long[LOW + 1];

  /** While the pod leaves rows: whether the class's rows without a key have the next turn. */
  private final boolean[] unkeyedNext = new boolean[LOW + 1];

  /** Whether the claim under way reads a skip window. */
  private boolean skipping;

  /** Where a class's sweep began, while one runs; whether it has gone round the last key. */
  private final String[] anchor = new String[LOW + 1];

  private final boolean[] wrapped = new boolean[LOW + 1];

  /** The class has been round while another is still on its round: it starts no new one. */
  private final boolean[] beenRound = new boolean[LOW + 1];

  private boolean sweeping;
  private int repeatedClaims;

  OutboxPriorityTurns(OutboxProperties.Priority.ReservedShare reserved) {
    share[NORMAL] = reserved.getNormal();
    share[LOW] = reserved.getLow();
  }

  String cursor(int walk) {
    return cursor[walk];
  }

  /** The rows the walk's class is owed in the claim under way; none for the HIGH class. */
  int owed(int walk) {
    return owed[walk];
  }

  /** Whether the class's rows without a key have the next turn; else those with a key. */
  boolean unkeyedNext(int walk) {
    return unkeyedNext[walk];
  }

  /** Kept only while the pod leaves rows: otherwise nothing is left, and no turn to keep. */
  void unkeyedNext(int walk, boolean next) {
    unkeyedNext[walk] = skipping && next;
  }

  /** The rows of the walk's class without a key are read on above this id. */
  long idCursor(int walk) {
    return idCursor[walk];
  }

  /**
   * The places of the claim picked for the walk's class before any other row: the rows it is owed -
   * and in a skip window of {@code limit} rows a third of them, because most of what is picked
   * there is left; what a class does not fill goes to the others.
   */
  int reserved(int walk, int limit) {
    if (skipping) {
      return walk == HIGH ? 0 : limit / CLASSES;
    }
    return owed[walk];
  }

  /**
   * A new claim of {@code room} rows: each lower class's credit grows, and it is owed its rows.
   *
   * @param skipping whether the pod leaves rows now, so that the claim reads a skip window
   */
  void owe(int room, boolean skipping) {
    this.skipping = skipping;
    for (int walk = NORMAL; walk <= LOW; walk++) {
      int grown = share[walk] * room;
      // one claim's worth, one row at least - and the part of a row carried from the claim before
      int cap = Math.max(WHOLE, grown) + WHOLE - 1;
      credit[walk] = Math.min(cap, credit[walk] + grown);
      owed[walk] = credit[walk] / WHOLE;
    }
  }

  /**
   * The claim is over: the credits pay for the owed rows that were leased, and every class's
   * cursors move.
   *
   * @param picks every row the claim returned
   * @param unseen the ids of the rows the claim did not go through: its room filled first
   * @param leased the ids of the rows it leased
   * @param reached how far the claim got in each class
   */
  void settle(List<Pick> picks, Set<Long> unseen, Set<Long> leased, Reached reached) {
    sweeping = false;
    for (int walk = HIGH; walk <= LOW; walk++) {
      int rank = walk;
      List<Pick> mine = picks.stream().filter(pick -> pick.walk() == rank).toList();
      long taken = mine.stream().filter(pick -> leased.contains(pick.row().getId())).count();
      credit[walk] -= (int) Math.min(owed[walk], taken) * WHOLE;
      owed[walk] = 0;
      move(walk, mine, unseen, reached);
      moveId(walk, mine, unseen, reached.id[walk]);
    }
    if (!sweeping) {
      repeatedClaims = 0;
      Arrays.fill(beenRound, false);
    } else if (++repeatedClaims >= SWEEPS) {
      repeatedClaims = 0;
      sweeping = false; // the pass ends here; the rounds go on in the next one
    }
  }

  /** The rows without a key: on above the last one gone through; from the first when none is. */
  private void moveId(int walk, List<Pick> mine, Set<Long> unseen, Long reached) {
    if (!skipping) {
      idCursor[walk] = 0;
      return;
    }
    List<Long> ids =
        mine.stream()
            .filter(pick -> pick.keyPos() == null)
            .sorted(Comparator.comparing(Pick::pos))
            .map(pick -> pick.row().getId())
            .toList();
    int seen = 0;
    while (seen < ids.size() && !unseen.contains(ids.get(seen))) {
      seen++;
    }
    if (seen == ids.size()) {
      idCursor[walk] = reached == null ? 0 : reached;
    } else if (seen > 0) {
      idCursor[walk] = ids.get(seen - 1);
    }
  }

  private void move(int walk, List<Pick> mine, Set<Long> unseen, Reached reached) {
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
    } else if (reached.until[walk] != null) {
      sweep(walk, reached.until[walk]);
    } else {
      anchor[walk] = null;
      if (reached.key[walk] != null) { // past the heads another transaction holds locked too
        cursor[walk] = reached.key[walk];
      }
    }
  }

  /** The walk was stopped by its step bound: on from where it got, until it has been round. */
  private void sweep(int walk, String until) {
    String from = cursor[walk];
    if (beenRound[walk]) { // another class is still on its round: no second one meanwhile
      cursor[walk] = until;
      return;
    }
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
      beenRound[walk] = true;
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
   * in this round: the claim is worth repeating at once - {@link #SWEEPS} times at most.
   */
  boolean sweeping() {
    return sweeping;
  }
}
