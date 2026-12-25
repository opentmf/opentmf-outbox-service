package org.opentmf.outbox;

/**
 * A row's PRIORITY CLASS (1.13.0): how urgent its delivery is against the other rows waiting in
 * the same table. Given at append ({@link OutboxAppend#withPriority}), stored on the row and never
 * changed. A row appended without one is served as {@link #NORMAL}.
 *
 * <p>The relay reads the class only when {@code opentmf.outbox.priority.enabled} is {@code true},
 * and only on the CONCURRENT lane: a claim then serves the classes in this order, and keeps a
 * reserved share of every claim for {@code NORMAL} and for {@code LOW} ({@code
 * opentmf.outbox.priority.reserved-share.*}), so a standing flood of a higher class never stops a
 * lower one. While the switch is off, and on the ORDERED lane always, the class is stored and
 * ignored.
 *
 * <p><strong>The class never reorders the rows of one ordering key.</strong> It decides which KEY
 * is served next, not which row of a key: a key is served in the pass of its most urgent due row,
 * and what leaves is the key's FIRST due row, whatever that row's own class. An urgent row
 * therefore pulls the earlier rows of its key forward and never passes them.
 */
public enum OutboxPriority {
  /** Served first. */
  HIGH,
  /** The class of a row that names none. */
  NORMAL,
  /** Served last, at least at its reserved share. */
  LOW
}
