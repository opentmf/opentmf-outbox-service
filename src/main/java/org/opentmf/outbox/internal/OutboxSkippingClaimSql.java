package org.opentmf.outbox.internal;

/**
 * The CONCURRENT lane's claim while the pod LEAVES rows (1.13.0): a receiver is limited or a
 * transport is paused here, so many of the rows a claim reads are skipped and stay due. {@link
 * OutboxClaimSql#CONCURRENT} reads keyed heads and rows without a key into ONE window, the oldest
 * first, and the rows without a key always from the first: a backlog of skipped rows without a key
 * would fill that window on every claim and hide every other row for good. So the two kinds are
 * read apart, each into a window of its own and each on from its own cursor: {@link #KEYED} above
 * the key cursor (then {@link OutboxClaimSql#CONCURRENT_WRAP}, as ever), {@link #UNKEYED} above an
 * id cursor (then up to it).
 *
 * <p>A pod that leaves nothing never runs these: its claim is {@link OutboxClaimSql}'s.
 */
final class OutboxSkippingClaimSql {

  /** {@link OutboxClaimSql#CONCURRENT} without its rows without a key. */
  static final String KEYED =
      OutboxClaimSql.IN_FLIGHT
          + OutboxClaimSql.KEYS_ABOVE
          + OutboxClaimSql.HEADS
          + """
          select e.* from (select id from heads order by id limit :limit) c
          """
          + OutboxClaimSql.LOCK;

  /**
   * The due rows without a key in {@code id} order, above {@code :above} and up to {@code :upTo}:
   * a range of {@code ix_outbox_concurrent_unkeyed}. A row another transaction holds locked is
   * passed and the next one read, so a short answer means the range has no more.
   */
  static final String UNKEYED =
      """
      select e.* from outbox e
      where e.lane = 'CONCURRENT' and e.ordering_key is null
        and coalesce(e.relayed_on, e.cancelled_on, e.parked_on) is null
        and e.id > :above and e.id <= :upTo
        and (e.release_at is null or e.release_at <= :now)
        and e.next_attempt_on <= :now
        and (e.claimed_until is null or e.claimed_until <= :now)
      order by e.id
      limit :limit
      for update of e skip locked""";

  private OutboxSkippingClaimSql() {}
}
