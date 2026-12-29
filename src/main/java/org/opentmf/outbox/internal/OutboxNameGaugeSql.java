package org.opentmf.outbox.internal;

/**
 * The gauge queries BY NAME (1.13.0), as native SQL constants - run by {@link
 * OutboxEventRepository} only while {@code opentmf.outbox.names} holds a name, and pinned by {@code
 * OutboxPriorityPlanIT} with the very same text. Each groups the open rows by {@code
 * aggregate_type}, and by lane or class; the kinds that are not listed come back together, with a
 * null {@code kind}, so the size of an answer follows the configuration, whatever the table holds.
 *
 * <p>An open row counts in exactly one column: {@code parked}, or {@code held} while its hold or
 * its backoff has not passed, or {@code due} - a row under a live lease included, until it is
 * booked. The lease has to be asked for: a claim moves {@code next_attempt_on} to the lease's end,
 * so by that column alone a row being sent, or hanging in its send, reads like one backing off.
 * {@code since} is the instant the oldest due row became deliverable, as {@link
 * OutboxGaugeSql#OPEN_SINCE} takes it.
 *
 * <p>Both are answered from {@code ix_outbox_names} alone, whose condition they repeat to the
 * letter: "open" is written {@code coalesce(cancelled_on, relayed_on) is null} here and nowhere
 * else, so no other statement of the library can be planned onto that index, and these can be
 * planned onto no other. Their cost grows with the open rows, never with the relayed history.
 */
final class OutboxNameGaugeSql {

  /** The rows by kind and lane; a row stamped with none is ORDERED, as the claims read it. */
  static final String BY_KIND =
      """
      select case when aggregate_type in (:kinds) then aggregate_type end as kind,
        cast(null as varchar) as priority,
        case when lane = 'CONCURRENT' then lane else 'ORDERED' end as lane,
        count(*) filter (where parked_on is null and (release_at is null or release_at <= :now)
          and (next_attempt_on <= :now or claimed_until > :now)) as due,
        count(*) filter (where parked_on is null and (release_at > :now
          or (next_attempt_on > :now
            and (claimed_until is null or claimed_until <= :now)))) as held,
        count(*) filter (where parked_on is not null) as parked,
        min(greatest(created_on, coalesce(release_at, created_on)))
          filter (where parked_on is null and (release_at is null or release_at <= :now)
            and (next_attempt_on <= :now or claimed_until > :now)) as since
      from outbox
      where coalesce(cancelled_on, relayed_on) is null
      group by 1, 3""";

  /** The CONCURRENT lane's rows, by kind and class; an unknown class is NORMAL, as none is. */
  static final String BY_KIND_AND_CLASS =
      """
      select case when aggregate_type in (:kinds) then aggregate_type end as kind,
        case when priority in ('HIGH', 'LOW') then priority else 'NORMAL' end as priority,
        cast(null as varchar) as lane,
        count(*) filter (where parked_on is null and (release_at is null or release_at <= :now)
          and (next_attempt_on <= :now or claimed_until > :now)) as due,
        count(*) filter (where parked_on is null and (release_at > :now
          or (next_attempt_on > :now
            and (claimed_until is null or claimed_until <= :now)))) as held,
        count(*) filter (where parked_on is not null) as parked,
        min(greatest(created_on, coalesce(release_at, created_on)))
          filter (where parked_on is null and (release_at is null or release_at <= :now)
            and (next_attempt_on <= :now or claimed_until > :now)) as since
      from outbox
      where lane = 'CONCURRENT' and coalesce(cancelled_on, relayed_on) is null
      group by 1, 2""";

  private OutboxNameGaugeSql() {}
}
