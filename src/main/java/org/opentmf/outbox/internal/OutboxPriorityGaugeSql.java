package org.opentmf.outbox.internal;

/**
 * The gauge queries BY PRIORITY CLASS (1.13.0), as native SQL constants - run by {@link
 * OutboxEventRepository} only while {@code opentmf.outbox.priority.enabled} is true, and pinned by
 * {@code OutboxPriorityPlanIT} with the very same text. Each answers the three classes in one
 * statement (one snapshot), as the columns {@code high}, {@code normal} and {@code low}, over the
 * CONCURRENT lane's rows only - the lane the classes are read on. A row counts in its OWN class:
 * no class, and any value this version does not know, is NORMAL. None reads the relayed part of
 * the table; each is served by a partial index whose predicate it repeats:
 *
 * <ul>
 *   <li>{@link #OPEN_NOT_PARKED} - {@code ix_outbox_priority_keyed} and {@code
 *       ix_outbox_priority_unkeyed}, one index-only count per class each;
 *   <li>{@link #PARKED} - {@code ix_outbox_priority_parked}, one index-only count;
 *   <li>{@link #OPEN_SINCE} - {@code ix_outbox_priority_since}, each class's first entry: the
 *       instant its oldest open row that is not parked became deliverable;
 *   <li>{@link #IN_FLIGHT} - {@code ix_outbox_claimed_until}, as {@link OutboxGaugeSql#IN_FLIGHT}
 *       reads it: the rows under a lease, the class test in the aggregates' FILTERs.
 * </ul>
 */
final class OutboxPriorityGaugeSql {

  static final String OPEN_NOT_PARKED =
      """
      select
        (select count(*) from outbox
         where lane = 'CONCURRENT' and ordering_key is not null
           and coalesce(parked_on, cancelled_on, relayed_on) is null
           and (case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end) = 1)
        + (select count(*) from outbox
           where lane = 'CONCURRENT' and ordering_key is null
             and coalesce(parked_on, cancelled_on, relayed_on) is null
             and (case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end) = 1) as high,
        (select count(*) from outbox
         where lane = 'CONCURRENT' and ordering_key is not null
           and coalesce(parked_on, cancelled_on, relayed_on) is null
           and (case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end) = 2)
        + (select count(*) from outbox
           where lane = 'CONCURRENT' and ordering_key is null
             and coalesce(parked_on, cancelled_on, relayed_on) is null
             and (case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end) = 2) as normal,
        (select count(*) from outbox
         where lane = 'CONCURRENT' and ordering_key is not null
           and coalesce(parked_on, cancelled_on, relayed_on) is null
           and (case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end) = 3)
        + (select count(*) from outbox
           where lane = 'CONCURRENT' and ordering_key is null
             and coalesce(parked_on, cancelled_on, relayed_on) is null
             and (case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end) = 3) as low""";

  static final String PARKED =
      """
      select count(*) filter (where priority = 'HIGH') as high,
        count(*) filter (where priority is null or priority not in ('HIGH', 'LOW')) as normal,
        count(*) filter (where priority = 'LOW') as low
      from outbox
      where lane = 'CONCURRENT'
        and parked_on is not null and relayed_on is null and cancelled_on is null""";

  static final String OPEN_SINCE =
      """
      select
        (select min(greatest(created_on, coalesce(release_at, created_on))) from outbox
         where lane = 'CONCURRENT' and coalesce(cancelled_on, parked_on, relayed_on) is null
           and (case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end) = 1) as high,
        (select min(greatest(created_on, coalesce(release_at, created_on))) from outbox
         where lane = 'CONCURRENT' and coalesce(cancelled_on, parked_on, relayed_on) is null
           and (case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end) = 2) as normal,
        (select min(greatest(created_on, coalesce(release_at, created_on))) from outbox
         where lane = 'CONCURRENT' and coalesce(cancelled_on, parked_on, relayed_on) is null
           and (case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end) = 3) as low""";

  static final String IN_FLIGHT =
      """
      select count(*) filter (where claimed_until > :now and cancelled_on is null
          and lane = 'CONCURRENT' and priority = 'HIGH') as high,
        count(*) filter (where claimed_until > :now and cancelled_on is null
          and lane = 'CONCURRENT'
          and (priority is null or priority not in ('HIGH', 'LOW'))) as normal,
        count(*) filter (where claimed_until > :now and cancelled_on is null
          and lane = 'CONCURRENT' and priority = 'LOW') as low
      from outbox
      where claimed_until is not null and relayed_on is null""";

  private OutboxPriorityGaugeSql() {}
}
