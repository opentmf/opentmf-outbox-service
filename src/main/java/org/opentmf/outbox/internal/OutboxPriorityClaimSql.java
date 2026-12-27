package org.opentmf.outbox.internal;

/**
 * The CONCURRENT claim BY PRIORITY CLASS (1.13.0, {@code opentmf.outbox.priority.enabled=true}),
 * as native SQL. With the switch off nothing here runs: the relay runs {@link OutboxClaimSql}'s
 * statements, their text unchanged.
 *
 * <p>ONE statement claims for the three classes. Each class walks its own keys round-robin from
 * its own cursor, over {@code ix_outbox_priority_keyed}, and reads its rows without a key over
 * {@code ix_outbox_priority_unkeyed}; then the statement picks, and locks only what it picked:
 * first the rows the two lower classes are owed (their reserved share, {@code :reservedNormal}
 * and {@code :reservedLow} rows), then the most urgent class first.
 *
 * <p><strong>A key's rows keep their order whatever their classes.</strong> A key is walked by
 * the class of its MOST URGENT due row, and what is taken is the key's FIRST due row in {@code id}
 * order, whatever that row's class - the very head {@link OutboxClaimSql#CONCURRENT} takes, read
 * over the same index with the same predicate. An urgent row thus pulls the rows of its key before
 * it forward; it never passes one. The guards behind the claim - the key locks, the re-check in a
 * new snapshot, the key's run - are {@link OutboxClaimSql}'s, unchanged and blind to the class.
 *
 * <p>The parts, per class (the three classes are the rows of a {@code values} list, so each part
 * is planned once, not once per class):
 *
 * <ul>
 *   <li>{@code walk} - a skip-scan over the keys that hold an open row of the class: the keys
 *       above the class's cursor, then, when those ran out, the keys up to it - one index descent
 *       per key, at most its step bound of keys. The walk wraps round because its keys ran out,
 *       never because another pod holds heads locked: nothing is locked while it runs;
 *   <li>{@code heads} - a key counts when it is not in flight, holds a DUE row of the class (one
 *       probe) and no due row of a more urgent class (one probe) - so a key is in exactly one
 *       class's walk, and a lower class's share is never spent on a key the urgent class serves
 *       anyway. Its head is the key's first due row (one probe, {@code
 *       ix_outbox_concurrent_keyed}). The walk stops at {@code :limit} heads;
 *   <li>{@code unkeyed} - the class's due rows without a key, in {@code id} order: those above
 *       the class's id cursor, then those up to it;
 *   <li>the two merged, oldest first, each kept in its own order: a head sorts by the highest
 *       {@code id} among the heads walked up to it, so what is picked is always a PREFIX of the
 *       walk and of the rows without a key. {@code pos} is the place in that order, {@code
 *       key_pos} a head's place in the walk. While the pod leaves rows ({@code :skipping}) the
 *       two take turns instead, so a backlog that is left of one kind never hides the other;
 *   <li>one more row per class, with no row id: how far a walk got that was stopped by its
 *       step bound before it found {@code :limit} heads - {@code claim_until_N} of the result,
 *       given only when every head the walk found was picked. The caller moves the class's cursor
 *       there, so the keys a walk steps over (in flight, backing off, held, a more urgent class's)
 *       cost a claim a bounded number of probes and never hide the keys behind them.
 * </ul>
 *
 * <p>{@code picked} orders the three classes' rows - the rows owed first, then by class, then by
 * place - and keeps {@code :limit}; {@code locked} locks those {@code FOR UPDATE SKIP LOCKED},
 * re-checking the whole eligibility predicate on each, as {@link OutboxClaimSql}'s claims do. The
 * result is the locked rows, each with its walk (1 HIGH, 2 NORMAL, 3 LOW), its place and its key
 * place, and on every row the three {@code claim_until_N}; when no row was locked, ONE row with
 * no outbox row in it carries them.
 *
 * <p><strong>No parameter is visible to the planner.</strong> Every parameter enters through
 * {@code args} or the {@code values} list and is read from there, so a custom plan and the
 * generic plan are the same plan at the same estimated cost, and PostgreSQL's plan cache settles
 * on the generic one after five executions - the statement is then no longer planned at all
 * (about 3 ms each time otherwise: the planner proves every partial index of the table for every
 * part). The probes are scalar subqueries, never {@code exists}: an {@code exists} is flattened
 * into a join that reads a whole index once per key on a table never analysed (see {@link
 * OutboxClaimSql#RECHECK}).
 *
 * <p><strong>The keys in flight are read with a second, constant lower bound</strong> ({@code
 * claimed_until > timestamptz '2000-01-01'}), which no lease is ever below. Against the hidden
 * {@code now} alone the planner has no value to look up and takes a third of the open rows to be
 * under a lease; on a table of millions that estimate lifts the statement's cost above {@code
 * jit_above_cost}, and PostgreSQL then compiles the statement on every execution - 150 to 240 ms
 * a claim, measured at 5,000,000 rows. Against a constant it reads the column's statistics, and
 * of two lower bounds it keeps the tighter estimate. {@code OutboxPriorityPlanIT} pins the
 * estimate, the cost and that nothing is compiled.
 *
 * <p>"Open" is {@code coalesce(parked_on, cancelled_on, relayed_on) is null} where a class index
 * is meant and {@code coalesce(relayed_on, cancelled_on, parked_on) is null} where the 1.9.0 claim
 * indexes are: the argument order is what lets the planner prove one index's predicate and not
 * the other's. A row's rank is {@code (case priority when 'HIGH' then 1 when 'LOW' then 3 else 2
 * end)}, the class indexes' own expression: no class, and any value this version does not know,
 * is NORMAL.
 */
final class OutboxPriorityClaimSql {

  /** The result-set mapping of {@link #CLAIM}: the row, then the columns below, in this order. */
  static final String MAPPING = "OutboxEvent.priorityClaim";

  /** The walk that picked the row: 1 HIGH, 2 NORMAL, 3 LOW. */
  static final String WALK = "claim_walk";

  /** The row's place among its walk's rows. */
  static final String POS = "claim_pos";

  /** A keyed head's place among its walk's keys; null for a row without a key. */
  static final String KEY_POS = "claim_key_pos";

  /** How far the HIGH walk got when its step bound stopped it, every head it found picked. */
  static final String UNTIL_HIGH = "claim_until_1";

  /** The same for the NORMAL walk. */
  static final String UNTIL_NORMAL = "claim_until_2";

  /** The same for the LOW walk. */
  static final String UNTIL_LOW = "claim_until_3";

  /** The key of the last HIGH head picked - locked by another transaction or not. */
  static final String KEY_HIGH = "claim_key_1";

  /** The same for the NORMAL walk. */
  static final String KEY_NORMAL = "claim_key_2";

  /** The same for the LOW walk. */
  static final String KEY_LOW = "claim_key_3";

  /** The id of the last HIGH row without a key that was picked - locked elsewhere or not. */
  static final String ID_HIGH = "claim_id_1";

  /** The same for the NORMAL class. */
  static final String ID_NORMAL = "claim_id_2";

  /** The same for the LOW class. */
  static final String ID_LOW = "claim_id_3";

  /** A class's walk reads at most this many keys per row asked for, and never fewer than... */
  static final int STEPS_PER_ROW = 4;

  /** ...this many: stepping over one key costs about four index descents. */
  static final int STEP_FLOOR = 200;

  /**
   * The claim of the three classes. Parameters: {@code :now}; {@code :limit} - the rows to pick,
   * and the heads and the rows without a key each class reads at most; and three arrays, given as
   * literals, with one element for each class in the order HIGH, NORMAL, LOW: {@code :afterKeys}
   * the key cursors ({@code ""} = from the first key), {@code :afterIds} the id cursors of the rows
   * without a key (0 = from the first), {@code :reserved} the places of each class picked before
   * any other row. {@code :skipping} - this pod leaves rows (a limited receiver, a paused
   * transport): a class's keyed heads and its rows without a key then take turns, one by one, so a
   * backlog of one kind never hides the other; otherwise the older goes first. The keys each class
   * walks at most - its step bound - are the statement's own: {@value #STEPS_PER_ROW} for every row
   * asked for, and never fewer than {@value #STEP_FLOOR}.
   *
   * <p>{@code no_key} is always null and there for its COLLATION: the walk compares and sorts keys
   * in the byte order of the column {@code ordering_key}, whatever the database's own order, and
   * takes it from the column. A {@code collate "C"} behind the array's subscript would say the
   * same, and JSqlParser cannot read it; nor does its version 5.3 read a {@code limit (select
   * ...)}, hence {@code fetch first}.
   */
  static final String CLAIM =
      """
      with recursive
        args (now, lim, steps, skipping, no_key) as (
          select cast(:now as timestamptz), cast(:limit as integer),
            greatest(200, cast(:limit as integer) * 4), cast(:skipping as boolean),
            (select o.ordering_key from outbox o where false)),
        in_flight as (
          select coalesce(array_agg(distinct f.ordering_key), '{}') as keys from outbox f
          where f.claimed_until > (select a.now from args a)
            and f.claimed_until > timestamptz '2000-01-01 UTC' and f.relayed_on is null
            and f.lane = 'CONCURRENT' and f.ordering_key is not null),
        cand as (
          select cls.rank as walk, cls.reserved, c.id, c.key_pos, c.k, c.pos, c.walked
          from args a
          cross join lateral (values
              (1, coalesce(a.no_key, (cast(:afterKeys as varchar[]))[1]),
                (cast(:afterIds as bigint[]))[1], cast('{}' as integer[]),
                (cast(:reserved as integer[]))[1]),
              (2, coalesce(a.no_key, (cast(:afterKeys as varchar[]))[2]),
                (cast(:afterIds as bigint[]))[2], cast('{1}' as integer[]),
                (cast(:reserved as integer[]))[2]),
              (3, coalesce(a.no_key, (cast(:afterKeys as varchar[]))[3]),
                (cast(:afterIds as bigint[]))[3], cast('{1,2}' as integer[]),
                (cast(:reserved as integer[]))[3])
            ) cls (rank, after, after_id, urgent, reserved)
          cross join lateral (
            with recursive
              walk (k, n) as (
                select cls.after, 0
                union all
                select
                  case when w.n = 0 or w.k > cls.after
                    then coalesce(
                      (select o.ordering_key from outbox o
                       where o.lane = 'CONCURRENT' and o.ordering_key is not null
                         and coalesce(o.parked_on, o.cancelled_on, o.relayed_on) is null
                         and (case o.priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end)
                           = cls.rank
                         and o.ordering_key > w.k
                       order by o.ordering_key limit 1),
                      (select o.ordering_key from outbox o
                       where o.lane = 'CONCURRENT' and o.ordering_key is not null
                         and coalesce(o.parked_on, o.cancelled_on, o.relayed_on) is null
                         and (case o.priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end)
                           = cls.rank
                         and o.ordering_key <= cls.after
                       order by o.ordering_key limit 1))
                    else
                      (select o.ordering_key from outbox o
                       where o.lane = 'CONCURRENT' and o.ordering_key is not null
                         and coalesce(o.parked_on, o.cancelled_on, o.relayed_on) is null
                         and (case o.priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end)
                           = cls.rank
                         and o.ordering_key > w.k and o.ordering_key <= cls.after
                       order by o.ordering_key limit 1)
                    end,
                  w.n + 1
                from walk w where w.k is not null and w.n < a.steps),
              heads as (
                select h.id, keys.n as key_pos, keys.k from walk keys
                cross join lateral (
                  select h.id from outbox h
                  where h.lane = 'CONCURRENT' and h.ordering_key = keys.k
                    and coalesce(h.relayed_on, h.cancelled_on, h.parked_on) is null
                    and (h.release_at is null or h.release_at <= a.now)
                     and h.next_attempt_on <= a.now
                     and (h.claimed_until is null or h.claimed_until <= a.now)
                  order by h.id limit 1) h
                where keys.n > 0 and keys.k is not null
                  and keys.k <> all (cast((select i.keys from in_flight i) as varchar[]))
                  and (select d.id from outbox d
                       where d.lane = 'CONCURRENT' and d.ordering_key = keys.k
                         and coalesce(d.parked_on, d.cancelled_on, d.relayed_on) is null
                         and (case d.priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end)
                           = cls.rank
                         and (d.release_at is null or d.release_at <= a.now)
                          and d.next_attempt_on <= a.now
                          and (d.claimed_until is null or d.claimed_until <= a.now)
                       order by d.ordering_key, d.id limit 1) is not null
                  and (select m.id from outbox m
                       where m.lane = 'CONCURRENT' and m.ordering_key = keys.k
                         and coalesce(m.parked_on, m.cancelled_on, m.relayed_on) is null
                         and (case m.priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end)
                           = any (cls.urgent)
                         and (m.release_at is null or m.release_at <= a.now)
                          and m.next_attempt_on <= a.now
                          and (m.claimed_until is null or m.claimed_until <= a.now)
                       limit 1) is null
                limit a.lim),
              unkeyed as (
                select r.id, row_number() over (order by r.part, r.id) as turn
                from (
                  (select 1 as part, u.id from outbox u
                   where u.lane = 'CONCURRENT' and u.ordering_key is null
                     and coalesce(u.parked_on, u.cancelled_on, u.relayed_on) is null
                     and (case u.priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end)
                       = cls.rank
                     and u.id > cls.after_id
                     and (u.release_at is null or u.release_at <= a.now)
                      and u.next_attempt_on <= a.now
                      and (u.claimed_until is null or u.claimed_until <= a.now)
                   order by u.id limit a.lim)
                  union all
                  (select 2 as part, u.id from outbox u
                   where u.lane = 'CONCURRENT' and u.ordering_key is null
                     and coalesce(u.parked_on, u.cancelled_on, u.relayed_on) is null
                     and (case u.priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end)
                       = cls.rank
                     and u.id <= cls.after_id
                     and (u.release_at is null or u.release_at <= a.now)
                      and u.next_attempt_on <= a.now
                      and (u.claimed_until is null or u.claimed_until <= a.now)
                   order by u.id limit a.lim)) r
                order by turn limit a.lim)
            select s.id, s.key_pos, s.k,
              row_number() over (
                order by case when a.skipping then s.turn else s.age end, s.key_pos) as pos,
              a.no_key as walked
            from (
              select w.id, w.key_pos, w.k,
                row_number() over (order by w.key_pos) as turn,
                max(w.id) over (order by w.key_pos rows between unbounded preceding and current row)
                  as age
              from heads w
              union all
              select u.id, cast(null as integer), a.no_key, u.turn, u.id
              from unkeyed u) s
            union all
            select cast(null as bigint), cast(null as integer), a.no_key,
              cast(null as bigint),
              case when (select count(*) from heads) < a.lim
                  and not exists (select 1 from walk w where w.k is null)
                then (select w.k from walk w where w.n > 0 order by w.n desc limit 1) end
          ) c),
        picked as (
          select c.id, c.walk, c.pos, c.key_pos, c.k from cand c
          where c.id is not null
          order by case when c.pos <= c.reserved then 0 else 1 end, c.walk, c.pos
          fetch first (select a.lim from args a) rows only),
        locked as (
          select e.*, p.walk as claim_walk, p.pos as claim_pos, p.key_pos as claim_key_pos
          from picked p
            join outbox e on e.id = p.id
          where coalesce(e.relayed_on, e.cancelled_on, e.parked_on) is null
            and (e.release_at is null or e.release_at <= (select a.now from args a))
            and e.next_attempt_on <= (select a.now from args a)
            and (e.claimed_until is null or e.claimed_until <= (select a.now from args a))
          order by e.id
          for update of e skip locked),
        swept as (
          select
            max(case when m.walk = 1 then m.walked end) as claim_until_1,
            max(case when m.walk = 2 then m.walked end) as claim_until_2,
            max(case when m.walk = 3 then m.walked end) as claim_until_3,
            (select p.k from picked p where p.walk = 1 and p.key_pos is not null
             order by p.key_pos desc limit 1) as claim_key_1,
            (select p.id from picked p where p.walk = 1 and p.key_pos is null
             order by p.pos desc limit 1) as claim_id_1,
            (select p.k from picked p where p.walk = 2 and p.key_pos is not null
             order by p.key_pos desc limit 1) as claim_key_2,
            (select p.id from picked p where p.walk = 2 and p.key_pos is null
             order by p.pos desc limit 1) as claim_id_2,
            (select p.k from picked p where p.walk = 3 and p.key_pos is not null
             order by p.key_pos desc limit 1) as claim_key_3,
            (select p.id from picked p where p.walk = 3 and p.key_pos is null
             order by p.pos desc limit 1) as claim_id_3
          from (
            select c.walk, c.walked from cand c
            where c.id is null
              and (select max(x.key_pos) from cand x where x.walk = c.walk)
                is not distinct from (select max(p.key_pos) from picked p where p.walk = c.walk)) m)
      select l.*, s.*
      from swept s
        left join locked l on true""";

  private OutboxPriorityClaimSql() {}
}
