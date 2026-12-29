package org.opentmf.outbox.internal;

import jakarta.persistence.LockModeType;
import jakarta.persistence.QueryHint;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import org.opentmf.outbox.OutboxArchRules;
import org.opentmf.outbox.OutboxEvent;
import org.opentmf.outbox.OutboxMaintenanceService;
import org.opentmf.outbox.OutboxWriter;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.NativeQuery;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.jpa.repository.QueryHints;
import org.springframework.data.querydsl.QuerydslPredicateExecutor;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Repository for {@link OutboxEvent}. Accessed only by the library itself (writer, relay,
 * metrics, maintenance) — consumers go through {@link OutboxWriter} and
 * {@link OutboxMaintenanceService}; the seal is enforceable via {@link OutboxArchRules}.
 * {@link QuerydslPredicateExecutor} backs the TMF630 ops list.
 */
public interface OutboxEventRepository
    extends JpaRepository<OutboxEvent, Long>, QuerydslPredicateExecutor<OutboxEvent> {

  /** The query timeout hint (not a planner hint): a gauge query cannot hang the refresher. */
  String GAUGE_TIMEOUT_HINT = "jakarta.persistence.query.timeout";

  /** A gauge query that does not answer within 5 s fails the refresh (the gauges read NaN). */
  String GAUGE_TIMEOUT_MILLIS = "5000";


  /**
   * The ORDERED lane's claim ({@link OutboxClaimSql#ORDERED}, native since 1.9.0): pending, not
   * cancelled, not parked, released (no hold, or the hold has passed), due rows with no live
   * lease whose stamped lane is ORDERED or null, in {@code id} order, {@code FOR UPDATE SKIP
   * LOCKED}. Together with {@link #claimConcurrent} this is the ONE place the eligibility
   * predicate lives.
   *
   * @param limit rows to claim at most (the batch size)
   */
  @Query(value = OutboxClaimSql.ORDERED, nativeQuery = true)
  List<OutboxEvent> claimOrdered(@Param("now") OffsetDateTime now, @Param("limit") int limit);

  /**
   * The CONCURRENT lane's claim, first pass ({@link OutboxClaimSql#CONCURRENT}): the same
   * eligibility over rows stamped CONCURRENT, plus the ORDERING-KEY rule - a keyed row is
   * claimable only as its key's first due row and only while no row of its key is in flight, and
   * its rows go in {@code id} order on the happy path; a row in backoff lets later rows of its
   * key pass, as before. These rows are CANDIDATES: across pods the worker then tries the keys'
   * advisory locks ({@link #tryLockKeys}) and re-checks them in a new snapshot
   * ({@link #recheckKeyedHeads}), so a key never has two rows in flight, within a pod or across
   * pods.
   *
   * @param after the round-robin cursor: only keys above it ({@code ""} = from the first key)
   * @param limit rows to claim at most (the lane's room)
   */
  @Query(value = OutboxClaimSql.CONCURRENT, nativeQuery = true)
  List<OutboxEvent> claimConcurrent(
      @Param("now") OffsetDateTime now, @Param("after") String after, @Param("limit") int limit);

  /**
   * The CONCURRENT lane's claim BY PRIORITY CLASS (1.13.0, {@link OutboxPriorityClaimSql#CLAIM}),
   * run in place of {@link #claimConcurrent} and its wrap pass while {@code
   * opentmf.outbox.priority.enabled} is true: the same eligibility and the same ORDERING-KEY rule,
   * the rows picked by class. The rows are CANDIDATES, as {@link #claimConcurrent}'s are.
   *
   * @return per row: the row, its walk (1 HIGH, 2 NORMAL, 3 LOW), its place in the walk, a keyed
   *     head's place among the walk's keys, then - the same on every row - how far each class's
   *     walk got when its step bound stopped it, the key of the last head picked of each class and
   *     the id of its last row without a key; ONE row without an outbox row when none was locked
   */
  @NativeQuery(
      value = OutboxPriorityClaimSql.CLAIM,
      sqlResultSetMapping = OutboxPriorityClaimSql.MAPPING)
  List<Object[]> claimByPriority(
      @Param("now") OffsetDateTime now,
      @Param("limit") int limit,
      @Param("afterKeys") String afterKeys,
      @Param("afterIds") String afterIds,
      @Param("reserved") String reserved,
      @Param("skipping") boolean skipping);

  /**
   * The keyed part of {@link #claimConcurrent} alone, for a pod that leaves rows ({@link
   * OutboxSkippingClaimSql#KEYED}, 1.13.0); its wrap pass is {@link #claimConcurrentWrap}.
   */
  @Query(value = OutboxSkippingClaimSql.KEYED, nativeQuery = true)
  List<OutboxEvent> claimKeyedPastSkipped(
      @Param("now") OffsetDateTime now, @Param("after") String after, @Param("limit") int limit);

  /**
   * The due rows without a key with {@code above < id <= upTo}, for a pod that leaves rows ({@link
   * OutboxSkippingClaimSql#UNKEYED}, 1.13.0).
   */
  @Query(value = OutboxSkippingClaimSql.UNKEYED, nativeQuery = true)
  List<OutboxEvent> claimUnkeyedPastSkipped(
      @Param("now") OffsetDateTime now,
      @Param("above") long above,
      @Param("upTo") long upTo,
      @Param("limit") int limit);

  /**
   * The keys of the heads the first pass would find above {@code after}, up to {@code limit}, with
   * no row locked ({@link OutboxClaimSql#CONCURRENT_HEADS}): asked only after a SHORT first pass,
   * it tells "the keys ran out" (fewer than {@code limit}) from "heads were locked by another pod's
   * claim", and how far the pass walked.
   */
  @Query(value = OutboxClaimSql.CONCURRENT_HEADS, nativeQuery = true)
  List<String> concurrentHeadKeys(
      @Param("now") OffsetDateTime now, @Param("after") String after, @Param("limit") int limit);

  /**
   * The CONCURRENT lane's wrap-around pass ({@link OutboxClaimSql#CONCURRENT_WRAP}): keyed rows
   * only, keys from the first up to {@code until} (the cursor), by the same rules.
   */
  @Query(value = OutboxClaimSql.CONCURRENT_WRAP, nativeQuery = true)
  List<OutboxEvent> claimConcurrentWrap(
      @Param("now") OffsetDateTime now, @Param("until") String until, @Param("limit") int limit);

  /**
   * Tries - never waits for - the claim transaction's advisory lock of every candidate key, in ONE
   * statement ({@link OutboxClaimSql#KEY_LOCKS}).
   *
   * @param keys the distinct candidate keys as a PostgreSQL array literal, e.g. {@code {"a","b"}}
   * @return the keys locked; a key missing = another pod is claiming it now
   */
  @Query(value = OutboxClaimSql.KEY_LOCKS, nativeQuery = true)
  List<String> tryLockKeys(@Param("namespace") int namespace, @Param("keys") String keys);

  /**
   * Of the keyed candidates, those still claimable as their key's head with nothing of their key
   * in flight - in a NEW snapshot, after the key locks ({@link OutboxClaimSql#RECHECK}).
   *
   * @param ids the candidates as a PostgreSQL array literal, e.g. {@code {7,12}}
   */
  @Query(value = OutboxClaimSql.RECHECK, nativeQuery = true)
  List<Long> recheckKeyedHeads(@Param("now") OffsetDateTime now, @Param("ids") String ids);

  /**
   * The open rows right behind each head, per key in {@code id} order, at most {@code limit} per
   * key ({@link OutboxClaimSql#TAIL}, 1.12.0) - read inside the claim, after the re-check.
   *
   * @param heads the re-checked heads as a PostgreSQL array literal, e.g. {@code {7,12}}
   */
  @Query(value = OutboxClaimSql.TAIL, nativeQuery = true)
  List<OutboxEvent> keyRunTails(@Param("heads") String heads, @Param("limit") int limit);

  /**
   * Of a claim's run rows, those still due and leased by nobody, locked ({@link
   * OutboxClaimSql#TAIL_LOCK}, 1.12.0); a row another transaction holds locked is skipped.
   *
   * @param ids the rows as a PostgreSQL array literal, e.g. {@code {7,12}}
   */
  @Query(value = OutboxClaimSql.TAIL_LOCK, nativeQuery = true)
  List<Long> lockKeyRunTails(@Param("now") OffsetDateTime now, @Param("ids") String ids);

  /**
   * Writes one lease end on every claimed row it names, in ONE statement
   * ({@link OutboxClaimSql#STAMP}) - inside the claim transaction that locked them.
   *
   * @param ids the rows as a PostgreSQL array literal, e.g. {@code {7,12}}
   */
  @Modifying
  @Query(value = OutboxClaimSql.STAMP, nativeQuery = true)
  int stampLeases(@Param("stamp") OffsetDateTime stamp, @Param("ids") String ids);

  /**
   * The send heartbeat ({@link OutboxClaimSql#RENEW_SENDING}, 1.9.0): renews the leases of rows
   * this pod is sending, each guarded on its stamp, and marks the sends as under way.
   *
   * @param ids the rows as a PostgreSQL array literal, e.g. {@code {7,12}}
   * @param stamps each row's current lease end, in the same order, e.g. {@code {"2026-..Z",..}}
   * @param renewed each row's new lease end, in the same order
   * @param since when each row's send started, in the same order
   * @return the ids renewed - a row missing is no longer this holder's
   */
  @Query(value = OutboxClaimSql.RENEW_SENDING, nativeQuery = true)
  List<Long> renewSending(
      @Param("ids") String ids,
      @Param("stamps") String stamps,
      @Param("renewed") String renewed,
      @Param("since") String since);

  /**
   * Gives queued rows back ({@link OutboxClaimSql#RELEASE}, 1.9.0): their leases cleared, each
   * guarded on its stamp, due at once.
   *
   * @param ids the rows as a PostgreSQL array literal, e.g. {@code {7,12}}
   * @param stamps each row's lease end, in the same order
   * @return the rows released
   */
  @Modifying
  @Query(value = OutboxClaimSql.RELEASE, nativeQuery = true)
  int releaseLeases(
      @Param("ids") String ids, @Param("stamps") String stamps, @Param("now") OffsetDateTime now);

  /** The database's clock ({@code clock_timestamp()}, no table read) - the outbox's time (1.9.0). */
  @Query(value = "select clock_timestamp()", nativeQuery = true)
  Instant databaseNow();

  /**
   * The RELAYED booking in ONE statement ({@link OutboxClaimSql#BOOK_RELAYED}), guarded on the
   * lease this holder stamped: the booked row, managed - or empty when the lease lapsed and
   * another holder re-stamped the row (or booked it), and the caller books nothing.
   */
  @Query(value = OutboxClaimSql.BOOK_RELAYED, nativeQuery = true)
  Optional<OutboxEvent> bookRelayed(
      @Param("id") long id,
      @Param("stamp") OffsetDateTime stamp,
      @Param("relayedOn") OffsetDateTime relayedOn);

  /**
   * The LEASE GUARD: the row under a waiting {@code for update} lock, but only while it still
   * carries the lease this holder stamped - empty means the lease lapsed and another holder
   * re-stamped it (or it was booked), and the caller books nothing.
   */
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("select e from OutboxEvent e where e.id = :id and e.claimedUntil = :stamp")
  Optional<OutboxEvent> lockLeased(@Param("id") long id, @Param("stamp") OffsetDateTime stamp);

  /**
   * One row under a WAITING {@code for update} lock (no SKIP LOCKED, no timeout hint) - the
   * ops actions (cancel, unpark) read through this so they serialize against a relay claim in
   * flight: the action sees the row AS THE RELAY LEFT IT, never a stale pre-claim snapshot.
   * Since 1.3.0 the relay holds no lock across a send - the action serialises against the short
   * claim and booking transactions only; a row in flight is refused (1.4.0, see cancel). The
   * claims skip a row an ops action holds.
   */
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("select e from OutboxEvent e where e.id = :id")
  Optional<OutboxEvent> lockById(@Param("id") long id);

  /** A gauge's two lanes, from one statement (1.4.0): a null lane counts as ORDERED. */
  interface LaneCounts {
    long getOrdered();

    long getConcurrent();
  }

  /** A gauge's three priority classes, from one statement (1.13.0): CONCURRENT rows only. */
  interface ClassCounts {
    long getHigh();

    long getNormal();

    long getLow();
  }

  /** Each class's oldest open instant; {@code null} = no open row of the class, parked aside. */
  interface ClassSince {
    Instant getHigh();

    Instant getNormal();

    Instant getLow();
  }

  /** Per class, the open rows that are not parked ({@link OutboxPriorityGaugeSql}, 1.13.0). */
  @QueryHints(@QueryHint(name = GAUGE_TIMEOUT_HINT, value = GAUGE_TIMEOUT_MILLIS))
  @Query(value = OutboxPriorityGaugeSql.OPEN_NOT_PARKED, nativeQuery = true)
  ClassCounts countOpenNotParkedByClass();

  /** Per class, the parked rows. */
  @QueryHints(@QueryHint(name = GAUGE_TIMEOUT_HINT, value = GAUGE_TIMEOUT_MILLIS))
  @Query(value = OutboxPriorityGaugeSql.PARKED, nativeQuery = true)
  ClassCounts countParkedByClass();

  /** Per class, the instant its oldest open row that is not parked became deliverable. */
  @QueryHints(@QueryHint(name = GAUGE_TIMEOUT_HINT, value = GAUGE_TIMEOUT_MILLIS))
  @Query(value = OutboxPriorityGaugeSql.OPEN_SINCE, nativeQuery = true)
  ClassSince findOldestOpenSinceByClass();

  /** Per class, the rows under a live lease whose send is not booked yet. */
  @QueryHints(@QueryHint(name = GAUGE_TIMEOUT_HINT, value = GAUGE_TIMEOUT_MILLIS))
  @Query(value = OutboxPriorityGaugeSql.IN_FLIGHT, nativeQuery = true)
  ClassCounts countInFlightByClass(@Param("now") OffsetDateTime now);

  /** An index of the outbox table; the definition is for the reader of a line. */
  interface TableIndex {
    String getName();

    boolean getValid();

    String getColumns();

    int getKeys();

    boolean getUniqueIndex();

    String getCondition();

    String getDefinition();
  }

  /** The table's indexes - read only while a feature with indexes of its own is switched on. */
  @QueryHints(@QueryHint(name = GAUGE_TIMEOUT_HINT, value = GAUGE_TIMEOUT_MILLIS))
  @Query(value = OutboxIndexSql.INDEXES, nativeQuery = true)
  List<TableIndex> findIndexes();

  /** The open rows of one listed kind, or of all others together ({@code kind} null). */
  interface KindCounts {
    String getKind();

    String getPriority();

    /** {@code CONCURRENT}, or {@code ORDERED} for every other row; null in a count by class. */
    String getLane();

    long getDue();

    long getHeld();

    long getParked();

    Instant getSince();
  }

  /** The open rows by kind and lane ({@link OutboxNameGaugeSql}, 1.13.0; the lane 1.14.0). */
  @QueryHints(@QueryHint(name = GAUGE_TIMEOUT_HINT, value = GAUGE_TIMEOUT_MILLIS))
  @Query(value = OutboxNameGaugeSql.BY_KIND, nativeQuery = true)
  List<KindCounts> countOpenByKind(
      @Param("kinds") List<String> kinds, @Param("now") OffsetDateTime now);

  /** The CONCURRENT lane's open rows by kind and priority class. */
  @QueryHints(@QueryHint(name = GAUGE_TIMEOUT_HINT, value = GAUGE_TIMEOUT_MILLIS))
  @Query(value = OutboxNameGaugeSql.BY_KIND_AND_CLASS, nativeQuery = true)
  List<KindCounts> countOpenByKindAndClass(
      @Param("kinds") List<String> kinds, @Param("now") OffsetDateTime now);

  /** The parked rows of one configured address, or of no listed one ({@code address} null). */
  interface ReceiverCounts {
    String getAddress();

    String getCause();

    long getParked();
  }

  /** The parked rows by configured address and cause ({@link OutboxReceiverGaugeSql}, 1.14.0). */
  @QueryHints(@QueryHint(name = GAUGE_TIMEOUT_HINT, value = GAUGE_TIMEOUT_MILLIS))
  @Query(value = OutboxReceiverGaugeSql.PARKED, nativeQuery = true)
  List<ReceiverCounts> countParkedByReceiver(@Param("addresses") List<String> addresses);

  /** The oldest open instant of each lane; {@code null} = no open row in that lane. */
  interface LaneSince {
    Instant getOrdered(); // a native timestamptz scalar comes back as Instant

    Instant getConcurrent();
  }

  /** Open rows that are not parked (pending minus parked), per lane - half of {@code pending}. */
  @QueryHints(@QueryHint(name = GAUGE_TIMEOUT_HINT, value = GAUGE_TIMEOUT_MILLIS))
  @Query(value = OutboxGaugeSql.OPEN_NOT_PARKED, nativeQuery = true)
  LaneCounts countOpenNotParked();

  /** Parked rows per lane - the {@code parked} gauge, and the other half of {@code pending}. */
  @QueryHints(@QueryHint(name = GAUGE_TIMEOUT_HINT, value = GAUGE_TIMEOUT_MILLIS))
  @Query(value = OutboxGaugeSql.PARKED, nativeQuery = true)
  LaneCounts countParked();

  /**
   * Per lane, the instant the oldest open row became deliverable - {@code created_on}, or its
   * hold if that came later; a held row's instant lies in the future - backs {@code relay-lag}.
   */
  @QueryHints(@QueryHint(name = GAUGE_TIMEOUT_HINT, value = GAUGE_TIMEOUT_MILLIS))
  @Query(value = OutboxGaugeSql.OPEN_SINCE, nativeQuery = true)
  LaneSince findOldestOpenSince();

  /** Open rows under a live lease, per lane - the {@code in-flight} gauge. */
  @QueryHints(@QueryHint(name = GAUGE_TIMEOUT_HINT, value = GAUGE_TIMEOUT_MILLIS))
  @Query(value = OutboxGaugeSql.IN_FLIGHT, nativeQuery = true)
  LaneCounts countInFlight(@Param("now") OffsetDateTime now);

  /**
   * Retention prune, one BATCH of relayed rows older than the cutoff, in its OWN transaction -
   * {@code REQUIRES_NEW}: a caller already in a transaction does not hold every batch in it.
   * Parked rows have {@code relayed_on is null}, so they structurally never match.
   *
   * @return the rows deleted - fewer than {@code limit} means none are left
   */
  @Modifying
  @Transactional(propagation = Propagation.REQUIRES_NEW)
  @Query(value = OutboxPruneSql.RELAYED, nativeQuery = true)
  int deleteRelayedBatch(@Param("cutoff") OffsetDateTime cutoff, @Param("limit") int limit);

  /** Retention prune of the other terminal state: one batch of cancelled rows. */
  @Modifying
  @Transactional(propagation = Propagation.REQUIRES_NEW)
  @Query(value = OutboxPruneSql.CANCELLED, nativeQuery = true)
  int deleteCancelledBatch(@Param("cutoff") OffsetDateTime cutoff, @Param("limit") int limit);

  /**
   * Unpark by filter, one BATCH: one destination's parked rows within the parked-on range, oldest
   * parked first, each left as the single unpark leaves it.
   *
   * @return the rows unparked - fewer than {@code limit} means none are left
   */
  @Modifying
  @Transactional(propagation = Propagation.REQUIRES_NEW)
  @Query(value = OutboxUnparkSql.BY_DESTINATION, nativeQuery = true)
  int unparkBatch(
      @Param("now") OffsetDateTime now,
      @Param("destination") String destination,
      @Param("parkedFrom") OffsetDateTime parkedFrom,
      @Param("parkedTo") OffsetDateTime parkedTo,
      @Param("limit") int limit);

  /** The same, narrowed to one {@code reference}. */
  @Modifying
  @Transactional(propagation = Propagation.REQUIRES_NEW)
  @Query(value = OutboxUnparkSql.BY_REFERENCE, nativeQuery = true)
  int unparkBatchByReference(
      @Param("now") OffsetDateTime now,
      @Param("destination") String destination,
      @Param("parkedFrom") OffsetDateTime parkedFrom,
      @Param("parkedTo") OffsetDateTime parkedTo,
      @Param("reference") String reference,
      @Param("limit") int limit);
}
