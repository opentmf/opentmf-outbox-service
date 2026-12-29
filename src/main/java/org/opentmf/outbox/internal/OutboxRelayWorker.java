package org.opentmf.outbox.internal;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.opentmf.outbox.OutboxBooking;
import org.opentmf.outbox.OutboxBooking.Outcome;
import org.opentmf.outbox.OutboxEvent;
import org.opentmf.outbox.OutboxFailureText;
import org.opentmf.outbox.OutboxLeaseLapsedException;
import org.opentmf.outbox.OutboxPriority;
import org.opentmf.outbox.OutboxProperties;
import org.opentmf.outbox.OutboxPublisher;
import org.opentmf.outbox.OutboxPublisher.ExhaustionOutcome;
import org.opentmf.outbox.OutboxPublisher.Lane;
import org.opentmf.outbox.OutboxRelayedListener;
import org.opentmf.outbox.OutboxSendError;
import org.opentmf.outbox.TerminalOutboxException;
import org.opentmf.outbox.internal.OutboxMetrics.FailedOutcome;
import org.opentmf.outbox.internal.OutboxPriorityTurns.Pick;
import org.springframework.transaction.support.TransactionOperations;

/**
 * One relay pass, CLAIMED BY LEASE (1.3.0): one short claim transaction per lane takes that
 * lane's due rows over its own query ({@code FOR UPDATE SKIP LOCKED}), resolves each row's
 * publisher, stamps {@code claimed_until} on the rows it takes and COMMITS. The sends then run
 * in NO transaction - CONCURRENT rows on the lane's threads, ORDERED rows one after another on
 * the ORDERED lane's one thread (1.8.0; the calling relay thread before, which held back the next
 * CONCURRENT claim for a whole ORDERED batch) - and each outcome is written by its own short
 * booking transaction,
 * guarded on the lease value this holder stamped: a holder whose lease lapsed (and whose row
 * another holder may own now) books nothing. At-least-once holds - a crash between delivery and
 * booking redelivers once the lease lapses, and the {@code x-idempotency-key} makes the
 * consumer's dedup trivial. No database connection is held while a send is in flight.
 *
 * <p>The lane is the one STAMPED on the row at append (null = ORDERED) - it wins even if the
 * publisher would now name another. The CLAIM takes: ORDERED rows up to {@code batch-size} (when
 * the relay says ORDERED rows may be due and the ORDERED lane is idle - one batch in flight per
 * pod); CONCURRENT rows up to the lane's ROOM - ahead of its slots, into its hand-off queue as
 * deep as the sends allow (1.6.0, 1.9.0), never a row this pod still holds queued - the query
 * itself keeping a key from going into flight twice. Neither lane's query reads the other lane's rows, so
 * no backlog of one can hide a row of the other. A claim's cost on the relay thread does not grow
 * with the rows it takes (1.6.0): ONE statement tries every candidate key's advisory lock, ONE
 * re-checks the locked candidates, and ONE stamps every lease of the same length.
 *
 * <p>The claim also moves {@code next_attempt_on} to the lease end: a pre-1.3.0 relay (which
 * knows no lease) then sees a leased row as not due during a rolling upgrade, and a lapsed lease
 * leaves the row due at the lapse for both. Every booking sets {@code next_attempt_on} again.
 *
 * <p>ORDERED rows are stamped with the SHORT ordered lease, and each row's lease is RENEWED in
 * the booking transaction of the row before it - so every lease covers one send, never the whole
 * batch; a row cancelled before its turn is released unsent. A CONCURRENT row that waited in the
 * hand-off queue for a tenth of its lease or longer is leased again the same way when it leaves
 * the queue, right before its send, so every send starts with at least nine tenths of its lease -
 * and a pod never claims a row it still holds queued, so a lease that lapsed in the queue costs
 * the row nothing but the renewal (1.9.0).
 *
 * <p>WHILE a send runs, the {@link OutboxSendHeartbeat} keeps its lease - up to the send's bound,
 * the larger of its lease and {@code send-timeout} (1.9.0) - and marks the send as under way
 * ({@code sending_since}). A lease that lapses on a row whose send was under way (its pod died, or
 * the send outran its bound) COUNTS as a failed attempt when the next claim takes the row: booked
 * like any failure ({@link OutboxLeaseLapsedException} - backoff, then the publisher's budget
 * parks or drops it), the row not sent on that claim. A send that never ends thus exhausts its
 * row instead of being re-sent every lease forever, and its ORDERED lane or its key moves on.
 * A lease that lapses on a row held UNSENT (queued, behind an ORDERED head) costs it nothing.
 *
 * <p>Anything a publisher, a booking hook or a relayed listener throws - an {@link Error}
 * included - is a failed attempt under the same policy (1.9.0; an {@code Error} as the cause of
 * an {@link OutboxSendError}); a failure booking whose hook throws again is booked without the
 * hook, so the attempt counts. No throwable leaves a relay thread.
 *
 * <p>On failure: {@code attempts++}, {@code last_error} recorded, {@code next_attempt_on}
 * pushed out by the publisher's backoff (library exponential backoff by default); at the
 * publisher's budget (library {@code max-attempts} by default) the row is EXHAUSTED: PARK
 * stamps {@code parked_on} (excluded from claims, the {@code parked} gauge alerts, unparking
 * is an explicit ops action) or DROP stamps {@code relayed_on} with the forensics kept (no
 * listener fires, the {@code dropped} counter books it). A {@link TerminalOutboxException}
 * reaches exhaustion immediately. The failure bookkeeping NEVER touches {@code release_at}: the
 * scheduled-send hold and the retry schedule are separate facts (the entity maps the hold
 * {@code updatable = false}, and a regression test names the property).
 */
@Slf4j
@RequiredArgsConstructor
class OutboxRelayWorker {

  /** Bound for the persisted {@code last_error} text - keeps forensic rows sane. */
  static final int LAST_ERROR_MAX_LENGTH = 4000;

  private static final Runnable NOTHING = () -> {};

  /**
   * While a transport is paused on this pod, a claim reads up to this many times its limit
   * (1.11.0): the paused transport's rows it skips do not hide the rows behind them.
   */
  static final int SKIP_WINDOW = 10;

  /**
   * The rows a CONCURRENT claim reads at most while this pod leaves rows (1.13.0), unless its room
   * is larger: they are locked and loaded with their payloads.
   */
  static final int SKIP_ROWS_MAX = 1_000;

  private final OutboxEventRepository repository;
  private final OutboxPublisherRouter router;
  private final OutboxBackoff backoff;
  private final OutboxMetrics metrics;
  private final OutboxProperties properties;
  private final List<OutboxRelayedListener> relayedListeners;
  /** The claims and the ORDERED bookings: READ COMMITTED whatever the application's default. */
  private final TransactionOperations tx;

  /**
   * The CONCURRENT lane's bookings and renewals: the application's default isolation (1.6.0) -
   * one guarded statement each, so the READ COMMITTED pin bought nothing there but a round trip.
   */
  private final TransactionOperations laneTx;

  private final OutboxConcurrentLane lane;

  /** The ORDERED lane's one thread (1.8.0): sends a claimed ORDERED batch off the relay thread. */
  private final OutboxOrderedLane orderedLane;

  /** The database's time (1.9.0): every lease, due time and booking instant. */
  private final OutboxClock clock;

  /** Keeps the lease of every send in flight, up to its bound (1.9.0). */
  private final OutboxSendHeartbeat heartbeat;

  /** The CONCURRENT claim's round-robin key cursor - read and moved on the relay thread only. */
  private String keyCursor = "";

  /**
   * While this pod leaves rows (1.13.0): the CONCURRENT claim's rows without a key are read on
   * above this id. 0 = from the first; relay thread only.
   */
  private long idCursor;

  /** While the pod leaves rows: whether the rows without a key have the next claim's first turn. */
  private boolean unkeyedNext;

  /**
   * The claim by priority class's cursors and owed rows (1.13.0) - relay thread only, and made by
   * the first such claim: with {@code opentmf.outbox.priority.enabled} false there is none.
   */
  private OutboxPriorityTurns turns;

  private BooleanSupplier claimByClass = () -> true;

  /**
   * The CONCURRENT rows this pod holds in the lane's queue, not yet sending (1.9.0): a claim never
   * takes one of them again. Up to 1.8.0 a queued row whose lease lapsed was claimed again by the
   * next pass and queued at the TAIL - and its old place was dropped as lost.
   */
  private final Map<Long, Leased> queuedHere = new ConcurrentHashMap<>();

  /** The units this pod holds in the lane's queue, by their head's id: a run, or one row. */
  private final Map<Long, List<Leased>> queuedRuns = new ConcurrentHashMap<>();

  /** Each named transport's claim pause on this pod (1.11.0), built on its first send verdict. */
  private final Map<String, OutboxClaimPause> pauses = new ConcurrentHashMap<>();

  /**
   * The slow-receiver limit of this pod's CONCURRENT lane (1.13.0, {@code
   * concurrent.slow-receiver}), made when first asked: the lane's workers tell it every send's
   * verdict, the claims ask it how many slots a receiver may hold.
   */
  private final AtomicReference<OutboxSlowReceivers> slowReceivers = new AtomicReference<>();

  /**
   * The CONCURRENT rows of a named receiver this pod holds, queued or sending (1.13.0): what a
   * limited receiver's slots are counted from. A row enters when its claim hands it to the lane
   * and leaves when its worker is done with it, when it is given back unsent, or when a send of
   * its run is presumed hung at its bound: a thread that never returns holds nothing of its
   * receiver's for good.
   */
  private final Set<Leased> heldHere = ConcurrentHashMap.newKeySet();

  /**
   * The failed attempts the running claim has booked itself, for rows no publisher takes (1.14.0):
   * counted when it commits, dropped with a claim that rolls back. The claiming thread's alone.
   */
  private final List<Runnable> failedInClaim = new ArrayList<>();

  /** The publisher classes whose {@code receiver} threw: each is told once. */
  private final Set<String> receiverThrew = ConcurrentHashMap.newKeySet();

  /**
   * Set when a stopping relay's grace has run out (1.12.0): from then on nothing is sent or booked
   * - a send that returns afterwards books nothing, and its row is redelivered once its lease
   * lapses, so no thread of the relay borrows a connection while the application's pool closes.
   */
  private volatile boolean closed;

  /**
   * The relay span of a row's round (1.12.0): opened, on the lane's thread, around the renewal, the
   * send and the booking of a row that stored a {@code traceparent}. None until the configuration
   * gives the application's registry - when the bean is made, before the relay starts, so every
   * lane thread (each started after it, by an executor hand-off) sees it.
   */
  private OutboxRelayObservation relayObservation = OutboxRelayObservation.NONE;

  /**
   * The text a failed attempt stores as {@code last_error} (1.12.0): the consumer's {@link
   * OutboxFailureText} bean, else today's text. Set as {@link #relayObservation} is, before the
   * relay starts.
   */
  private OutboxFailureText failureText = OutboxFailureText.DEFAULT;

  /**
   * One claimed row: its publisher, the lease value this holder stamped, and when - and, while it
   * is sent, what the {@link OutboxSendHeartbeat} needs (under {@link #lock}, which the booking
   * takes too).
   */
  static final class Leased {
    final OutboxEvent event;
    final OutboxPublisher publisher;
    final Duration leaseLength;

    /** The previous holder's lease lapsed while its send was under way: this claim counts it. */
    final boolean lapsedSending;

    /**
     * The receiver the publisher names for a CONCURRENT row (1.13.0, the slow-receiver limit), or
     * null: none named, an ORDERED row, or the limit switched off.
     */
    String receiver;

    final ReentrantLock lock = new ReentrantLock();
    OffsetDateTime leasedAt;
    volatile OffsetDateTime stamp;
    volatile boolean lost;

    /** Its RELAYED booking found the lease gone: another holder owns the row (1.12.0). */
    boolean unbooked;

    /** Found cancelled at its renewal and released unsent (1.12.0). */
    boolean cancelledUnsent;

    /** Whether the send is marked under way in the database ({@code sending_since}). */
    volatile boolean marked;

    /**
     * How long the claim that took the row ran, and when it committed ({@link System#nanoTime}).
     */
    long claimNanos;

    long claimCommittedAt;

    /** What the heartbeat runs once, on its own thread, when it presumes this row's send hung. */
    Runnable givenUp = NOTHING;

    boolean sending;
    boolean interrupted;
    Instant sendStartedAt;
    Thread sender;

    Leased(
        OutboxEvent event,
        OutboxPublisher publisher,
        OffsetDateTime leasedAt,
        OffsetDateTime stamp,
        boolean lapsedSending) {
      this.event = event;
      this.publisher = publisher;
      this.leasedAt = leasedAt;
      this.stamp = stamp;
      this.leaseLength = Duration.between(leasedAt, stamp);
      this.lapsedSending = lapsedSending;
    }

    /** The committed lease, mirrored on the (now detached) row. */
    void mirrorStamp() {
      event.setClaimedUntil(stamp);
      event.setNextAttemptOn(stamp); // a pre-1.3.0 relay sees the leased row as not due
      event.setSendingSince(null);
    }

    /** The claim that took the row ran {@code took} and committed at {@code committedAt}. */
    void claimed(long took, long committedAt) {
      claimNanos = took;
      claimCommittedAt = committedAt;
    }
  }

  /** The relay span of each row's round, from the application's registry (1.12.0). */
  void observeRounds(OutboxRelayObservation observation) {
    relayObservation = observation;
  }

  /**
   * With the priority classes switched on, whether THIS claim reads them (1.13.0): asked before
   * every CONCURRENT claim, on the relay thread. While it says no the claim is the one without
   * classes; a pod may go over and back at any claim, as pods with and without the classes share
   * one table: the key locks, the re-check and a key's run are the same for both.
   */
  void claimByClassWhile(BooleanSupplier indexesStand) {
    claimByClass = indexesStand;
  }

  /** The text of a failed attempt's {@code last_error}, from the consumer's bean (1.12.0). */
  void describeFailures(OutboxFailureText text) {
    failureText = text;
  }

  /**
   * The claim's rows, their stamps mirrored and the claim's time noted on each; the attempts it
   * booked for rows no publisher takes are counted now that it has committed.
   */
  private Claimed committed(Claimed claimed, long startedAt) {
    long committedAt = System.nanoTime();
    failedInClaim.forEach(Runnable::run);
    for (Leased row : claimed.rows()) {
      row.mirrorStamp();
      row.claimed(committedAt - startedAt, committedAt);
    }
    return claimed;
  }

  /**
   * One lane's claim: the rows leased, and whether the query came back full (more may wait). The
   * CONCURRENT claim's rows also come as RUNS (1.12.0): a key's head with the rows of its key it
   * leased behind it, sent in order on one slot; a row without a run is a run of one. {@code left}
   * are the rows a CONCURRENT claim went through and left due, by id (1.13.0).
   */
  private record Claimed(
      List<Leased> rows, boolean full, List<List<Leased>> runs, List<Long> left) {
    static final Claimed NONE = new Claimed(List.of(), false);

    Claimed(List<Leased> rows, boolean full) {
      this(rows, full, rows.stream().map(List::of).toList(), List.of());
    }
  }

  /**
   * One batch's outcome: the rows each lane claimed, and whether each lane's claim came back full
   * - more rows may be due, and the relay claims again at once. {@code left}: the rows the
   * CONCURRENT claim read and left due (1.13.0, a receiver limited or a transport paused here), by
   * id - none on a pod that leaves nothing.
   */
  record Batch(
      int ordered, int concurrent, boolean orderedFull, boolean concurrentFull, List<Long> left) {

    Batch(int ordered, int concurrent, boolean orderedFull, boolean concurrentFull) {
      this(ordered, concurrent, orderedFull, concurrentFull, List.of());
    }

    /** The rows claimed over both lanes. */
    int claimed() {
      return ordered + concurrent;
    }
  }

  private record Attempt(Object result, RuntimeException failure) {}

  /** A throwable as a booking's failure: an {@link Error} (or a sneaky checked one) wrapped. */
  static RuntimeException asFailure(Throwable thrown) {
    return thrown instanceof RuntimeException runtime ? runtime : new OutboxSendError(thrown);
  }

  /**
   * Claims one batch and hands each lane its rows: the CONCURRENT rows to the lane's queue, the
   * ORDERED batch to the ORDERED lane's thread. Neither send runs on the calling thread, so the
   * caller's next claim never waits for one (1.8.0).
   *
   * @param withOrdered whether to claim the ORDERED lane - the relay's word that ORDERED rows may
   *     be due; ignored while the ORDERED lane still sends its previous batch
   */
  public Batch relayBatch(boolean withOrdered) {
    Claimed ordered = withOrdered && !orderedLane.busy() ? claimOrdered() : Claimed.NONE;
    Claimed concurrent = claimConcurrent();
    for (List<Leased> run : concurrent.runs()) {
      Leased head = run.get(0);
      long headId = head.event.getId();
      run.forEach(row -> queuedHere.put(row.event.getId(), row));
      queuedRuns.put(headId, run);
      run.stream().filter(row -> row.receiver != null).forEach(heldHere::add);
      run.forEach(row -> row.givenUp = () -> run.forEach(heldHere::remove));
      Runnable send = run.size() == 1 ? () -> relayConcurrent(head) : () -> relayHeldRun(run);
      if (!lane.submit(headId, run.size(), send)) {
        queuedRuns.remove(headId);
        run.forEach(row -> queuedHere.remove(row.event.getId()));
        run.forEach(heldHere::remove);
        log.info(
            "Outbox row {} not sent - the relay is stopping; its lease lapses (and the lease of"
                + " the {} rows of its key's run behind it)",
            headId,
            run.size() - 1);
      }
    }
    List<Leased> orderedRows = ordered.rows();
    if (!orderedRows.isEmpty() && !orderedLane.submit(() -> relayOrdered(orderedRows))) {
      log.info(
          "Outbox ORDERED batch of {} rows not sent - the relay is stopping; their leases lapse",
          orderedRows.size());
    }
    return new Batch(
        orderedRows.size(),
        concurrent.rows().size(),
        ordered.full(),
        concurrent.full(),
        concurrent.left());
  }

  // ---------------------------------------------------------------- claim

  /** The ORDERED claim, its own short transaction on the relay thread; its failure fails it. */
  private Claimed claimOrdered() {
    failedInClaim.clear();
    long startedAt = System.nanoTime();
    Claimed claimed = tx.execute(status -> claimOrdered(clock.now(), properties.getBatchSize()));
    return committed(claimed, startedAt);
  }

  /**
   * The CONCURRENT claim, its own short transaction on the relay thread - only when the lane has
   * room, and never more rows than that. A failed claim stamped nothing and lets the ORDERED rows
   * go on.
   */
  private Claimed claimConcurrent() {
    int room = lane.room();
    if (room == 0) {
      return Claimed.NONE;
    }
    failedInClaim.clear();
    try {
      long startedAt = System.nanoTime();
      Claimed claimed =
          properties.getPriority().isEnabled() && claimByClass.getAsBoolean()
              ? tx.execute(status -> claimConcurrentByClass(clock.now(), room))
              : tx.execute(status -> claimConcurrent(clock.now(), room));
      return committed(claimed, startedAt);
    } catch (RuntimeException ex) {
      log.error("Outbox CONCURRENT claim failed; the sweep will retry", ex);
      return Claimed.NONE;
    }
  }

  /**
   * Claims up to {@code limit} ORDERED rows. While a transport is paused here (1.11.0) it reads up
   * to {@link #SKIP_WINDOW} times as many, leases at most {@code limit} of those this pod takes
   * ({@link #takes}) and leaves the rest - and comes back full only when it leased {@code limit}
   * rows, so a pass of skipped rows never makes the relay claim again at once.
   */
  private Claimed claimOrdered(OffsetDateTime now, int limit) {
    boolean skipping = anyPaused();
    List<OutboxEvent> rows = repository.claimOrdered(now, skipping ? limit * SKIP_WINDOW : limit);
    List<Leased> leased = new ArrayList<>();
    leaseTaken(rows, limit, Lane.ORDERED, now, leased, new HashMap<>());
    stampAll(leased);
    return new Claimed(leased, skipping ? leased.size() >= limit : rows.size() >= limit);
  }

  /**
   * Claims up to {@code limit} CONCURRENT rows: keys round-robin from the cursor (then wrapping
   * round to the cursor), rows without a key in {@code id} order. The cursor moves to the last
   * key claimed, so every key gets its turn whatever the others' backlogs.
   *
   * <p>A first pass that comes back short wraps round only when the keys above the cursor RAN
   * OUT. It also comes back short when another pod's claim holds some of its heads locked ({@code
   * SKIP LOCKED}); a wrap then would move the cursor back to the first keys, and every key above -
   * due all along - would lose its turn for a whole cycle (OUTBOX-D3-FAIRNESS-INVESTIGATION-1: on
   * a slow host a contiguous block of rows waited minutes). So a short pass reads the heads it
   * would have found; with as many as it asked for, it does not wrap and the cursor moves on to
   * the last of them - past the locked ones too: the other pod is claiming them, and a head held
   * locked for longer (a consumer's transaction) never stops the cursor.
   *
   * <p>While this pod leaves rows - a transport is paused here (1.11.0) or a receiver limited
   * (1.13.0) - it claims by {@link #claimConcurrentPastSkipped} instead.
   */
  private Claimed claimConcurrent(OffsetDateTime now, int room) {
    if (anyLimited() || anyPaused()) {
      return claimConcurrentPastSkipped(now, room);
    }
    idCursor = 0;
    unkeyedNext = false;
    List<OutboxEvent> rows = new ArrayList<>(repository.claimConcurrent(now, keyCursor, room));
    String lastKey = wrapWhenTheKeysRanOut(rows, now, room);
    List<Leased> leased = new ArrayList<>();
    leaseTaken(claimableHere(rows, now), room, Lane.CONCURRENT, now, leased, new HashMap<>());
    List<List<Leased>> runs = keyRuns(leased, room - leased.size(), now);
    List<Leased> all = runs.stream().flatMap(List::stream).toList();
    stampAll(all);
    if (lastKey != null) {
      keyCursor = lastKey;
    }
    return new Claimed(all, rows.size() >= room, runs, List.of());
  }

  /**
   * After a first pass over the keys above the cursor: a short one is completed by the wrap pass -
   * its rows added to {@code rows} - only when the keys RAN OUT.
   *
   * @return the last key the claim walked to, the cursor's next place; null when it found none
   */
  private String wrapWhenTheKeysRanOut(List<OutboxEvent> rows, OffsetDateTime now, int limit) {
    String lastKey = lastKey(rows);
    if (rows.size() >= limit || keyCursor.isEmpty()) {
      return lastKey;
    }
    List<String> walked = repository.concurrentHeadKeys(now, keyCursor, limit);
    if (walked.size() >= limit) {
      return walked.stream().max(Comparator.naturalOrder()).orElseThrow();
    }
    List<OutboxEvent> wrapped = repository.claimConcurrentWrap(now, keyCursor, limit - rows.size());
    rows.addAll(wrapped);
    String wrappedLast = lastKey(wrapped);
    return wrappedLast != null ? wrappedLast : lastKey;
  }

  /** The rows this pod may lease: their keys are its own, and it does not hold them queued. */
  private List<OutboxEvent> claimableHere(List<OutboxEvent> rows, OffsetDateTime now) {
    return acrossPods(rows, now).stream()
        // still queued here, its lease lapsed: it keeps its place, never a second one
        .filter(row -> !queuedHere.containsKey(row.getId()))
        .toList();
  }

  /**
   * The CONCURRENT claim while this pod LEAVES rows (1.13.0): a transport is paused here ({@link
   * #takes}) or a receiver limited ({@link OutboxSlowReceivers}). It reads up to {@link
   * #SKIP_WINDOW} times the room of keyed heads, on from the key cursor, and as many rows without
   * a key, on from an id cursor of their own ({@link OutboxSkippingClaimSql}) - half of {@link
   * #SKIP_ROWS_MAX} of each at most, or the room when that is larger - goes through the two in
   * turns, a turn ending with a row taken ({@link OutboxTwoKinds}), and leases at most the room.
   * Each cursor moves past the rows gone through, taken or left, and the rows after them keep their
   * turn: a backlog that is left, with keys or without, hides another row for as many claims as it
   * holds windows, never for good. Full only when it filled the room, so rows left alone never
   * make a nudged pass claim again at once; the sweep's reads on past them ({@link OutboxRelay}).
   */
  private Claimed claimConcurrentPastSkipped(OffsetDateTime now, int room) {
    int window = skipWindow(room, SKIP_ROWS_MAX / 2);
    List<OutboxEvent> keyed =
        new ArrayList<>(repository.claimKeyedPastSkipped(now, keyCursor, window));
    String lastKey = wrapWhenTheKeysRanOut(keyed, now, window);
    String from = keyCursor;
    keyed.sort( // in the order the keys were walked: above the cursor, then round to it
        Comparator.comparing(
                (OutboxEvent row) ->
                    OutboxPriorityTurns.compare(row.getOrderingKey(), from) > 0 ? 0 : 1)
            .thenComparing(OutboxEvent::getOrderingKey, OutboxPriorityTurns::compare));
    List<OutboxEvent> unkeyed =
        new ArrayList<>(
            repository.claimUnkeyedPastSkipped(now, idCursor, Long.MAX_VALUE, window));
    if (unkeyed.size() < window && idCursor > 0) {
      unkeyed.addAll(
          repository.claimUnkeyedPastSkipped(now, 0, idCursor, window - unkeyed.size()));
    }
    OutboxTwoKinds kinds =
        new OutboxTwoKinds(
            claimableHere(Stream.concat(keyed.stream(), unkeyed.stream()).toList(), now),
            unkeyedNext);
    List<Leased> leased = new ArrayList<>();
    leaseInTurns(kinds, room, now, leased, new HashMap<>());
    unkeyedNext = kinds.unkeyedNext();
    List<List<Leased>> runs = keyRuns(leased, room - leased.size(), now);
    List<Leased> all = runs.stream().flatMap(List::stream).toList();
    stampAll(all);
    if (kinds.left(false).isEmpty()) {
      keyCursor = lastKey != null ? lastKey : keyCursor;
    } else if (kinds.lastKeyed() != null) {
      keyCursor = kinds.lastKeyed().getOrderingKey();
    }
    if (kinds.left(true).isEmpty()) {
      idCursor = unkeyed.isEmpty() ? 0 : unkeyed.get(unkeyed.size() - 1).getId();
    } else if (kinds.lastUnkeyed() != null) {
      idCursor = kinds.lastUnkeyed().getId();
    }
    Set<Long> unseen =
        Stream.concat(kinds.left(false).stream(), kinds.left(true).stream())
            .map(OutboxEvent::getId)
            .collect(Collectors.toSet());
    return new Claimed(
        all,
        leased.size() >= room,
        runs,
        leftDue(Stream.concat(keyed.stream(), unkeyed.stream()), unseen, all));
  }

  /** Of the rows a claim read, those it went through and did not lease, by id. */
  private static List<Long> leftDue(
      Stream<OutboxEvent> read, Set<Long> unseen, List<Leased> leased) {
    Set<Long> taken = leased.stream().map(row -> row.event.getId()).collect(Collectors.toSet());
    return read.map(OutboxEvent::getId)
        .filter(id -> !unseen.contains(id) && !taken.contains(id))
        .toList();
  }

  /**
   * The rows of a window while this pod leaves rows: {@link #SKIP_WINDOW} times the room, {@code
   * most} at most - but never fewer than the room.
   */
  private static int skipWindow(int room, int most) {
    return Math.min(room * SKIP_WINDOW, Math.max(room, most));
  }

  /** Leases rows of the two kinds in turns, a turn ending with a row taken, up to {@code upTo}. */
  private void leaseInTurns(
      OutboxTwoKinds kinds,
      int upTo,
      OffsetDateTime now,
      List<Leased> leased,
      Map<String, Integer> slotsLeft) {
    // asked for a turn only while there is room: a full claim leaves the next turn as it is
    while (leased.size() < upTo && kinds.anyLeft()) {
      List<OutboxEvent> rows = kinds.turn();
      kinds.over(leaseTaken(rows, leased.size() + 1, Lane.CONCURRENT, now, leased, slotsLeft));
    }
  }

  /**
   * The CONCURRENT claim BY PRIORITY CLASS (1.13.0), run in place of {@link #claimConcurrent}
   * while {@code opentmf.outbox.priority.enabled} is true: ONE statement ({@link
   * OutboxPriorityClaimSql#CLAIM}) picks up to {@code room} rows over the three classes - the rows
   * the two lower classes are owed first ({@link OutboxPriorityTurns}), then the most urgent class
   * - each class round-robin over its own keys from its own cursor. Everything behind the pick is
   * {@link #claimConcurrent}'s, unchanged and blind to the class: the key locks and the re-check
   * across pods, the rows this pod still holds queued, the claim pause, the keys' runs, the stamp.
   * What is taken of a key is its first due row whatever its class, so a key's rows keep their
   * order; an urgent row brings the rows of its key before it along.
   *
   * <p>While this pod leaves rows (a transport paused, a receiver limited here) the claim reads a
   * window of {@link #SKIP_WINDOW} times the room - {@link #SKIP_ROWS_MAX} rows at most, or the
   * room when that is larger - a third of it kept for each class, and goes through it class by
   * class, the rows with a key and those without in turns ({@link OutboxTwoKinds}): first until
   * each lower class has the rows it is owed, counted in rows TAKEN, then the most urgent class
   * first. So the rows left of one class neither hide the others nor use up a share.
   *
   * <p>The rows are handed over most urgent class first. Full when it filled the room, or when a
   * class's walk stopped at its step bound with keys still ahead: the relay then claims again at
   * once.
   */
  private Claimed claimConcurrentByClass(OffsetDateTime now, int room) {
    if (turns == null) {
      turns = new OutboxPriorityTurns(properties.getPriority().getReservedShare());
    }
    boolean skipping = anyLimited() || anyPaused();
    int limit = skipping ? skipWindow(room, SKIP_ROWS_MAX) : room;
    turns.owe(room, skipping);
    OutboxPriorityTurns.Reached reached = new OutboxPriorityTurns.Reached();
    List<Pick> picks = pickByClass(now, limit, skipping, reached);
    Map<Long, Pick> byId = new HashMap<>();
    picks.forEach(pick -> byId.put(pick.row().getId(), pick));
    List<OutboxEvent> candidates = claimableHere(picks.stream().map(Pick::row).toList(), now);
    List<Leased> leased = new ArrayList<>();
    Set<Long> unseen = leaseByClass(candidates, byId, room, now, leased);
    // the hand-off queue is first in, first out: the most urgent class goes in first
    leased.sort(
        Comparator.comparing(
            (Leased row) -> byId.get(row.event.getId()),
            Comparator.comparing(Pick::walk).thenComparing(Pick::pos)));
    List<List<Leased>> runs = keyRuns(leased, room - leased.size(), now);
    List<Leased> all = runs.stream().flatMap(List::stream).toList();
    stampAll(all);
    turns.settle(
        picks,
        unseen,
        leased.stream().map(row -> row.event.getId()).collect(Collectors.toSet()),
        reached);
    boolean full = skipping ? leased.size() >= room : picks.size() >= limit;
    List<Long> left =
        skipping ? leftDue(picks.stream().map(Pick::row), unseen, all) : List.of();
    return new Claimed(all, full || turns.sweeping(), runs, left);
  }

  /** Runs the claim by class: the rows it picked and locked, and in {@code reached} how far. */
  private List<Pick> pickByClass(
      OffsetDateTime now, int limit, boolean skipping, OutboxPriorityTurns.Reached reached) {
    List<String> keys = new ArrayList<>();
    List<String> ids = new ArrayList<>();
    List<String> reserved = new ArrayList<>();
    for (int walk = OutboxPriorityTurns.HIGH; walk <= OutboxPriorityTurns.LOW; walk++) {
      keys.add(turns.cursor(walk));
      ids.add(String.valueOf(turns.idCursor(walk)));
      reserved.add(String.valueOf(turns.reserved(walk, limit)));
    }
    List<Pick> picks = new ArrayList<>();
    for (Object[] row :
        repository.claimByPriority(
            now,
            limit,
            keysLiteral(keys),
            "{" + String.join(",", ids) + "}",
            "{" + String.join(",", reserved) + "}",
            skipping)) {
      if (row[0] != null) {
        picks.add(
            new Pick((OutboxEvent) row[0], (Integer) row[1], (Long) row[2], (Integer) row[3]));
      }
      for (int walk = OutboxPriorityTurns.HIGH; walk <= OutboxPriorityTurns.LOW; walk++) {
        reached.until[walk] = (String) row[3 + walk];
        reached.key[walk] = (String) row[6 + walk];
        reached.id[walk] = (Long) row[9 + walk];
      }
    }
    picks.sort(Comparator.comparing(Pick::walk).thenComparing(Pick::pos));
    return picks;
  }

  /**
   * Leases the candidates of a claim by class, each class's in their order: the two lower classes
   * up to the rows they are owed, then the most urgent class first, until the room is filled.
   *
   * @return the ids of the candidates not gone through
   */
  private Set<Long> leaseByClass(
      List<OutboxEvent> candidates,
      Map<Long, Pick> byId,
      int room,
      OffsetDateTime now,
      List<Leased> leased) {
    Map<Integer, OutboxTwoKinds> classes = new HashMap<>();
    for (int walk = OutboxPriorityTurns.HIGH; walk <= OutboxPriorityTurns.LOW; walk++) {
      int own = walk;
      classes.put(
          walk,
          new OutboxTwoKinds(
              candidates.stream().filter(row -> byId.get(row.getId()).walk() == own).toList(),
              turns.unkeyedNext(walk)));
    }
    Map<String, Integer> slotsLeft = new HashMap<>();
    for (int turn = OutboxPriorityTurns.NORMAL;
        turn <= OutboxPriorityTurns.LOW + OutboxPriorityTurns.LOW;
        turn++) {
      boolean owed = turn <= OutboxPriorityTurns.LOW; // NORMAL, LOW; then HIGH, NORMAL, LOW
      int walk = owed ? turn : turn - OutboxPriorityTurns.LOW;
      int upTo = owed ? Math.min(room, leased.size() + turns.owed(walk)) : room;
      leaseInTurns(classes.get(walk), upTo, now, leased, slotsLeft);
    }
    classes.forEach((walk, kinds) -> turns.unkeyedNext(walk, kinds.unkeyedNext()));
    return classes.values().stream()
        .flatMap(kinds -> Stream.concat(kinds.left(false).stream(), kinds.left(true).stream()))
        .map(OutboxEvent::getId)
        .collect(Collectors.toSet());
  }

  /**
   * The runs of a claim (1.12.0, {@code concurrent.key-run} above 1): each keyed head with the due
   * rows of its key right behind it, at most {@code key-run - 1} per head and {@code budget} over
   * the claim - the room the heads left. A run takes rows in {@code id} order and ENDS at the first
   * row that is not due (backing off, held, leased), whose last send lapsed under way, that this
   * pod holds queued, whose publisher cannot be resolved or whose transport is paused here, or that
   * another transaction holds locked. A head whose own lapse is to be booked, or whose transport is
   * paused here (its probe), runs alone. The rows are leased like their heads.
   */
  private List<List<Leased>> keyRuns(List<Leased> heads, int budget, OffsetDateTime now) {
    int keyRun = properties.getConcurrent().getKeyRun();
    List<Leased> runnable =
        heads.stream()
            .filter(head -> head.event.getOrderingKey() != null && !head.lapsedSending)
            .filter(head -> !pausedHere(head.publisher, head.event))
            .filter(head -> !limitedHere(head.receiver))
            .toList();
    if (keyRun <= 1 || budget <= 0 || runnable.isEmpty()) {
      return heads.stream().map(List::of).toList();
    }
    Map<Long, List<OutboxEvent>> chosen = runTails(runnable, keyRun, budget, now);
    Set<Long> locked = lockRunTails(chosen, now);
    return leaseRuns(heads, chosen, locked, now);
  }

  /**
   * Per runnable head (by id), the due prefix of its key's rows right behind it: at most {@code
   * keyRun - 1} per head, at most {@code budget} over the claim, in the heads' order.
   */
  private Map<Long, List<OutboxEvent>> runTails(
      List<Leased> runnable, int keyRun, int budget, OffsetDateTime now) {
    Map<String, List<OutboxEvent>> behind = new LinkedHashMap<>();
    for (OutboxEvent row :
        repository.keyRunTails(
            idsLiteral(runnable.stream().map(head -> head.event).toList()), keyRun - 1)) {
      behind.computeIfAbsent(row.getOrderingKey(), key -> new ArrayList<>()).add(row);
    }
    Map<Long, List<OutboxEvent>> chosen = new LinkedHashMap<>();
    int left = budget;
    for (Leased head : runnable) {
      List<OutboxEvent> tail = new ArrayList<>();
      for (OutboxEvent row : behind.getOrDefault(head.event.getOrderingKey(), List.of())) {
        if (left == 0 || !dueBehind(row, now)) {
          break;
        }
        tail.add(row);
        left--;
      }
      if (!tail.isEmpty()) {
        chosen.put(head.event.getId(), tail);
      }
    }
    return chosen;
  }

  /** The chosen rows still due and leased by nobody, locked {@code FOR UPDATE SKIP LOCKED}. */
  private Set<Long> lockRunTails(Map<Long, List<OutboxEvent>> chosen, OffsetDateTime now) {
    return chosen.isEmpty()
        ? Set.of()
        : new HashSet<>(
            repository.lockKeyRunTails(
                now, idsLiteral(chosen.values().stream().flatMap(List::stream).toList())));
  }

  /**
   * Every head with its run: the chosen rows behind it in order, up to the first that is not
   * locked here, has no publisher or whose transport is paused here; each leased like its head.
   */
  private List<List<Leased>> leaseRuns(
      List<Leased> heads,
      Map<Long, List<OutboxEvent>> chosen,
      Set<Long> locked,
      OffsetDateTime now) {
    List<List<Leased>> runs = new ArrayList<>();
    for (Leased head : heads) {
      List<Leased> run = new ArrayList<>();
      run.add(head);
      for (OutboxEvent row : chosen.getOrDefault(head.event.getId(), List.of())) {
        Leased behind = locked.contains(row.getId()) ? leaseBehind(row, now) : null;
        if (behind == null) {
          break;
        }
        run.add(behind);
      }
      runs.add(List.copyOf(run));
    }
    return runs;
  }

  /**
   * A locked row behind its key's head, leased like it - or null, and the run ends before it: it
   * has no publisher, its transport is paused here, or its receiver is limited here.
   */
  private Leased leaseBehind(OutboxEvent row, OffsetDateTime now) {
    OutboxPublisher publisher = route(row);
    if (publisher == null || pausedHere(publisher, row)) {
      return null;
    }
    String receiver = receiverOf(publisher, row);
    return limitedHere(receiver) ? null : lease(row, publisher, Lane.CONCURRENT, now, receiver);
  }

  /** A row behind its key's head that a run may take: due, unleased, never sent under way. */
  private boolean dueBehind(OutboxEvent row, OffsetDateTime now) {
    return (row.getReleaseAt() == null || !row.getReleaseAt().isAfter(now))
        && !row.getNextAttemptOn().isAfter(now)
        && (row.getClaimedUntil() == null || !row.getClaimedUntil().isAfter(now))
        && !(row.getClaimedUntil() != null && row.getSendingSince() != null)
        && !queuedHere.containsKey(row.getId());
  }

  /** Whether the row's transport is paused on this pod (1.11.0): no run rides a paused one. */
  private boolean pausedHere(OutboxPublisher publisher, OutboxEvent row) {
    String transport = publisher.transport(row);
    OutboxClaimPause pause = transport == null ? null : pauses.get(transport);
    return pause != null && pause.paused();
  }

  /**
   * Leases, in order, the candidates this pod takes ({@link #takes}) until {@code room} rows are
   * leased; returns how many candidates it went through - all of them unless the room filled. A
   * CONCURRENT row whose receiver is limited here (1.13.0) is taken only into a slot the receiver
   * may still hold ({@link #slotsFor}); a row over that is left like a paused transport's: not
   * leased, not attempted, due as before. The slot is asked for first: a row the limit leaves never
   * uses up a paused transport's probe.
   *
   * @param slotsLeft this claim's count per limited receiver, one map for the whole claim
   */
  private int leaseTaken(
      List<OutboxEvent> candidates,
      int room,
      Lane rowLane,
      OffsetDateTime now,
      List<Leased> leased,
      Map<String, Integer> slotsLeft) {
    int seen = 0;
    while (seen < candidates.size() && leased.size() < room) {
      OutboxEvent row = candidates.get(seen++);
      OutboxPublisher publisher = route(row);
      String receiver =
          publisher != null && rowLane == Lane.CONCURRENT ? receiverOf(publisher, row) : null;
      if (publisher != null && slotsFor(receiver, slotsLeft) > 0 && takes(row, publisher, now)) {
        leased.add(lease(row, publisher, rowLane, now, receiver));
        if (receiver != null) {
          slotsLeft.computeIfPresent(receiver, (name, left) -> left - 1);
        }
      }
    }
    return seen;
  }

  /**
   * Whether a receiver is limited on this pod: the claims then read their skip window. A limited
   * receiver that holds no row here and that nothing was sent to for long is first let go.
   */
  private boolean anyLimited() {
    OutboxSlowReceivers receivers = slowReceivers();
    receivers.endTheSilent(
        name -> heldHere.stream().anyMatch(row -> name.equals(row.receiver)));
    return receivers.anyLimited();
  }

  /** This pod's slow-receiver limit, made on the first call. */
  private OutboxSlowReceivers slowReceivers() {
    OutboxSlowReceivers known = slowReceivers.get();
    if (known != null) {
      return known;
    }
    OutboxProperties.SlowReceiver settings = properties.getConcurrent().getSlowReceiver();
    return slowReceivers.updateAndGet(
        made ->
            made != null
                ? made
                : new OutboxSlowReceivers(
                    settings.getAfterFailures(),
                    settings.getSlowerThan(),
                    properties.getConcurrent().getMaxInFlight(),
                    System::nanoTime,
                    metrics));
  }

  /**
   * The receiver a publisher names for a CONCURRENT row - null when it names none, when the limit
   * is switched off, or when its {@code receiver} throws: the row is then never limited, and the
   * claim goes on.
   */
  private String receiverOf(OutboxPublisher publisher, OutboxEvent row) {
    if (!slowReceivers().enabled()) {
      return null;
    }
    try {
      return publisher.receiver(row);
    } catch (Exception | LinkageError | AssertionError | StackOverflowError ex) {
      if (receiverThrew.add(publisher.getClass().getName())) {
        log.warn(
            "Outbox publisher {} threw from receiver(); its rows are not limited by receiver"
                + " (told once)",
            publisher.getClass().getName(),
            ex);
      }
      return null;
    }
  }

  /**
   * How many more rows of the receiver this claim may lease: no bound unless the receiver is
   * limited; a limited one's slots less the rows this pod already holds for it ({@link #heldHere})
   * and the rows this claim took.
   *
   * @param slotsLeft this claim's count per limited receiver, started at its first row
   */
  private int slotsFor(String receiver, Map<String, Integer> slotsLeft) {
    int allowed = slowReceivers().allowed(receiver);
    if (allowed == OutboxSlowReceivers.ALL) {
      return allowed;
    }
    return slotsLeft.computeIfAbsent(
        receiver,
        name -> allowed - (int) heldHere.stream().filter(row -> name.equals(row.receiver)).count());
  }

  /** Whether the receiver is limited on this pod now: its row runs alone, and rides no run. */
  private boolean limitedHere(String receiver) {
    return slowReceivers().allowed(receiver) != OutboxSlowReceivers.ALL;
  }

  /** Whether a transport is paused on this pod: the claims then read their skip window. */
  private boolean anyPaused() {
    for (OutboxClaimPause pause : pauses.values()) {
      if (pause.paused()) {
        return true;
      }
    }
    return false;
  }

  /**
   * Whether this pod takes a claimed row: not while the row's transport is paused here - unless
   * as the probe, once its time has come (a row that never failed: a failed one would pay this
   * pod's failure again at every probe), or when the row is UNATTENDED: due for longer than
   * {@code claim-pause.max} and still not taken, so no pod is sending the transport's rows (it is
   * down for all of them). A row not taken is not leased, not attempted, not backed off: it stays
   * due for the other pods, and for this one's next pass. An unattended row is taken as before
   * 1.11.0 - its attempt fails and its backoff moves it out of the way, so a paused transport's
   * backlog never hides the rows behind it for longer than {@code claim-pause.max}.
   */
  private boolean takes(OutboxEvent row, OutboxPublisher publisher, OffsetDateTime now) {
    String transport = publisher.transport(row);
    OutboxClaimPause pause = transport == null ? null : pauses.get(transport);
    if (pause == null || !pause.paused()) {
      return true;
    }
    OffsetDateTime dueSince = row.getNextAttemptOn();
    if (row.getReleaseAt() != null && (dueSince == null || row.getReleaseAt().isAfter(dueSince))) {
      dueSince = row.getReleaseAt();
    }
    if (dueSince != null && dueSince.isBefore(now.minus(properties.getClaimPause().getMax()))) {
      return true; // unattended: no pod sends the transport's rows
    }
    // a probe is a FRESH row: one that already failed would pay this pod's failure again and
    // again - its attempt budget is not this pod's to burn while another pod may send it
    return row.getAttempts() == 0 && pause.mayTake();
  }

  /**
   * The cross-pod guard of the keyed candidates (PostgreSQL advisory locks, by ruling): ONE
   * statement TRIES the transaction-scoped lock of every candidate key - a key another pod is
   * claiming right now is skipped this pass, never waited for - and ONE re-checks the locked
   * candidates in a NEW snapshot, which sees every lease committed before a lock was released.
   * Unkeyed candidates pass as they are. Rows of one key are thus never in flight together, within
   * a pod and across pods.
   */
  private List<OutboxEvent> acrossPods(List<OutboxEvent> candidates, OffsetDateTime now) {
    List<String> keys =
        candidates.stream()
            .map(OutboxEvent::getOrderingKey)
            .filter(Objects::nonNull)
            .distinct()
            .toList();
    if (keys.isEmpty()) {
      return candidates;
    }
    Set<String> locked =
        new HashSet<>(repository.tryLockKeys(OutboxClaimSql.KEY_LOCK_NAMESPACE, keysLiteral(keys)));
    List<OutboxEvent> keyed =
        candidates.stream()
            .filter(row -> row.getOrderingKey() != null && locked.contains(row.getOrderingKey()))
            .toList();
    Set<Long> stillHeads =
        keyed.isEmpty()
            ? Set.of()
            : new HashSet<>(repository.recheckKeyedHeads(now, idsLiteral(keyed)));
    return candidates.stream()
        .filter(row -> row.getOrderingKey() == null || stillHeads.contains(row.getId()))
        .toList();
  }

  /**
   * Writes the leases of one claim: ONE statement per distinct lease end - a claim's rows share
   * one unless their publishers declare different leases - never one per row. The rows are locked
   * by the claim; the entities are left untouched here (no per-row flush) and mirror the stamp
   * once the claim has committed.
   */
  private void stampAll(List<Leased> leased) {
    Map<OffsetDateTime, List<OutboxEvent>> byStamp = new LinkedHashMap<>();
    for (Leased row : leased) {
      byStamp.computeIfAbsent(row.stamp, stamp -> new ArrayList<>()).add(row.event);
    }
    byStamp.forEach((stamp, rows) -> repository.stampLeases(stamp, idsLiteral(rows)));
  }

  private static String idsLiteral(List<OutboxEvent> rows) {
    return rows.stream()
        .map(row -> String.valueOf(row.getId()))
        .collect(Collectors.joining(",", "{", "}"));
  }

  /**
   * The keys as a PostgreSQL array literal: every element double-quoted, its backslashes and
   * double quotes backslash-escaped - so any key (commas, braces, quotes, spaces) is one element.
   */
  static String keysLiteral(List<String> keys) {
    return keys.stream()
        .map(key -> '"' + key.replace("\\", "\\\\").replace("\"", "\\\"") + '"')
        .collect(Collectors.joining(",", "{", "}"));
  }

  /**
   * The highest key claimed - in Java {@link String} order, which is the database's key order
   * because {@code ordering_key} is {@code collate "C"} (byte order; the two differ only for
   * supplementary characters, a fairness skew at worst - every key is still reached).
   */
  private static String lastKey(List<OutboxEvent> rows) {
    return rows.stream()
        .map(OutboxEvent::getOrderingKey)
        .filter(Objects::nonNull)
        .max(Comparator.naturalOrder())
        .orElse(null);
  }

  /** The row's publisher - or null after booking the routing failure by the LIBRARY policy. */
  @SuppressWarnings("java:S1181") // an Error is a failed attempt; nothing leaves the thread (F-4)
  private OutboxPublisher route(OutboxEvent row) {
    try {
      return router.resolve(row);
    } catch (Throwable ex) { // a router or a publisher's supports() may throw anything
      failedInClaim.add(counting(row, registerFailure(row, null, asFailure(ex))));
      return null;
    }
  }

  /**
   * Leases one claimed row. Read BEFORE the stamp is written: a row whose previous lease lapsed
   * while its send was under way - its pod died mid-send, or the send outran its bound - carries
   * that lease still, and {@code sending_since}; this claim then books the lapse as a failed
   * attempt instead of sending (see {@link #relayConcurrent}).
   */
  private Leased lease(
      OutboxEvent row,
      OutboxPublisher publisher,
      Lane rowLane,
      OffsetDateTime now,
      String receiver) {
    boolean lapsedSending = row.getClaimedUntil() != null && row.getSendingSince() != null;
    Leased leased =
        new Leased(row, publisher, now, leaseEnd(row, publisher, rowLane, now), lapsedSending);
    leased.receiver = receiver;
    return leased;
  }

  /** {@code now + lease}, truncated to the column's microsecond precision so the guard matches. */
  private OffsetDateTime leaseEnd(
      OutboxEvent row, OutboxPublisher publisher, Lane rowLane, OffsetDateTime now) {
    Duration lease = publisher.lease(row);
    if (lease == null) {
      lease =
          rowLane == Lane.CONCURRENT ? properties.getLease() : properties.getOrdered().getLease();
    }
    return now.plus(lease).truncatedTo(ChronoUnit.MICROS);
  }

  // ---------------------------------------------------------------- lanes

  /**
   * One CONCURRENT row, on a lane worker: renewed first if it waited long in the hand-off queue,
   * then sent and booked.
   */
  @SuppressWarnings("java:S1181") // an Error is a failed attempt; nothing leaves the thread (F-4)
  private void relayConcurrent(Leased row) {
    queuedRuns.remove(row.event.getId());
    queuedHere.remove(row.event.getId()); // it leaves the queue: from here on a claim may see it
    try {
      if (closed) {
        return; // the relay is stopping: not sent; its lease lapses
      }
      round(row, () -> relayConcurrentRound(row));
    } catch (Throwable ex) { // nothing leaves a lane worker
      log.error(
          "Outbox row {} to {} - renewal or booking failed; the row is redelivered once its"
              + " lease lapses",
          row.event.getId(),
          row.event.getDestination(),
          ex);
    } finally {
      heldHere.remove(row); // its receiver's slot is free again
    }
  }

  /**
   * Gives back the rows this pod holds queued while NO slot of its lane is live (1.9.0): each slot
   * busy with a send older than a second, they would only wait behind them - claimed in the second
   * before the slots turned slow. Their leases are released in ONE guarded statement, due at once,
   * for any pod with a free slot (this one included, once a slot frees). Runs on the heartbeat's
   * tick; a failed release leaves the leases to lapse - the rows were never sent, so it costs them
   * nothing.
   */
  void giveBackStranded() {
    List<Leased> rows =
        lane.evictStranded().stream()
            .map(queuedRuns::remove)
            .filter(Objects::nonNull)
            .flatMap(List::stream)
            .filter(row -> queuedHere.remove(row.event.getId()) != null)
            .toList();
    rows.forEach(heldHere::remove);
    if (rows.isEmpty()) {
      return;
    }
    try {
      Integer released =
          laneTx.execute(
              status ->
                  repository.releaseLeases(
                      OutboxSqlArrays.ids(rows.stream().map(r -> r.event.getId()).toList()),
                      OutboxSqlArrays.instants(rows.stream().map(r -> r.stamp).toList()),
                      clock.now()));
      log.info(
          "Outbox gave {} queued rows back ({} released) - every slot is busy with a send older"
              + " than {}; any pod with a free slot takes them",
          rows.size(),
          released,
          OutboxConcurrentLane.HORIZON);
    } catch (RuntimeException ex) {
      log.warn(
          "Outbox could not give {} queued rows back - their leases lapse, unsent: {}",
          rows.size(),
          ex.toString());
    }
  }

  /** Whether a queued row has waited a tenth of its lease or longer since it was leased. */
  private boolean waitedLong(Leased row) {
    return Duration.between(row.leasedAt, clock.now()).compareTo(row.leaseLength.dividedBy(10))
        >= 0;
  }

  /**
   * The attempt a lapsed lease stands for: the previous holder's send was under way when its
   * lease ran out - it may have been delivered (the idempotency key dedups), it was never booked.
   */
  private static Attempt lapsed(Leased row) {
    return new Attempt(
        null,
        new OutboxLeaseLapsedException(
            "the lease of the send before this claim lapsed unbooked (the send was under way:"
                + " its pod died, or it outran its bound) - counted as a failed attempt; row "
                + row.event.getId()));
  }

  /**
   * Renews a queued row's lease in its own short transaction, as the ORDERED lane renews the next
   * row: guarded on the stamp; a row lost meanwhile is not sent, a cancelled one is released
   * unsent.
   *
   * @return whether the row is still this holder's to send
   */
  private boolean renewQueued(Leased row) {
    commit(
        laneTx,
        () -> {
          List<Runnable> afterCommit = new ArrayList<>();
          renew(row, Lane.CONCURRENT, afterCommit);
          return () -> afterCommit.forEach(Runnable::run);
        },
        () -> NOTHING);
    return !row.lost;
  }

  /**
   * One CONCURRENT row's round: its lapse booked, or its renewal if it waited, send and booking.
   */
  private void relayConcurrentRound(Leased row) {
    if (row.lapsedSending) {
      book(laneTx, row, lapsed(row), () -> NOTHING); // counted, not sent: backoff first
      return;
    }
    if (waitedLong(row) && !renewQueued(row)) {
      return; // taken by another holder meanwhile, or cancelled and released unsent
    }
    book(laneTx, row, sent(row), () -> NOTHING);
  }

  /** A key's run ({@link #relayRun}); whatever its end, its rows hold no receiver's slot after. */
  private void relayHeldRun(List<Leased> run) {
    try {
      relayRun(run);
    } finally {
      run.forEach(heldHere::remove);
    }
  }

  /**
   * A KEY'S RUN on one lane worker (1.12.0): its rows in {@code id} order, each sent once the one
   * before is booked RELAYED - in the booking's own transaction the next row's lease is renewed,
   * as the ORDERED lane renews its next row, so the key never stands without a live lease between
   * two sends and every send starts with its full lease. The run ENDS at a row that is not sent
   * (its lapse booked, lost to another holder, cancelled meanwhile) or whose send failed: the rows
   * after it are released in the same transaction, due at once - the next claim takes them as
   * today's rule says (a failed row backs off, and the rows behind it may pass it). Each row is
   * booked on its own: a crash mid-run redelivers only the row whose booking it interrupted.
   */
  @SuppressWarnings("java:S1181") // an Error is a failed attempt; nothing leaves the thread (F-4)
  private void relayRun(List<Leased> run) {
    queuedRuns.remove(run.get(0).event.getId());
    run.forEach(row -> queuedHere.remove(row.event.getId())); // from here on a claim may see them
    for (int i = 0; i < run.size() && !closed; i++) {
      Leased row = run.get(i);
      if (row.cancelledUnsent) {
        continue; // released unsent at the renewal before; the row after it was renewed instead
      }
      if (i > 0) {
        lane.nextRow(); // the slot starts a send of its own: live again for the horizon
      }
      try {
        int index = i;
        boolean[] goOn = {false};
        round(row, () -> goOn[0] = relayRunRow(run, index));
        if (!goOn[0]) {
          return;
        }
      } catch (Throwable ex) { // nothing leaves a lane worker
        log.error(
            "Outbox row {} to {} - renewal or booking failed; it and the {} rows of its key's run"
                + " behind it are redelivered once their leases lapse",
            row.event.getId(),
            row.event.getDestination(),
            run.size() - i - 1,
            ex);
        return;
      }
    }
  }

  /**
   * Row {@code index} of a run: its lapse booked, or (the head) its renewal if it waited, its send
   * and its booking - with the next row's renewal when it was relayed, with the release of the rest
   * when it was not.
   *
   * @return whether the run goes on with a renewed next row
   */
  private boolean relayRunRow(List<Leased> run, int index) {
    Leased row = run.get(index);
    if (row.lapsedSending) {
      book(laneTx, row, lapsed(row), () -> releaseRest(run, index));
      return false;
    }
    if (index == 0 && waitedLong(row) && !renewQueued(row)) {
      commit(laneTx, () -> NOTHING, () -> releaseRest(run, index));
      return false;
    }
    if (row.lost) {
      return false; // lost when the row before was booked: the rest was released with it
    }
    boolean[] renewed = {false};
    book(
        laneTx,
        row,
        sent(row),
        () -> row.unbooked ? releaseRest(run, index) : renewNextInRun(run, index, renewed),
        () -> releaseRest(run, index));
    return renewed[0];
  }

  /**
   * Inside the RELAYED booking of run row {@code index}: renews the next row still held (a row
   * cancelled meanwhile is released unsent and skipped, as on the ORDERED lane); a row lost to
   * another holder ends the run, and the rows after it are released.
   */
  private Runnable renewNextInRun(List<Leased> run, int index, boolean[] renewed) {
    List<Runnable> afterCommit = new ArrayList<>();
    for (int j = index + 1; j < run.size(); j++) {
      Leased next = run.get(j);
      if (renew(next, Lane.CONCURRENT, afterCommit)) {
        afterCommit.add(() -> renewed[0] = true);
        return () -> afterCommit.forEach(Runnable::run);
      }
      if (!next.cancelledUnsent) {
        afterCommit.add(releaseRest(run, j));
        break;
      }
    }
    return () -> afterCommit.forEach(Runnable::run);
  }

  /**
   * Releases the run's rows after {@code index} that are still this holder's - each guarded on its
   * stamp, due at once - in the transaction it is called in; they are not sent by this run.
   */
  private Runnable releaseRest(List<Leased> run, int index) {
    List<Leased> rest = run.subList(index + 1, run.size()).stream().filter(r -> !r.lost).toList();
    if (rest.isEmpty()) {
      return NOTHING;
    }
    int released =
        repository.releaseLeases(
            OutboxSqlArrays.ids(rest.stream().map(r -> r.event.getId()).toList()),
            OutboxSqlArrays.instants(rest.stream().map(r -> r.stamp).toList()),
            clock.now());
    return () -> {
      rest.forEach(r -> r.lost = true);
      log.debug(
          "Outbox run of key {} ends at row {} - {} rows behind it released ({} still held)",
          run.get(index).event.getOrderingKey(),
          run.get(index).event.getId(),
          rest.size(),
          released);
    };
  }

  /** Runs a row's round inside its relay span (when the row stored a {@code traceparent}). */
  private void round(Leased row, Runnable round) {
    relayObservation.round(row.event, row.publisher.transport(row.event), row.claimNanos, round);
  }

  @SuppressWarnings("java:S1181") // an Error is a failed attempt; nothing leaves the thread (F-4)
  private void relayOrdered(List<Leased> ordered) {
    for (int i = 0; i < ordered.size(); i++) {
      Leased row = ordered.get(i);
      if (closed) {
        return; // the relay is stopping: the rest of the batch waits for its leases to lapse
      }
      if (row.lost) {
        continue;
      }
      int index = i;
      try {
        round(
            row,
            () -> {
              Attempt attempt = row.lapsedSending ? lapsed(row) : sent(row);
              book(tx, row, attempt, () -> renewNext(ordered, index));
            });
      } catch (Throwable ex) { // nothing leaves the ORDERED lane's thread
        log.error(
            "Outbox row {} to {} - booking failed; it and the rest of the batch are redelivered"
                + " once their leases lapse",
            row.event.getId(),
            row.event.getDestination(),
            ex);
        return;
      }
    }
  }

  /**
   * Inside the booking transaction of ORDERED row {@code index}: renews the lease of the next
   * row still held, right before its send. A row whose lease lapsed and was taken is lost; a row
   * cancelled meanwhile is released unsent. The in-memory stamp moves only after the commit.
   */
  private Runnable renewNext(List<Leased> ordered, int index) {
    List<Runnable> afterCommit = new ArrayList<>();
    boolean renewed = false;
    for (int j = index + 1; j < ordered.size() && !renewed; j++) {
      Leased next = ordered.get(j);
      renewed = !next.lost && renew(next, Lane.ORDERED, afterCommit);
    }
    return () -> afterCommit.forEach(Runnable::run);
  }

  /** Renews one row's lease; {@code false} when the row is lost or cancelled (released). */
  private boolean renew(Leased next, Lane rowLane, List<Runnable> afterCommit) {
    Optional<OutboxEvent> held = repository.lockLeased(next.event.getId(), next.stamp);
    if (held.isEmpty()) {
      afterCommit.add(() -> next.lost = true);
      return false;
    }
    OutboxEvent row = held.get();
    if (row.getCancelledOn() != null) {
      row.setClaimedUntil(null);
      row.setSendingSince(null);
      next.cancelledUnsent = true;
      afterCommit.add(() -> next.lost = true);
      log.info("Outbox row {} cancelled before its send - released unsent", row.getId());
      return false;
    }
    if (next.lapsedSending) {
      return true; // its lapse is booked first, nothing sent: the lease it has covers that
    }
    OffsetDateTime now = clock.now();
    OffsetDateTime renewed = leaseEnd(row, next.publisher, rowLane, now);
    row.setClaimedUntil(renewed);
    row.setNextAttemptOn(renewed);
    row.setSendingSince(now); // renewed for the send that starts right after this commit
    afterCommit.add(
        () -> {
          next.leasedAt = now;
          next.stamp = renewed;
          next.marked = true;
        });
    return true;
  }

  /**
   * One send, its verdict told to its transport's claim pause (1.11.0) when the publisher names
   * one: a success resumes it; a failure with the transport out of reach ({@link
   * OutboxPublisher#transportDown}) counts towards a pause, and so does a send the heartbeat
   * interrupted at its bound (1.12.0) - whatever the publisher makes of the interrupt, the
   * transport did not answer in time; a {@link TerminalOutboxException} (the receiver answered)
   * and a refused row neither. An interrupt the heartbeat did not make (a shutdown) counts
   * nothing.
   */
  private Attempt sent(Leased row) {
    long startedAt = System.nanoTime();
    Attempt attempt = send(row);
    if (row.receiver != null) {
      // the slow-receiver limit (1.13.0): a success, or how long the failed send held its slot
      if (attempt.failure() == null) {
        slowReceivers().succeeded(row.receiver);
      } else {
        slowReceivers().failed(row.receiver, System.nanoTime() - startedAt, attempt.failure());
      }
    }
    if (attempt.failure() != null) {
      relayObservation.sendFailed(row.event, attempt.failure());
    }
    String transport = row.publisher.transport(row.event);
    if (transport == null) {
      return attempt;
    }
    OutboxClaimPause pause = pauses.computeIfAbsent(transport, this::newPause);
    RuntimeException failure = attempt.failure();
    if (failure == null) {
      pause.succeeded();
    } else if (!(failure instanceof TerminalOutboxException)
        && (row.interrupted || row.publisher.transportDown(row.event, failure))) {
      pause.failed(failure);
    }
    return attempt;
  }

  private OutboxClaimPause newPause(String transport) {
    return new OutboxClaimPause(
        transport,
        properties.getClaimPause().getAfterFailures(),
        properties.getBackoffBase(),
        properties.getClaimPause().getMax(),
        System::nanoTime,
        metrics);
  }

  /** One send, its lease kept by the heartbeat while it runs; whatever it throws is a failure. */
  @SuppressWarnings("java:S1181") // an Error is a failed attempt; nothing leaves the thread (F-4)
  private Attempt send(Leased row) {
    relayObservation.sendStarts(row.event, System.nanoTime() - row.claimCommittedAt);
    heartbeat.started(row);
    try {
      return new Attempt(row.publisher.deliver(row.event), null);
    } catch (Throwable ex) { // an Error is a failed attempt too (1.9.0)
      return new Attempt(null, asFailure(ex));
    } finally {
      heartbeat.finished(row);
    }
  }

  // ---------------------------------------------------------------- booking

  /** The stopping relay's grace has run out: nothing more is sent or booked (1.12.0). */
  void close() {
    closed = true;
  }

  /**
   * A restarted relay's new run, every thread of the previous one ended: sends and bookings go on.
   * The rows the stop dropped from the hand-off queue are no longer held here - their leases lapse
   * and a claim takes them again, in this pod or another.
   */
  void open() {
    queuedRuns.clear();
    queuedHere.clear();
    heldHere.clear();
    // the sends the stop interrupted say nothing about their receivers: the limit starts over
    if (slowReceivers.getAndSet(null) != null) {
      metrics.receiversLimited(0);
    }
    closed = false;
  }

  /**
   * Books one attempt in its own short transaction; {@code alsoInTx} rides the same transaction
   * and returns what to apply once it committed. A refused RELAYED booking (a hook or listener
   * threw - its writes roll back with the stamp) is booked as an ordinary failure instead; a
   * failure booking refused too (the hook threw again) is booked once more WITHOUT the hook, so
   * the attempt counts and the row's budget ends it - never redelivered unbooked forever (1.9.0).
   */
  private void book(
      TransactionOperations via, Leased row, Attempt attempt, Supplier<Runnable> alsoInTx) {
    book(via, row, attempt, alsoInTx, alsoInTx);
  }

  /**
   * Books one attempt as {@link #book(TransactionOperations, Leased, Attempt, Supplier)} does, with
   * {@code ifRelayed} riding a RELAYED booking's transaction and {@code ifFailed} a failure's - a
   * key's run renews its next row after the one, releases the rest after the other (1.12.0).
   */
  @SuppressWarnings("java:S1181") // an Error is a failed attempt; nothing leaves the thread (F-4)
  private void book(
      TransactionOperations via,
      Leased row,
      Attempt attempt,
      Supplier<Runnable> ifRelayed,
      Supplier<Runnable> ifFailed) {
    if (closed) {
      log.info(
          "Outbox row {} to {} - not booked: the relay is stopping; it is redelivered once its"
              + " lease lapses",
          row.event.getId(),
          row.event.getDestination());
      return;
    }
    RuntimeException failure = attempt.failure();
    if (failure == null) {
      try {
        commit(via, () -> bookRelayed(row, attempt.result()), ifRelayed);
        return;
      } catch (Throwable refused) {
        failure = asFailure(refused);
      }
    }
    RuntimeException failed = failure;
    try {
      commit(via, () -> bookFailure(row, failed, true), ifFailed);
    } catch (Throwable refusedAgain) {
      log.error(
          "Outbox row {} to {} - the failure booking was refused as well (its booking hook"
              + " threw); booked without the hook",
          row.event.getId(),
          row.event.getDestination(),
          refusedAgain);
      if (refusedAgain != failed) { // a hook may throw the very failure it was given
        failed.addSuppressed(refusedAgain);
      }
      commit(via, () -> bookFailure(row, failed, false), ifFailed);
    }
  }

  private static void commit(
      TransactionOperations via, Supplier<Runnable> booking, Supplier<Runnable> alsoInTx) {
    via.execute(status -> List.of(booking.get(), alsoInTx.get())).forEach(Runnable::run);
  }

  /**
   * The RELAYED booking: ONE guarded statement (1.6.0) clears the lease and stamps
   * {@code relayed_on} - {@code next_attempt_on} with it, no longer the lease end - and returns the
   * row it booked, managed, for the hook and the listeners; an empty result means the lease lapsed.
   */
  private Runnable bookRelayed(Leased leased, Object result) {
    Optional<OutboxEvent> held =
        repository.bookRelayed(leased.event.getId(), leased.stamp, clock.now());
    if (held.isEmpty()) {
      leased.unbooked = true;
      logLapsed(leased);
      return NOTHING;
    }
    OutboxEvent row = held.get();
    if (row.getCancelledOn() != null) {
      log.warn(
          "Outbox row {} to {} was cancelled after its lease lapsed mid-send and the send"
              + " succeeded - booked SENT-BUT-CANCELLED (both stamps)",
          row.getId(),
          row.getDestination());
    }
    // the booking hook, then the post-relay seam: both commit with relayed_on, or neither
    leased.publisher.onBooked(row, OutboxBooking.relayed(result));
    for (OutboxRelayedListener listener : relayedListeners) {
      listener.onRelayed(row);
    }
    String destination = row.getDestination();
    int tries = row.getAttempts() + 1;
    // an unpark sets the attempts back to zero and keeps the failure's text: that row was sent
    // before too, and what it waited is no measure of the relay
    boolean firstAttempt = tries == 1 && row.getLastError() == null;
    Duration waited = firstAttempt ? waited(row, leased.sendStartedAt) : null;
    Lane rowLane = row.getLane();
    OutboxPriority priority = row.getPriority();
    return () -> {
      metrics.recordRelayed(destination, tries);
      metrics.recordWait(rowLane, waited);
      if (rowLane == Lane.CONCURRENT) {
        // by priority class (1.13.0; nothing while the classes are off): this lane's rows only
        metrics.recordRelayedOfClass(priority, waited);
      }
    };
  }

  /** From the instant the row became deliverable - its hold's end, if later - to its send. */
  private static Duration waited(OutboxEvent row, Instant sendStartedAt) {
    OffsetDateTime since = row.getCreatedOn();
    if (row.getReleaseAt() != null && (since == null || row.getReleaseAt().isAfter(since))) {
      since = row.getReleaseAt();
    }
    return since == null || sendStartedAt == null
        ? null
        : Duration.between(since.toInstant(), sendStartedAt);
  }

  private Runnable bookFailure(Leased leased, RuntimeException ex, boolean withHook) {
    Optional<OutboxEvent> held = repository.lockLeased(leased.event.getId(), leased.stamp);
    if (held.isEmpty()) {
      logLapsed(leased);
      return NOTHING;
    }
    OutboxEvent row = held.get();
    row.setClaimedUntil(null);
    row.setSendingSince(null);
    OutboxBooking booking;
    if (row.getCancelledOn() != null) {
      bookAttempt(row, ex);
      row.setNextAttemptOn(clock.now()); // no longer the lease end; never claimed again anyway
      booking = OutboxBooking.failed(Outcome.CANCELLED, ex, null);
      log.info(
          "Outbox row {} - send failed after it was cancelled; it retires cancelled: {}",
          row.getId(),
          row.getLastError());
    } else {
      booking = registerFailure(row, leased.publisher, ex);
    }
    if (withHook) {
      leased.publisher.onBooked(row, booking);
    }
    return counting(row, booking);
  }

  /**
   * What the meters count of a booked failure, once its transaction has committed: the attempt, by
   * what became of the row (1.14.0), and a dropped row by its destination. An attempt that failed
   * after its row was cancelled counts nowhere: the row retires.
   */
  private Runnable counting(OutboxEvent row, OutboxBooking booking) {
    if (booking.outcome() == Outcome.CANCELLED) {
      return NOTHING;
    }
    Lane rowLane = row.getLane();
    if (booking.outcome() == Outcome.RETRY) {
      return () -> metrics.recordFailed(rowLane, FailedOutcome.RETRY);
    }
    if (booking.exhaustion() != ExhaustionOutcome.DROP) {
      return () -> metrics.recordFailed(rowLane, FailedOutcome.PARKED);
    }
    String destination = row.getDestination();
    return () -> {
      metrics.recordFailed(rowLane, FailedOutcome.DROPPED);
      metrics.recordDropped(destination);
    };
  }

  private static void logLapsed(Leased leased) {
    log.warn(
        "Outbox row {} to {} - the lease stamped {} lapsed before the booking; another holder"
            + " owns the row, nothing booked here (the receiver dedups on the idempotency key)."
            + " Is the publisher's lease shorter than its longest call?",
        leased.event.getId(),
        leased.event.getDestination(),
        leased.stamp);
  }

  private OutboxBooking registerFailure(
      OutboxEvent event, OutboxPublisher publisher, RuntimeException ex) {
    int attempts = bookAttempt(event, ex);
    if (ex instanceof TerminalOutboxException || attempts >= maxAttemptsFor(event, publisher)) {
      return OutboxBooking.failed(Outcome.EXHAUSTED, ex, exhaust(event, publisher));
    }
    event.setNextAttemptOn(clock.now().plus(backoffFor(event, publisher, attempts)));
    log.warn(
        "Outbox relay attempt {} failed for row {} to {}: {}",
        attempts,
        event.getId(),
        event.getDestination(),
        event.getLastError());
    return OutboxBooking.failed(Outcome.RETRY, ex, null);
  }

  private int bookAttempt(OutboxEvent event, RuntimeException ex) {
    int attempts = event.getAttempts() + 1;
    event.setAttempts(attempts);
    event.setLastError(truncate(textOf(event, ex)));
    return attempts;
  }

  /**
   * The stored text of a failure (1.12.0): the consumer's {@link OutboxFailureText} on a read-only
   * copy of the row's facts; the failure's type name alone when it gives no text or throws - a
   * throw is logged by its type only and never rolls the booking back.
   */
  private String textOf(OutboxEvent event, RuntimeException ex) {
    OutboxFailureText.Row row =
        new OutboxFailureText.Row(
            event.getId(),
            event.getAggregateType(),
            event.getAggregateId(),
            event.getEventType(),
            event.getDestination(),
            event.getAttempts());
    String text;
    try {
      text = failureText.describe(row, ex);
    } catch (RuntimeException hookFailure) {
      log.warn(
          "Outbox row {} - the OutboxFailureText bean threw {}; the row's last error is the"
              + " failure's type name alone",
          event.getId(),
          hookFailure.getClass().getName());
      text = null;
    }
    return text == null || text.isBlank() ? ex.getClass().getSimpleName() : text;
  }

  private ExhaustionOutcome exhaust(OutboxEvent event, OutboxPublisher publisher) {
    ExhaustionOutcome outcome =
        publisher == null ? ExhaustionOutcome.PARK : publisher.onExhausted(event);
    if (outcome == ExhaustionOutcome.DROP) {
      // given up: leaves the pending set as if relayed, forensics kept; NOT a delivery - no
      // listener fires, the relayed counter stays untouched
      event.setRelayedOn(clock.now());
      log.warn(
          "Outbox row {} to {} DROPPED after {} attempts by its publisher's policy: {}",
          event.getId(),
          event.getDestination(),
          event.getAttempts(),
          event.getLastError());
      return ExhaustionOutcome.DROP;
    }
    event.setParkedOn(clock.now());
    log.error(
        "Outbox row {} to {} PARKED after {} attempts - ops action required (unpark after the"
            + " root cause is fixed): {}",
        event.getId(),
        event.getDestination(),
        event.getAttempts(),
        event.getLastError());
    return ExhaustionOutcome.PARK;
  }

  private int maxAttemptsFor(OutboxEvent event, OutboxPublisher publisher) {
    int declared = publisher == null ? 0 : publisher.maxAttempts(event);
    return declared > 0 ? declared : properties.getMaxAttempts();
  }

  private Duration backoffFor(OutboxEvent event, OutboxPublisher publisher, int attempts) {
    Duration declared = publisher == null ? null : publisher.backoff(event, attempts);
    return declared != null ? declared : backoff.delayFor(attempts);
  }

  private static String truncate(String text) {
    return text.length() <= LAST_ERROR_MAX_LENGTH
        ? text
        : text.substring(0, LAST_ERROR_MAX_LENGTH);
  }
}
