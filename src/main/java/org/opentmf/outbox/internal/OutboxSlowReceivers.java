package org.opentmf.outbox.internal;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import lombok.extern.slf4j.Slf4j;

/**
 * The slow-receiver limit of one pod's CONCURRENT lane (1.13.0, {@code
 * opentmf.outbox.concurrent.slow-receiver.*}): which receivers ({@link
 * org.opentmf.outbox.OutboxPublisher#receiver}) may hold how many of the pod's send slots.
 *
 * <p>A send that fails only after holding its slot longer than {@code slower-than} is a SLOW
 * failure. A receiver whose sends failed slowly {@code after-failures} times in a row, with no
 * successful send between them, is LIMITED: its rows may hold ONE slot of this pod, queued or
 * sending - the one slot is its probe. Each successful send doubles what it may hold; once that
 * reaches the lane's slots the limit is gone. A slow failure meanwhile puts it back to one. A
 * receiver that refuses at once holds no slot: it is never limited, and while it is limited a fast
 * failure doubles what it may hold as a success does - else each of its attempts, one at a time,
 * would cost a claim with a whole skip window.
 * A limited receiver this pod holds no row for and has sent nothing to for {@link #SILENT} is
 * limited no more: with no row left for it, no success could ever end its limit.
 *
 * <p>In memory, per pod: every pod finds a slow receiver by its own sends. Thread-safe - the lane's
 * workers report the verdicts, the relay thread asks.
 */
@Slf4j
final class OutboxSlowReceivers {

  /** No limit: every slot. */
  static final int ALL = Integer.MAX_VALUE;

  /** A limited receiver with no row held and no send for this long is limited no more. */
  static final Duration SILENT = Duration.ofMinutes(15);

  /** How often the claims look for a silent limited receiver. */
  private static final Duration LOOK_EVERY = Duration.ofSeconds(10);

  /** Receivers not heard of for this long are forgotten, once the map has grown. */
  private static final Duration FORGET_AFTER = Duration.ofHours(1);

  private static final int FORGET_ABOVE = 1_000;

  private final int afterFailures;
  private final long slowerThanNanos;
  private final int slots;
  private final LongSupplier nanos;
  private final OutboxMetrics metrics;
  private final Map<String, State> states = new ConcurrentHashMap<>();
  private volatile int limited;
  private volatile long lookedAt;

  /** One receiver's account: every change and every read under its own lock. */
  private static final class State {
    private int slowFailuresInARow;

    /** The slots the receiver may hold while limited; 0 = not limited. */
    private int allowed;

    private long heardAt;

    synchronized int allowed() {
      return allowed == 0 ? ALL : allowed;
    }

    synchronized boolean limited() {
      return allowed > 0;
    }

    /** A success: the run starts over, a limit doubles its slots; true when the limit ended. */
    synchronized boolean succeeded(long now, int slots) {
      slowFailuresInARow = 0;
      return widened(now, slots);
    }

    /**
     * A failure that was not slow: it doubles a limit's slots too, and when that ends the limit the
     * run of slow failures starts over; not limited, nothing changes. True when the limit ended.
     */
    synchronized boolean failedFast(long now, int slots) {
      boolean ended = widened(now, slots);
      if (ended) {
        slowFailuresInARow = 0;
      }
      return ended;
    }

    /** Heard of; a limit doubles its slots, and is gone with all of them: then true. */
    private boolean widened(long now, int slots) {
      heardAt = now;
      if (allowed == 0) {
        return false;
      }
      int doubled = allowed * 2;
      allowed = doubled >= slots ? 0 : doubled;
      return allowed == 0;
    }

    /** A slow failure: the run's length when this one LIMITED the receiver, else 0. */
    synchronized int failedSlowly(long now, int afterFailures) {
      heardAt = now;
      slowFailuresInARow++;
      if (allowed > 0) {
        allowed = 1;
        return 0;
      }
      if (slowFailuresInARow < afterFailures) {
        return 0;
      }
      allowed = 1;
      return slowFailuresInARow;
    }

    synchronized boolean heardSince(long instant) {
      return heardAt - instant > 0;
    }

    /** Ends a limit nothing was heard of since {@code instant}; true when it did. */
    synchronized boolean endUnlessHeardSince(long instant) {
      if (allowed == 0 || heardAt - instant > 0) {
        return false;
      }
      allowed = 0;
      slowFailuresInARow = 0;
      return true;
    }
  }

  /**
   * @param afterFailures slow failures in a row that limit a receiver; 0 = never
   * @param slowerThan how long a failed send held its slot to count as slow
   * @param slots the lane's send slots ({@code concurrent.max-in-flight})
   */
  OutboxSlowReceivers(
      int afterFailures,
      Duration slowerThan,
      int slots,
      LongSupplier nanos,
      OutboxMetrics metrics) {
    this.afterFailures = afterFailures;
    this.slowerThanNanos = slowerThan.toNanos();
    this.slots = slots;
    this.nanos = nanos;
    this.metrics = metrics;
    this.lookedAt = nanos.getAsLong();
  }

  /** Whether the limit is switched on at all ({@code after-failures} above 0). */
  boolean enabled() {
    return afterFailures > 0;
  }

  /** Whether a receiver is limited on this pod right now: the claims then read a skip window. */
  boolean anyLimited() {
    return limited > 0;
  }

  /**
   * Ends the limit of every limited receiver that holds no row here ({@code holdsARow}) and that
   * no send has gone to for {@link #SILENT} - asked by the claims, looked into every ten seconds.
   */
  void endTheSilent(Predicate<String> holdsARow) {
    long now = nanos.getAsLong();
    if (limited == 0 || now - lookedAt < LOOK_EVERY.toNanos()) {
      return;
    }
    lookedAt = now;
    boolean ended = false;
    for (Map.Entry<String, State> entry : states.entrySet()) {
      if (!entry.getValue().limited()
          || holdsARow.test(entry.getKey())
          || !entry.getValue().endUnlessHeardSince(now - SILENT.toNanos())) {
        continue;
      }
      ended = true;
      log.warn(
          "Outbox receiver {} is no longer limited on this pod - no row of it was sent for {}",
          entry.getKey(),
          SILENT);
    }
    if (ended) {
      recount();
    }
  }

  /** How many receivers are limited on this pod right now. */
  int limited() {
    return limited;
  }

  /** The slots the receiver's rows may hold on this pod: {@link #ALL} unless it is limited. */
  int allowed(String receiver) {
    if (limited == 0 || receiver == null) {
      return ALL;
    }
    State state = states.get(receiver);
    return state == null ? ALL : state.allowed();
  }

  /**
   * A send to the receiver succeeded: its run of slow failures starts over; while limited, it may
   * hold twice as many slots - and with all of them, it is limited no more.
   */
  void succeeded(String receiver) {
    if (!enabled() || receiver == null) {
      return;
    }
    State state = states.get(receiver);
    if (state == null) {
      return; // never failed slowly: nothing is kept for a healthy receiver
    }
    if (state.succeeded(nanos.getAsLong(), slots)) {
      recount();
      log.warn(
          "Outbox receiver {} is no longer limited on this pod - its sends succeed again",
          receiver);
    }
  }

  /**
   * A send to the receiver failed after holding its slot for {@code heldNanos}: a slow one counts
   * towards the limit, and puts a limited receiver back to one slot; a faster one held no slot
   * worth a limit, and doubles a limited receiver's.
   */
  void failed(String receiver, long heldNanos, RuntimeException cause) {
    if (!enabled() || receiver == null) {
      return;
    }
    long now = nanos.getAsLong();
    if (heldNanos <= slowerThanNanos) {
      State known = states.get(receiver);
      if (known != null && known.failedFast(now, slots)) {
        recount();
        log.warn(
            "Outbox receiver {} is no longer limited on this pod - its sends fail at once now, and"
                + " hold no slot (last: {})",
            receiver,
            cause.getClass().getName());
      }
      return;
    }
    int failures =
        states.computeIfAbsent(receiver, name -> new State()).failedSlowly(now, afterFailures);
    if (failures > 0) {
      recount();
      log.warn(
          "Outbox receiver {} is LIMITED to one send slot on this pod after {} sends in a row that"
              + " failed slowly (last: held its slot {} ms, {}) - its other rows wait, the other"
              + " receivers keep the slots; every successful send doubles its slots again",
          receiver,
          failures,
          Duration.ofNanos(heldNanos).toMillis(),
          cause.getClass().getName()); // its type alone: a message may carry an address
    }
    forgetTheSilent(now);
  }

  private synchronized void recount() {
    int count = 0;
    for (State state : states.values()) {
      if (state.limited()) {
        count++;
      }
    }
    limited = count;
    metrics.receiversLimited(count);
  }

  /** Receivers no send has gone to for an hour are dropped, once there are many. */
  private void forgetTheSilent(long now) {
    if (states.size() <= FORGET_ABOVE) {
      return;
    }
    boolean forgot =
        states.values().removeIf(state -> !state.heardSince(now - FORGET_AFTER.toNanos()));
    if (forgot) {
      recount();
    }
  }
}
