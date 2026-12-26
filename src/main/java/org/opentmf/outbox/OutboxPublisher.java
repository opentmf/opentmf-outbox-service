package org.opentmf.outbox;

import java.time.Duration;

/**
 * The publisher SPI - the effect seam (per-row {@code destination}, OPTIONAL per-row
 * {@code clientProfile}). The library ships a Kafka implementation (topic
 * destinations, the default) and an HTTP implementation ({@code http(s)://} destinations with
 * named-client selection); a consumer may contribute its own bean for anything else
 * at-least-once - the relay routes each row to the FIRST publisher that supports it (bean
 * order; {@code @Order} a consumer publisher ahead of the library defaults).
 *
 * <p>Contract: {@link #deliver} (by default: {@link #publish}) either delivers the effect or
 * throws - a normal return is the relay's license to stamp {@code relayed_on}. Idempotency rides
 * the {@link OutboxHeaders#IDEMPOTENCY_KEY} header ({@link OutboxHeaders#idempotencyKey(String,
 * OutboxEvent)}); a publisher MUST attach it.
 *
 * <p><strong>Lanes and the lease (1.3.0).</strong> Each row rides the {@link #lane} its publisher
 * names. {@link Lane#ORDERED} (the default) is one thread per pod, rows in {@code id} order;
 * {@link Lane#CONCURRENT} sends rows in parallel under {@code opentmf.outbox.concurrent
 * .max-in-flight}, independent of each other except where {@link #orderingKey} ties them. Either
 * way the row is CLAIMED BY LEASE: a short claim transaction stamps {@code claimed_until}, the
 * send runs in NO transaction and holds no database connection, and a short booking transaction
 * writes the outcome - guarded on the stamped lease, so a holder whose lease lapsed books
 * nothing. The {@link #lease} must exceed the publisher's longest call.
 *
 * <p><strong>A publisher's own database write</strong> (e.g. marking a business record as
 * recorded) belongs in {@link #onBooked}, which runs inside the booking transaction for EVERY
 * outcome and commits with the row's bookkeeping. Until 1.2.x such a write could live in
 * {@code publish} itself, inside the claim transaction - since 1.3.0 {@code publish} runs in no
 * transaction, so a write there commits on its own (or fails for want of a transaction).
 *
 * <p><strong>Failure policy (per publisher, 1.2.0):</strong> a thrown {@link RuntimeException}
 * is a RETRY - the relay books {@code attempts++}, {@code last_error} and the next attempt by
 * {@link #backoff}, until {@link #maxAttempts} is reached; then {@link #onExhausted} decides
 * between PARK (ops action needed) and DROP (give up, keep the forensics). A publisher may
 * throw {@link TerminalOutboxException} to reach the exhaustion outcome IMMEDIATELY (an answer
 * that says retrying is pointless). The defaults reproduce the library-wide behaviour, so an
 * existing publisher is unaffected.
 */
public interface OutboxPublisher {

  /** The relay lane a row rides. */
  enum Lane {
    /**
     * One thread per pod, rows in {@code id} order (a failed row backs off and does not stop the
     * rows behind it) - the 1.2.x behaviour, the default. Since 1.8.0 it is the ORDERED lane's own
     * thread, so its sends never hold back the CONCURRENT lane's claims.
     */
    ORDERED,
    /**
     * Rows sent in parallel, one per (virtual, where enabled) thread, at most
     * {@code opentmf.outbox.concurrent.max-in-flight} at a time. The library promises NO order
     * between them, nor against ORDERED rows - except that rows sharing an {@link #orderingKey}
     * are never in flight together and are taken in {@code id} order on the happy path (a row in
     * backoff, parked or held lets later rows of its key pass it).
     */
    CONCURRENT
  }

  /** What happens to a row whose delivery attempts are exhausted. */
  enum ExhaustionOutcome {
    /**
     * The row stays pending with {@code parked_on} stamped: unclaimable, never auto-pruned,
     * the {@code parked} gauge alerts, {@code unpark} is the explicit ops action.
     */
    PARK,
    /**
     * The row is given up: {@code relayed_on} stamped so it leaves the pending set,
     * {@code last_error} kept for forensics, the {@code opentmf.outbox.dropped} counter
     * incremented, a WARN logged. Relayed listeners are NOT fired and
     * {@code opentmf.outbox.relayed} is NOT incremented - nothing was delivered.
     */
    DROP
  }

  /** Whether this publisher handles the row's destination. First match wins (bean order). */
  boolean supports(OutboxEvent event);

  /**
   * Delivers the effect or throws (the relay then books the failure by this policy). Runs in NO
   * transaction since 1.3.0 - see {@link #onBooked} for a database write.
   */
  void publish(OutboxEvent event);

  /**
   * The relay's entry point: delivers the effect and returns a result for {@link #onBooked}, or
   * throws. The default calls {@link #publish} and returns {@code null}; a publisher whose
   * booking needs something from the answer (an id the receiver assigned) overrides this, and
   * its {@code publish} may simply delegate here.
   *
   * @return anything the booking hook needs, or {@code null}
   */
  default Object deliver(OutboxEvent event) {
    publish(event);
    return null;
  }

  /**
   * The booking hook: called for EVERY booked attempt of this publisher's rows - relayed,
   * failed-will-retry, exhausted, cancelled - INSIDE the short booking transaction, after the
   * row's own bookkeeping is set on the managed entity and (for RELAYED) before the
   * {@link OutboxRelayedListener}s. A database write here commits with the row's bookkeeping and
   * rolls back with it. A throw rolls the booking back: a refused RELAYED booking is then booked
   * as an ordinary failure (the hook is called again with that outcome); a refused failure
   * booking books nothing and the row is redelivered once its lease lapses.
   *
   * @param event the row, managed - {@code relayedOn} / {@code attempts} / {@code parkedOn} as
   *     just booked
   * @param booking what was booked, with the delivery result or the failure
   */
  default void onBooked(OutboxEvent event, OutboxBooking booking) {}

  /** The lane this row rides; the default is {@link Lane#ORDERED}. */
  default Lane lane(OutboxEvent event) {
    return Lane.ORDERED;
  }

  /**
   * CONCURRENT lane only: rows with the same non-null key are never in flight together and are
   * taken in {@code id} order - in order on the happy path (a failed row backs off, and later
   * rows of its key may pass it). {@code null} (the default) = independent of every other row.
   */
  default String orderingKey(OutboxEvent event) {
    return null;
  }

  /**
   * How long a claim of this row lasts without a word from its holder. While a send runs, its pod
   * renews the lease every third of it (1.9.0), up to the send's bound - the larger of the lease
   * and {@link #sendTimeout}; a pod that dies stops renewing, and the row is taken over once the
   * lease lapses. Up to 1.8.0 nothing renewed a running send: the lease had to exceed the
   * publisher's longest call.
   *
   * @return the lease, or {@code null} for the library default of the row's lane
   *     ({@code opentmf.outbox.lease} for CONCURRENT, {@code opentmf.outbox.ordered.lease} for
   *     ORDERED)
   */
  default Duration lease(OutboxEvent event) {
    return null;
  }

  /**
   * How long one send of this row may run before the relay presumes it hung (1.9.0): the send
   * heartbeat renews the row's lease up to the larger of its lease and this, never further; then
   * it interrupts the send once, the lease lapses and the next claim counts the lapse as a failed
   * attempt. A publisher whose call can legitimately take longer than {@code
   * opentmf.outbox.send-timeout} - the library's Kafka publisher waits for its producer's own
   * verdict - says so here.
   *
   * @return the bound, or {@code null} for {@code opentmf.outbox.send-timeout}
   */
  default Duration sendTimeout(OutboxEvent event) {
    return null;
  }

  /**
   * Delivery attempts before {@link #onExhausted} applies, for this row.
   *
   * @return the budget, or {@code 0} for the library default ({@code opentmf.outbox.max-attempts})
   */
  default int maxAttempts(OutboxEvent event) {
    return 0;
  }

  /**
   * Delay before the next attempt after a failure, for this row.
   *
   * @param attempt the failed-attempt count including the one just booked (at least 1)
   * @return the delay, or {@code null} for the library's exponential backoff
   */
  default Duration backoff(OutboxEvent event, int attempt) {
    return null;
  }

  /**
   * The transport this row's send goes over - for the claim pause (1.11.0, {@code
   * opentmf.outbox.claim-pause.*}): once a pod's sends over one transport have failed {@code
   * after-failures} times in a row ({@link #transportDown}), the pod stops taking that
   * transport's rows - it leaves them to the other pods and probes one now and then - until a
   * send over it succeeds. Name a transport only where a failure can be THIS POD's: the library's
   * Kafka publisher names its cluster (a pod can lose its broker while the others reach it); its
   * HTTP publisher names none - a receiver that is down is down for every pod.
   *
   * @return a short name, one per transport (it tags the {@code claims.paused} gauge), or {@code
   *     null}: this publisher's failures never pause a claim (the default)
   */
  default String transport(OutboxEvent event) {
    return null;
  }

  /**
   * Whether a failed send over a named {@link #transport} says this pod cannot REACH it - counted
   * towards a claim pause - rather than that the receiver refused the row (not counted). Asked
   * only for a failure that is not a {@link TerminalOutboxException}, and not for a send the relay
   * interrupted at its bound ({@link #sendTimeout}): that one counts without asking (1.12.0).
   *
   * @return {@code true} (the default) to count every failure over the transport
   */
  default boolean transportDown(OutboxEvent event, RuntimeException failure) {
    return true;
  }

  /**
   * The receiver this row's send goes to - for the slow-receiver limit of the CONCURRENT lane
   * (1.13.0, {@code opentmf.outbox.concurrent.slow-receiver.*}): once a pod's sends to one
   * receiver have failed {@code after-failures} times in a row, each only after holding its send
   * slot longer than {@code slower-than}, that receiver's rows hold ONE slot of the pod - its
   * other rows wait, not leased and not attempted, and the other receivers keep the slots - until
   * its sends succeed again. Name what answers, or hangs, TOGETHER: the library's HTTP publisher
   * names the address's origin (scheme, host and port); its Kafka publisher names none - the
   * claim pause covers a broker out of reach. Asked for CONCURRENT rows only; a publisher that
   * names none is never limited, as up to 1.12.0.
   *
   * @return a name, one per receiver - it is logged when the receiver is limited - or {@code
   *     null}: this row's sends never limit a receiver (the default)
   */
  default String receiver(OutboxEvent event) {
    return null;
  }

  /** The exhaustion outcome for this row; the library default is {@link ExhaustionOutcome#PARK}. */
  default ExhaustionOutcome onExhausted(OutboxEvent event) {
    return ExhaustionOutcome.PARK;
  }
}
