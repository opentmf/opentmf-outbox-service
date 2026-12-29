package org.opentmf.outbox;

import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Null;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;
import java.time.Duration;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import lombok.Getter;
import lombok.Setter;
import org.opentmf.outbox.internal.OutboxReceiverAddress;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Typed configuration for the transactional outbox, bound under the LIBRARY prefix
 * ({@code opentmf.outbox.*} - env {@code OPENTMF_OUTBOX_*}, one underscore per word: a
 * collapsed compound form does not bind on Boot 4).
 */
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "opentmf.outbox")
public class OutboxProperties {

  /** Fixed delay between relay sweep passes - the safety net behind the nudge. Default 5s. */
  @NotNull private Duration sweepInterval = Duration.ofSeconds(5);

  /**
   * Maximum rows one claim takes per lane - and the CONCURRENT lane's hand-off queue at most: the
   * relay claims CONCURRENT rows ahead of the slots (1.6.0), as deep as the slots start within
   * about a second and never deeper than this (1.9.0 - none behind slow sends). Default 100.
   */
  @Positive private int batchSize = 100;

  /**
   * Failed-delivery attempts after which a row is EXHAUSTED (parked by default) - the LIBRARY
   * budget, used when the row's publisher declares none. Default 10.
   */
  @Positive private int maxAttempts = 10;

  /** Exponential-backoff base delay after the first failed attempt. Default 5s. */
  @NotNull private Duration backoffBase = Duration.ofSeconds(5);

  /** Exponential-backoff multiplier per further failed attempt (a double). Default 2.0. */
  @DecimalMin("1.0")
  private double backoffFactor = 2.0;

  /** Exponential-backoff ceiling. Default 10min. */
  @NotNull private Duration backoffCap = Duration.ofMinutes(10);

  /**
   * Relayed and cancelled rows older than this are pruned; parked rows NEVER auto-prune.
   * Default 7 days.
   */
  @NotNull private Duration retention = Duration.ofDays(7);

  /**
   * Upper bound the relay waits for a publish acknowledgement - and, since 1.9.0, how long a send
   * may run at least before it is presumed hung: the send heartbeat keeps a running send's lease
   * up to the larger of its lease and this, never further. Default 10s.
   */
  @NotNull private Duration sendTimeout = Duration.ofSeconds(10);

  /**
   * The library default LEASE of a CONCURRENT row (a publisher may declare its own): how long a
   * claimed row stays its holder's without a word from it. While a send runs, its pod renews the
   * lease every third of it (1.9.0), up to the larger of the lease and {@code send-timeout}; a pod
   * that dies stops renewing, and its rows are taken over once their leases lapse. Default 2min.
   */
  @NotNull private Duration lease = Duration.ofMinutes(2);

  /**
   * How long a stopping relay lets in-flight claims, batches and sends finish (and book) before it
   * gives up on them; a send still running then is booked by nobody and its row is redelivered
   * once its lease lapses. Since 1.12.0 ONE grace for the whole relay (up to 1.11.0 one per
   * executor, in turn). Default 10s.
   */
  @NotNull private Duration shutdownGrace = Duration.ofSeconds(10);

  /**
   * After the grace, how long a stopping relay waits for its interrupted threads to END (1.12.0) -
   * the relay, the lanes, the heartbeat and the gauges' refresher - so none borrows a connection
   * while the application's pool closes; a thread still running then is named in one warning.
   * The whole stop takes at most {@code shutdown-grace + shutdown-join}. Default 5s.
   */
  @NotNull private Duration shutdownJoin = Duration.ofSeconds(5);

  /**
   * How often the gauges (pending, parked, in-flight, relay-lag) are re-read from the database. A
   * scrape reads the last values and never waits on the database; relay-lag is computed at read
   * time from the oldest open row's instant, so it keeps growing between refreshes. Default 15s.
   */
  @NotNull private Duration metricsRefresh = Duration.ofSeconds(15);

  /**
   * Whether a row appended without a {@code traceparent} header stores the trace context current
   * at the append (1.12.0), so the relay sends the event in the trace of the work that appended it.
   * Needs Micrometer Tracing with a {@code Tracer} and a W3C {@code Propagator}; without them, or
   * without a current span, nothing is stored. With it the stored headers - and so the ops views
   * and the headers a built-in publisher forwards - gain {@code traceparent} (and {@code
   * tracestate}, when the context has one), and each such row's round opens the {@code outbox
   * relay} span. Default true.
   */
  private boolean stampTraceContext = true;

  /** The bounded bulk operations: prune, unpark by filter ({@code opentmf.outbox.maintenance}). */
  @Valid private final Maintenance maintenance = new Maintenance();

  /**
   * The claim pause of a pod whose sends keep failing ({@code opentmf.outbox.claim-pause.*},
   * 1.11.0).
   */
  @Valid private final ClaimPause claimPause = new ClaimPause();

  /** The ORDERED lane ({@code opentmf.outbox.ordered.*}). */
  @Valid private final Ordered ordered = new Ordered();

  /** The CONCURRENT lane ({@code opentmf.outbox.concurrent.*}). */
  @Valid private final Concurrent concurrent = new Concurrent();

  /** The library's default Kafka publisher ({@code opentmf.outbox.kafka.*}, 1.5.0). */
  @Valid private final Kafka kafka = new Kafka();

  /** The library's HTTP publisher's plain client ({@code opentmf.outbox.http.*}, 1.9.0). */
  @Valid private final Http http = new Http();

  /** The /ops surface's row views ({@code opentmf.outbox.ops.*}, 1.12.0). */
  @Valid private final Ops ops = new Ops();

  /** The priority classes of the CONCURRENT lane ({@code opentmf.outbox.priority.*}, 1.13.0). */
  @Valid private final Priority priority = new Priority();

  private static final Pattern NAME = Pattern.compile("[a-z][a-z0-9-]{0,39}");

  /** The length of the column {@code aggregate_type}. */
  private static final int MAX_KIND_LENGTH = 64;

  /** The most names {@code opentmf.outbox.names} may hold: each is a set of meter series. */
  public static final int MAX_NAMES = 20;

  /** The name of every row whose {@code aggregateType} no name lists; not usable as a name. */
  public static final String OTHER_NAME = "other";

  /**
   * The names the waiting rows are measured by (1.13.0): each name with the {@code aggregateType}s
   * that count under it, compared exactly; every other row counts under {@value #OTHER_NAME}.
   * Measuring only - no name changes which row leaves next. Empty (the default) = no meter and no
   * query by name.
   */
  @NotNull private Map<String, List<String>> names = new LinkedHashMap<>();

  /** The length of the column {@code destination}. */
  private static final int MAX_DESTINATION_LENGTH = 200;

  /** The most names {@code opentmf.outbox.receivers} may hold: each is three meter series. */
  public static final int MAX_RECEIVERS = 20;

  /** The most destinations {@code opentmf.outbox.receivers} may hold, over all its names. */
  public static final int MAX_DESTINATIONS = 100;

  /**
   * The receivers the parked rows are counted by (1.14.0): each name with the destinations that
   * count under it - a topic or any other destination compared exactly, or an http(s) address with
   * nothing behind its host and port, which stands for every address there; every other row counts
   * under {@value #OTHER_NAME}. Measuring only. Empty (the default) = no meter and no query by
   * receiver.
   */
  @NotNull private Map<String, List<String>> receivers = new LinkedHashMap<>();

  /**
   * The longest a CONCURRENT send of the library's default lease runs before it is presumed hung:
   * the larger of {@code lease} and {@code send-timeout} - the send heartbeat renews no further.
   */
  public Duration sendBound() {
    return lease.compareTo(sendTimeout) >= 0 ? lease : sendTimeout;
  }

  /** The connect timeout of the plain HTTP client when none is set, and its most (1.12.0). */
  static final Duration DEFAULT_HTTP_CONNECT_TIMEOUT = Duration.ofSeconds(10);

  /**
   * The plain HTTP client's connect timeout: {@code http.connect-timeout} when set, else ten
   * seconds or a quarter of the send bound, the shorter (1.12.0; a fixed ten seconds before) - so
   * the connect and the read together end before the bound also when the bound is short.
   */
  public Duration httpConnectTimeout() {
    if (http.connectTimeout != null) {
      return http.connectTimeout;
    }
    Duration quarter = sendBound().dividedBy(4);
    return quarter.compareTo(DEFAULT_HTTP_CONNECT_TIMEOUT) < 0
        ? quarter
        : DEFAULT_HTTP_CONNECT_TIMEOUT;
  }

  /**
   * The plain HTTP client's read timeout: {@code http.read-timeout} when set, else the send bound
   * less the connect timeout and a tenth of the bound (at least one second) - so an HTTP call that
   * hangs, in its connect or in its response, fails as an attempt of its own before its lease is
   * left to lapse. Up to 1.11.0 the connect timeout was not taken off (108 s on the defaults, now
   * 98 s), and a connect plus a read could outlast the bound.
   */
  public Duration httpReadTimeout() {
    if (http.readTimeout != null) {
      return http.readTimeout;
    }
    Duration bound = sendBound();
    Duration margin = bound.dividedBy(10);
    return bound
        .minus(httpConnectTimeout())
        .minus(margin.compareTo(Duration.ofSeconds(1)) >= 0 ? margin : Duration.ofSeconds(1));
  }

  /**
   * The names are a small fixed list: null when it holds the rules, else the first problem found,
   * which the boot failure shows as the rejected value.
   */
  @Null(message = "opentmf.outbox.names must be a short list of names, each with its own kinds")
  public String getNamesProblem() {
    if (names == null) {
      return null; // left to its own constraint
    }
    if (names.size() > MAX_NAMES) {
      return "%d names, %d at most".formatted(names.size(), MAX_NAMES);
    }
    Set<String> listed = new HashSet<>();
    for (Map.Entry<String, List<String>> entry : names.entrySet()) {
      String problem = nameProblem(entry.getKey(), entry.getValue(), listed);
      if (problem != null) {
        return problem;
      }
    }
    return null;
  }

  /** Null for a name that can be a meter's tag value, else what is wrong with it. */
  private static String unusable(String name) {
    return NAME.matcher(name).matches() && !OTHER_NAME.equals(name)
        ? null
        : ("name '%s' is not usable: a lower-case letter, then lower-case letters, digits and"
                + " '-', 40 characters at most, and not '%s'")
            .formatted(name, OTHER_NAME);
  }

  private static String nameProblem(String name, List<String> kinds, Set<String> listed) {
    String unusable = unusable(name);
    if (unusable != null) {
      return unusable;
    }
    if (kinds == null || kinds.isEmpty()) {
      return "name '%s' lists no kind".formatted(name);
    }
    for (String kind : kinds) {
      if (kind == null || kind.isBlank()) {
        return "name '%s' lists a blank kind".formatted(name);
      }
      if (kind.length() > MAX_KIND_LENGTH) {
        return "name '%s' lists a kind longer than %d characters, which no row can have: %s"
            .formatted(name, MAX_KIND_LENGTH, kind);
      }
      if (!listed.add(kind)) {
        return "kind '%s' is listed twice: a row counts under one name".formatted(kind);
      }
    }
    return null;
  }

  /**
   * The receivers are a small fixed list too: null when it holds the rules, else the first problem
   * found, which the boot failure shows as the rejected value.
   */
  @Null(
      message =
          "opentmf.outbox.receivers must be a short list of names, each with its own destinations")
  public String getReceiversProblem() {
    if (receivers == null) {
      return null; // left to its own constraint
    }
    if (receivers.size() > MAX_RECEIVERS) {
      return "%d names, %d at most".formatted(receivers.size(), MAX_RECEIVERS);
    }
    int destinations = 0;
    Set<String> listed = new HashSet<>();
    for (Map.Entry<String, List<String>> entry : receivers.entrySet()) {
      String problem = receiverProblem(entry.getKey(), entry.getValue(), listed);
      if (problem != null) {
        return problem;
      }
      destinations += entry.getValue().size();
    }
    return destinations > MAX_DESTINATIONS
        ? "%d destinations, %d at most".formatted(destinations, MAX_DESTINATIONS)
        : null;
  }

  private static String receiverProblem(
      String name, List<String> destinations, Set<String> listed) {
    String unusable = unusable(name);
    if (unusable != null) {
      return unusable;
    }
    if (destinations == null || destinations.isEmpty()) {
      return "name '%s' lists no destination".formatted(name);
    }
    for (String destination : destinations) {
      if (destination == null || destination.isBlank()) {
        return "name '%s' lists a blank destination".formatted(name);
      }
      if (destination.length() > MAX_DESTINATION_LENGTH) {
        return "name '%s' lists a destination longer than %d characters, which no row can have"
            .formatted(name, MAX_DESTINATION_LENGTH);
      }
      for (String form : OutboxReceiverAddress.forms(destination)) {
        if (!listed.add(form)) {
          // as it is compared: an address without the user info it may have been written with
          return "destination '%s' is listed twice: a row counts under one name".formatted(form);
        }
      }
    }
    return null;
  }

  /** The plain HTTP client's connect timeout must be positive. */
  @AssertTrue(message = "opentmf.outbox.http.connect-timeout must be positive")
  public boolean isHttpConnectTimeoutPositive() {
    return http.connectTimeout == null || positive(http.connectTimeout);
  }

  /** The claim pause's longest probe wait must be positive. */
  @AssertTrue(message = "opentmf.outbox.claim-pause.max must be positive")
  public boolean isClaimPauseMaxPositive() {
    return claimPause.max == null || positive(claimPause.max);
  }

  /** Zero would call every failure slow - and limit a receiver that only refuses at once. */
  @AssertTrue(message = "opentmf.outbox.concurrent.slow-receiver.slower-than must be positive")
  public boolean isSlowReceiverSlowerThanPositive() {
    Duration slowerThan = concurrent.slowReceiver.slowerThan;
    return slowerThan == null || positive(slowerThan);
  }

  /** A set HTTP read timeout must end before the send bound - or a hung call outlives its lease. */
  @AssertTrue(
      message =
          "opentmf.outbox.http.read-timeout must be positive and below the larger of"
              + " opentmf.outbox.lease and opentmf.outbox.send-timeout")
  public boolean isHttpReadTimeoutWithinTheSendBound() {
    if (http.readTimeout == null || lease == null || sendTimeout == null) {
      return true;
    }
    return positive(http.readTimeout) && http.readTimeout.compareTo(sendBound()) < 0;
  }

  /**
   * The plain HTTP client's connect and read timeouts must END BEFORE the send bound together
   * (1.12.0): the send heartbeat interrupts a send at its bound, and a client whose connect or read
   * ignores the interrupt keeps running while the lease lapses and another relay sends the row.
   * Only what the consumer SET can fail here - the defaults always fit: null when they fit, else
   * the computed figures, which the boot failure shows as the rejected value.
   */
  @Null(
      message =
          "opentmf.outbox.http.connect-timeout plus opentmf.outbox.http.read-timeout must end"
              + " before the send bound, the larger of opentmf.outbox.lease and"
              + " opentmf.outbox.send-timeout - lower the set timeouts, or unset them to derive"
              + " both from the bound")
  public String getHttpTimeoutsBeyondTheSendBound() {
    if (lease == null
        || sendTimeout == null
        || (http.connectTimeout != null && !positive(http.connectTimeout))
        || (http.readTimeout != null && !positive(http.readTimeout))) {
      return null; // left to their own constraints
    }
    Duration bound = sendBound();
    Duration connect = httpConnectTimeout();
    Duration read = httpReadTimeout();
    if (positive(read) && connect.plus(read).compareTo(bound) < 0) {
      return null;
    }
    return "connect %s + read %s is not below the send bound %s".formatted(connect, read, bound);
  }

  /**
   * The ORDERED lease must outlast one Kafka send, or a row whose acknowledgement is slow is
   * re-claimed while it is still being sent.
   */
  @AssertTrue(message = "opentmf.outbox.ordered.lease must exceed opentmf.outbox.send-timeout")
  public boolean isOrderedLeaseLongerThanSendTimeout() {
    return ordered.lease == null || sendTimeout == null || ordered.lease.compareTo(sendTimeout) > 0;
  }

  /**
   * A Kafka row on the CONCURRENT lane holds its claim for {@code kafka.lease}: it must outlast
   * one Kafka send, as the ORDERED lease must.
   */
  @AssertTrue(message = "opentmf.outbox.kafka.lease must exceed opentmf.outbox.send-timeout")
  public boolean isKafkaLeaseLongerThanSendTimeout() {
    return kafka.lease == null || sendTimeout == null || kafka.lease.compareTo(sendTimeout) > 0;
  }

  private static boolean positive(Duration duration) {
    return !duration.isNegative() && !duration.isZero(); // Duration.isPositive is Java 18+
  }

  /** The ORDERED lane's settings. */
  @Getter
  @Setter
  public static class Ordered {

    /**
     * The library default LEASE of an ORDERED row - SHORT on purpose: after a pod stop an
     * unbooked row waits this long before another relay takes it. Each row's lease is renewed
     * right before its send, so it covers one call, never the batch. Must exceed
     * {@code send-timeout}. Default 15s.
     */
    @NotNull private Duration lease = Duration.ofSeconds(15);
  }

  /**
   * A pod whose sends over one TRANSPORT keep failing - its broker out of reach while other pods
   * may reach it - leaves that transport's rows to the other pods instead of taking every one into
   * a failed attempt and its backoff (1.11.0). While paused it takes one probe row, the first
   * {@code backoff-base} after the pause, each next one twice as long after, up to {@code max} -
   * and any of the transport's rows due longer than {@code max}, which no pod is sending; one
   * successful send ends the pause. Per pod and per transport, for publishers that name one ({@link
   * org.opentmf.outbox.OutboxPublisher#transport}: the library's Kafka publisher does, its HTTP
   * publisher does not).
   */
  @Getter
  @Setter
  public static class ClaimPause {

    /**
     * Failed sends over a transport in a row, with no success between them, that pause it. 0 =
     * never. Default 5.
     */
    @PositiveOrZero private int afterFailures = 5;

    /**
     * The longest wait between two probe rows while paused - and how long a paused transport's
     * row may stay due before this pod takes it anyway (no pod is sending it). Default 1min.
     */
    @NotNull private Duration max = Duration.ofMinutes(1);
  }

  /** The bounded bulk operations' settings (the prune, the unpark by filter). */
  @Getter
  @Setter
  public static class Maintenance {

    /** Rows per batch - each batch is its own short transaction. Default 5000. */
    @Positive private int batchSize = 5_000;

    /**
     * How long one call keeps working through batches before it answers; a call that stops on
     * the budget says more remains, and the caller calls again. Default 10s.
     */
    @NotNull private Duration timeBudget = Duration.ofSeconds(10);
  }

  /**
   * The default Kafka publisher's settings (1.5.0): which lane its rows ride and, on the
   * CONCURRENT lane, what orders them. Stamped on each row at APPEND - a change applies to the
   * rows written after it; rows already pending keep the lane they were stamped with.
   */
  @Getter
  @Setter
  public static class Kafka {

    /**
     * {@code ORDERED} (the default, as before 1.5.0): the one ORDERED thread of each pod, in
     * {@code id} order - two pods never take one row twice, but across pods rows interleave, so
     * strict order is NOT promised with several relays. {@code CONCURRENT}: rows of one ordering
     * key are never in flight together, within a pod or across pods, and go in {@code id} order on
     * the happy path; different keys relay in parallel.
     */
    @NotNull private OutboxPublisher.Lane lane = OutboxPublisher.Lane.ORDERED;

    /**
     * On the CONCURRENT lane, what orders a Kafka row: {@code AGGREGATE_ID} (the default) - one
     * aggregate's rows in order, whichever pod relays them, the same key the record already
     * carries; {@code NONE} - no order at all, every row independent. Ignored on ORDERED.
     */
    @NotNull private KafkaOrderingKey orderingKey = KafkaOrderingKey.AGGREGATE_ID;

    /**
     * The lease of a Kafka row on the CONCURRENT lane - short, as the ORDERED lease is: after a
     * pod stop an unbooked row waits this long before another relay takes it. Must exceed
     * {@code send-timeout}. Ignored on ORDERED (the {@code ordered.lease} governs). Default 15s.
     */
    @NotNull private Duration lease = Duration.ofSeconds(15);
  }

  /**
   * The library's HTTP publisher's PLAIN client (1.9.0) - the client of a row that names no
   * client profile and matches no profile's base-url. Up to 1.8.0 it had no timeout at all: a
   * receiver that never answered held its send, and its lease, for as long as it liked. A
   * profile's client (from the consumer's {@code OutboxClientProfileResolver}) keeps its own
   * timeouts and must set them below its rows' lease.
   */
  @Getter
  @Setter
  public static class Http {

    /**
     * Connect timeout of the plain client; positive. Unset (the default, 1.12.0) = 10s or a
     * quarter of the send bound - the larger of {@code lease} and {@code send-timeout} - the
     * shorter; a fixed 10s up to 1.11.0.
     */
    private Duration connectTimeout;

    /**
     * Read timeout of the plain client; unset (the default) = the send bound less the connect
     * timeout and a tenth of the bound (at least one second). When set, it must be below the bound,
     * and the connect and read timeouts together must end before it.
     */
    private Duration readTimeout;
  }

  /**
   * The /ops surface's row views (1.12.0). A row's payload and its {@code last_error} are the
   * customer's data: the payload whole, and {@code last_error} as the failure's message - for an
   * HTTP 4xx or 5xx that is the receiver's whole response body.
   */
  @Getter
  @Setter
  public static class Ops {

    /**
     * Whether the row views - the single-row inspect and the three lists - carry the row's
     * sensitive text: {@code payload} (inspect only) and {@code lastError}. {@code true} (the
     * default) = the views as up to 1.11.0. {@code false} = {@code payload} null and {@code
     * lastError} holding the failure's kind only (its exception's type name) in every view, the
     * full text served only by {@code GET /ops/outbox/{id}/payload} - so the consumer's path rules
     * can give that path a stricter role than the views. That path serves it either way.
     */
    private boolean sensitiveInViews = true;
  }

  /** What orders a Kafka row on the CONCURRENT lane ({@code opentmf.outbox.kafka.ordering-key}). */
  public enum KafkaOrderingKey {
    /** The row's {@code aggregateId} - one aggregate's rows in order. */
    AGGREGATE_ID,
    /** None - every row independent, no order promised. */
    NONE
  }

  /**
   * The priority classes (1.13.0, {@link OutboxPriority}): the CONCURRENT lane's claim serves
   * HIGH, then NORMAL, then LOW, and keeps a reserved share of the claimed rows for each of the
   * two lower classes.
   */
  @Getter
  @Setter
  public static class Priority {

    /**
     * Whether the CONCURRENT lane's claim reads the rows' classes. {@code false} (the default):
     * the relay claims exactly as up to 1.12.0, and a class given at append is stored and ignored
     * - so a service can write classes first and switch on later. {@code true} needs the indexes
     * of {@code db/changelog/opentmf-outbox-priority.sql}: while one is missing or invalid the
     * relay claims as if this were {@code false}, and goes over by itself once they stand.
     */
    private boolean enabled;

    /** The reserved shares ({@code opentmf.outbox.priority.reserved-share.*}). */
    @Valid private final ReservedShare reservedShare = new ReservedShare();

    /**
     * The part of the claimed rows kept for each lower class while it has rows due, in percent -
     * over consecutive claims, not inside each one: a claim with room for one row gives a class
     * of 10 percent every tenth row. Room a class does not use goes to the others.
     */
    @Getter
    @Setter
    public static class ReservedShare {

      /** Percent of the claimed rows kept for {@link OutboxPriority#NORMAL}. Default 20. */
      @Min(1)
      @Max(99)
      private int normal = 20;

      /** Percent of the claimed rows kept for {@link OutboxPriority#LOW}. Default 10. */
      @Min(1)
      @Max(99)
      private int low = 10;

      /** The two shares leave room for the highest class. */
      @AssertTrue(
          message =
              "opentmf.outbox.priority.reserved-share.normal + .low must be below 100: the rest"
                  + " is the highest class's")
      public boolean isBelowTheWhole() {
        return normal + low < 100;
      }
    }
  }

  /** The CONCURRENT lane's settings. */
  @Getter
  @Setter
  public static class Concurrent {

    /**
     * Sends in flight at once, per relay - and on platform threads also the thread bound. The
     * relay claims ahead of the slots into a hand-off queue (1.6.0) as deep as they start within
     * about a second, at most {@code batch-size} rows (1.9.0); a row that waited there a tenth of
     * its lease or longer is leased again before its send. Default 8.
     */
    @Positive private int maxInFlight = 8;

    /**
     * How many consecutive due rows of one ordering key one claim takes and one slot sends, in
     * {@code id} order (1.12.0): the key's head and up to {@code key-run - 1} rows behind it,
     * each sent once the one before is booked, every lease renewed in the booking before. The run
     * ends at the first row behind the head that is not due (backing off, held, its send lapsed);
     * a failed send ends it too, and the rows after it are released, due at once. Default 8: a key
     * holds one slot for at most eight sends in a row, while the other keys keep their turn. {@code
     * 1} takes one row of a key per claim, as up to 1.11.0. The rows of all runs of one claim never
     * exceed the claim's room, so with a full lane a run shrinks back to its head.
     */
    @Positive private int keyRun = 8;

    /** The slow-receiver limit ({@code opentmf.outbox.concurrent.slow-receiver.*}, 1.13.0). */
    @Valid private final SlowReceiver slowReceiver = new SlowReceiver();
  }

  /**
   * A receiver whose sends fail only after holding their send slot for long - it hangs, or it
   * answers its error late - may hold ONE of the pod's CONCURRENT slots, so its backlog does not
   * take the slots of the receivers that answer (1.13.0). Per pod and per receiver, for
   * publishers that name one ({@link org.opentmf.outbox.OutboxPublisher#receiver}: the library's
   * HTTP publisher names the address's origin, its Kafka publisher none). The rows over the limit
   * are not leased and not attempted: they stay due, in their key's order, and pay no attempt.
   * Every successful send to the receiver doubles the slots it may hold; with all of them the
   * limit is gone. A slow failure meanwhile puts it back to one.
   */
  @Getter
  @Setter
  public static class SlowReceiver {

    /**
     * Sends to one receiver in a row that failed slowly, with no successful send between them,
     * that limit it to one slot. 0 = never (the lane as up to 1.12.0). Default 3.
     */
    @PositiveOrZero private int afterFailures = 3;

    /**
     * How long a failed send held its slot to count as slow. A receiver that refuses at once
     * holds no slot and is never limited. Default 1s.
     */
    @NotNull private Duration slowerThan = Duration.ofSeconds(1);
  }
}
