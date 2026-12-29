package org.opentmf.outbox.internal;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import lombok.extern.slf4j.Slf4j;
import org.opentmf.outbox.OutboxPriority;
import org.opentmf.outbox.OutboxPublisher.Lane;
import org.opentmf.outbox.internal.OutboxEventRepository.ClassCounts;
import org.opentmf.outbox.internal.OutboxEventRepository.ClassSince;
import org.opentmf.outbox.internal.OutboxEventRepository.LaneCounts;
import org.opentmf.outbox.internal.OutboxEventRepository.LaneSince;
import org.opentmf.outbox.internal.OutboxOptInIndexes.Feature;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.event.EventListener;

/**
 * The outbox meter family under the LIBRARY-STABLE names ({@code opentmf.outbox.*}
 * - one name across every consumer; the emitting service is distinguished by the registry's
 * common tags / scrape identity, never by a per-service metric prefix):
 *
 * <p>The four row gauges carry a {@code lane} tag (1.4.0), {@code ordered} or {@code concurrent} -
 * the lane the row was stamped with at append, a row stamped before 1.3.0 counting as ordered.
 * Each gauge is two series; {@code sum without (lane)} is the 1.3.0 value.
 *
 * <ul>
 *   <li>{@code opentmf.outbox.pending} - gauge by {@code lane}, rows not yet relayed nor
 *       cancelled (held, parked and in-flight rows included)
 *   <li>{@code opentmf.outbox.in-flight} - gauge by {@code lane}, pending rows under a live
 *       lease: claimed by a relay (any pod) whose send has not been booked yet (1.3.0)
 *   <li>{@code opentmf.outbox.parked} - gauge by {@code lane}, alert when above 0
 *   <li>{@code opentmf.outbox.relay-lag} - gauge by {@code lane}, how long the lane's oldest
 *       RELEASED pending row has been deliverable (seconds) - a held row is not lagging until
 *       its hold passes
 *   <li>{@code opentmf.outbox.metrics-age} - gauge, seconds since the last SUCCESSFUL refresh of
 *       the gauges above (NaN before the first) - alert when it exceeds a few refresh periods;
 *       one series, no lane
 *   <li>{@code opentmf.outbox.claims.paused} - gauge by {@code transport}, 1 while this pod's
 *       claims of the transport's rows are paused after failed sends in a row (1.11.0, {@code
 *       claim-pause}), else 0 - read in this pod, no database; one series per transport a
 *       publisher names, from its first pause; alert when it stays 1
 *   <li>{@code opentmf.outbox.receivers.limited} - gauge, how many receivers this pod holds to
 *       one CONCURRENT send slot after sends in a row that failed slowly (1.13.0, {@code
 *       concurrent.slow-receiver}) - read in this pod, no database; 0 while every receiver
 *       answers; alert when it stays above 0
 *   <li>{@code opentmf.outbox.relay.running} - gauge, 1 while this pod's relay runs, else 0 - read
 *       in this pod, no database; alert when it reads 0 in a running service (1.12.0: a relay that
 *       was stopped and is not running again)
 *   <li>{@code opentmf.outbox.relayed} - counter by {@code destination} (closed tag set)
 *   <li>{@code opentmf.outbox.dropped} - counter by {@code destination}: rows given up by a
 *       publisher's DROP policy (never delivered, forensics kept)
 *   <li>{@code opentmf.outbox.attempts} - summary, delivery attempts a relayed row took
 *   <li>{@code opentmf.outbox.failed} - counter by {@code lane} and {@code outcome} ({@code retry},
 *       {@code parked}, {@code dropped}): failed attempts, by what became of the row (1.14.0)
 *   <li>{@code opentmf.outbox.wait} - timer by {@code lane}: from the instant a row became
 *       deliverable to the start of the send that relayed it at its first attempt (1.14.0)
 *   <li>{@code opentmf.outbox.send-slots.busy} / {@code .max} - gauges: the CONCURRENT lane's send
 *       slots taken in this pod, and how many it has - read in this pod, no database (1.14.0)
 *   <li>{@code opentmf.outbox.pruned} - counter by {@code state} ({@code relayed} / {@code
 *       cancelled}: the kind of row the retention prune deleted, not an outcome of the prune),
 *       incremented by every batch that committed (1.12.0) - so the rows a call deleted are
 *       counted even when a later batch of the call fails
 * </ul>
 *
 * <p><strong>A scrape never touches the database (1.3.0).</strong> The gauges read the last
 * SNAPSHOT, which a daemon thread ({@code opentmf-outbox-metrics}) refreshes every
 * {@code opentmf.outbox.metrics-refresh} (default 15s; the first refresh runs at start). Up to
 * 1.2.1 every scrape ran the three gauge queries and, on a multi-million-row table, one scrape
 * outlasted the scrape timeout. Before the first refresh, and after a failed one, the gauges read
 * NaN - "no value", never a misleading zero. {@code relay-lag} is computed at READ time from the
 * oldest open row's instant, so it keeps growing between refreshes.
 */
@Slf4j
class OutboxMetrics implements SmartLifecycle {

  static final String PENDING = "opentmf.outbox.pending";
  static final String PARKED = "opentmf.outbox.parked";
  static final String IN_FLIGHT = "opentmf.outbox.in-flight";
  static final String RELAY_LAG = "opentmf.outbox.relay-lag";
  static final String METRICS_AGE = "opentmf.outbox.metrics-age";
  static final String CLAIMS_PAUSED = "opentmf.outbox.claims.paused";
  private static final String SECONDS = "seconds";

  static final String RECEIVERS_LIMITED = "opentmf.outbox.receivers.limited";
  static final String RELAY_RUNNING = "opentmf.outbox.relay.running";
  static final String RELAYED = "opentmf.outbox.relayed";
  static final String DROPPED = "opentmf.outbox.dropped";
  static final String ATTEMPTS = "opentmf.outbox.attempts";
  static final String PRUNED = "opentmf.outbox.pruned";
  static final String FAILED = "opentmf.outbox.failed";
  static final String WAIT = "opentmf.outbox.wait";
  static final String SEND_SLOTS_BUSY = "opentmf.outbox.send-slots.busy";
  static final String SEND_SLOTS_MAX = "opentmf.outbox.send-slots.max";
  static final String TAG_DESTINATION = "destination";
  static final String TAG_LANE = "lane";
  static final String TAG_TRANSPORT = "transport";
  static final String TAG_STATE = "state";
  static final String TAG_OUTCOME = "outcome";

  /** What became of a row whose attempt failed: the {@code outcome} of {@link #FAILED}. */
  enum FailedOutcome {
    RETRY,
    PARKED,
    DROPPED
  }

  /** The meters by priority class (1.13.0): there only with the classes switched on. */
  static final String PRIORITY_PENDING = "opentmf.outbox.priority.pending";

  static final String PRIORITY_PARKED = "opentmf.outbox.priority.parked";
  static final String PRIORITY_IN_FLIGHT = "opentmf.outbox.priority.in-flight";
  static final String PRIORITY_RELAY_LAG = "opentmf.outbox.priority.relay-lag";
  static final String PRIORITY_RELAYED = "opentmf.outbox.priority.relayed";
  static final String PRIORITY_WAIT = "opentmf.outbox.priority.wait";
  static final String TAG_PRIORITY = "priority";

  /** One lane's last values; {@code null} instant = no open row in the lane. */
  record LaneValues(double pending, double parked, double inFlight, Instant openSince) {

    static final LaneValues UNKNOWN = new LaneValues(Double.NaN, Double.NaN, Double.NaN, null);
  }

  /**
   * The last values read from the database, per lane; {@code known} false = no successful
   * refresh yet (or the last one failed): every gauge reads NaN.
   */
  record Snapshot(boolean known, LaneValues ordered, LaneValues concurrent) {

    static final Snapshot NONE = new Snapshot(false, LaneValues.UNKNOWN, LaneValues.UNKNOWN);

    LaneValues of(Lane lane) {
      return lane == Lane.CONCURRENT ? concurrent : ordered;
    }
  }

  /**
   * The last values of the three priority classes, by class; {@code null} = not known (no
   * successful refresh yet, or the last one failed): every class gauge reads NaN.
   */
  private final AtomicReference<Map<OutboxPriority, LaneValues>> classes = new AtomicReference<>();

  /** Whether the classes are switched on: their meters exist, and a refresh reads them too. */
  private volatile boolean byClass;

  /** Whether the indexes of the features switched on stand; null = they do (no feature, a test). */
  private final AtomicReference<OutboxOptInIndexes> indexes = new AtomicReference<>();

  /** The meters by name, read after the gauges above; null without names. */
  private final AtomicReference<OutboxNameMetrics> byName = new AtomicReference<>();

  /** The parked rows by receiver, read last; null without receivers. */
  private final AtomicReference<OutboxReceiverMetrics> byReceiver = new AtomicReference<>();

  private final MeterRegistry registry;
  private final OutboxEventRepository repository;
  private final Duration refreshEvery;
  private final OutboxClock clock;
  private final AtomicReference<Snapshot> snapshot = new AtomicReference<>(Snapshot.NONE);
  private final AtomicReference<Instant> lastRefreshed = new AtomicReference<>();
  private final Map<String, AtomicBoolean> claimsPaused = new ConcurrentHashMap<>();
  private final AtomicInteger receiversLimited = new AtomicInteger();
  private final AtomicReference<ScheduledExecutorService> refresher = new AtomicReference<>();

  /** NEW until the first start or stop; STOPPED between runs; DESTROYED for good. */
  private enum State {
    NEW,
    RUNNING,
    STOPPED,
    DESTROYED
  }

  private volatile State state = State.NEW;

  /** How long a stop waits for a refresh in flight ({@code shutdown-join}, 1.12.0). */
  private Duration shutdownJoin = Duration.ofSeconds(5);

  OutboxMetrics(MeterRegistry registry, OutboxEventRepository repository, Duration refreshEvery) {
    this(registry, repository, refreshEvery, OutboxClock.system());
  }

  OutboxMetrics(
      MeterRegistry registry,
      OutboxEventRepository repository,
      Duration refreshEvery,
      OutboxClock clock) {
    this.registry = registry;
    this.repository = repository;
    this.refreshEvery = refreshEvery;
    this.clock = clock;
    for (Lane lane : Lane.values()) {
      String tag = laneTag(lane);
      Gauge.builder(PENDING, this, m -> m.snapshot.get().of(lane).pending())
          .tag(TAG_LANE, tag)
          .description("Outbox rows not yet relayed nor cancelled (pending, in-flight included)")
          .register(registry);
      Gauge.builder(PARKED, this, m -> m.snapshot.get().of(lane).parked())
          .tag(TAG_LANE, tag)
          .description("Outbox rows parked (delivery budget exhausted) - alert when > 0")
          .register(registry);
      Gauge.builder(IN_FLIGHT, this, m -> m.snapshot.get().of(lane).inFlight())
          .tag(TAG_LANE, tag)
          .description("Outbox rows claimed by a live lease whose send is not booked yet")
          .register(registry);
      Gauge.builder(RELAY_LAG, this, m -> m.relayLagSeconds(lane))
          .tag(TAG_LANE, tag)
          .baseUnit(SECONDS)
          .description("How long the lane's oldest released pending row has been deliverable")
          .register(registry);
      for (FailedOutcome outcome : FailedOutcome.values()) {
        failed(lane, outcome); // every series from the start, as those of the prune
      }
      waitIn(lane);
    }
    Gauge.builder(METRICS_AGE, this, OutboxMetrics::metricsAgeSeconds)
        .baseUnit(SECONDS)
        .description("Seconds since the outbox gauges were last refreshed successfully")
        .register(registry);
    Gauge.builder(RECEIVERS_LIMITED, receiversLimited, AtomicInteger::get)
        .description(
            "Receivers this pod holds to one CONCURRENT send slot after slow failures in a row")
        .register(registry);
    for (String rowState : new String[] {OutboxPruned.RELAYED, OutboxPruned.CANCELLED}) {
      pruned(rowState); // both series from the start: a dashboard reads 0, not "no data"
    }
  }

  /**
   * Switches the meters BY PRIORITY CLASS on ({@code opentmf.outbox.priority.enabled}, 1.13.0):
   * four gauges, a counter and a timer per class, tagged {@code priority} = {@code high}, {@code
   * normal}, {@code low}. They count the CONCURRENT lane's rows only - the lane the classes are
   * read on - each row in its OWN class, so they are never the whole table; the meters by lane
   * keep their names, tags and values. Every series is there from the start: a dashboard reads 0,
   * not "no data".
   */
  void byPriorityClass() {
    byClass = true;
    for (OutboxPriority priority : OutboxPriority.values()) {
      String tag = priorityTag(priority);
      Gauge.builder(PRIORITY_PENDING, this, m -> m.ofClass(priority).pending())
          .tag(TAG_PRIORITY, tag)
          .description(
              "CONCURRENT outbox rows of the class not yet relayed nor cancelled (parked and"
                  + " in-flight included)")
          .register(registry);
      Gauge.builder(PRIORITY_PARKED, this, m -> m.ofClass(priority).parked())
          .tag(TAG_PRIORITY, tag)
          .description("CONCURRENT outbox rows of the class parked")
          .register(registry);
      Gauge.builder(PRIORITY_IN_FLIGHT, this, m -> m.ofClass(priority).inFlight())
          .tag(TAG_PRIORITY, tag)
          .description("CONCURRENT outbox rows of the class under a live lease, not booked yet")
          .register(registry);
      Gauge.builder(PRIORITY_RELAY_LAG, this, m -> m.relayLagSeconds(priority))
          .tag(TAG_PRIORITY, tag)
          .baseUnit(SECONDS)
          .description(
              "How long the class's oldest pending CONCURRENT row that is not parked has been"
                  + " deliverable - it grows while the class is not served")
          .register(registry);
      relayedOfClass(priority);
      waitOfClass(priority);
    }
  }

  /** Has every refresh look at the indexes first, and read only what they serve (1.13.0). */
  void lookAt(OutboxOptInIndexes optInIndexes) {
    indexes.set(optInIndexes);
  }

  /** Has every refresh read the figures by name too, after its own ({@code names}, 1.13.0). */
  void byName(OutboxNameMetrics names) {
    byName.set(names);
  }

  /** Has every refresh count the parked rows by receiver too, last ({@code receivers}, 1.14.0). */
  void byReceiver(OutboxReceiverMetrics receivers) {
    byReceiver.set(receivers);
  }

  private Counter relayedOfClass(OutboxPriority priority) {
    return Counter.builder(PRIORITY_RELAYED)
        .tag(TAG_PRIORITY, priorityTag(priority))
        .description("CONCURRENT outbox rows of the class relayed")
        .register(registry);
  }

  private Timer waitOfClass(OutboxPriority priority) {
    return Timer.builder(PRIORITY_WAIT)
        .tag(TAG_PRIORITY, priorityTag(priority))
        .description(
            "From the instant a CONCURRENT row of the class became deliverable to the start of the"
                + " send that relayed it, for rows relayed at their first attempt")
        .register(registry);
  }

  /** How long a stop waits for a refresh in flight ({@code shutdown-join}). */
  void shutdownJoin(Duration join) {
    this.shutdownJoin = join;
  }

  /** Registers {@code opentmf.outbox.relay.running}: 1 while {@code relay} runs, else 0. */
  void watchRelay(SmartLifecycle relay) {
    Gauge.builder(RELAY_RUNNING, relay, r -> r.isRunning() ? 1d : 0d)
        .description("1 while this pod's outbox relay runs - alert when 0 in a running service")
        .register(registry);
  }

  /** Registers the CONCURRENT lane's send slots: how many are taken, and how many it has. */
  void watchSendSlots(OutboxConcurrentLane lane) {
    Gauge.builder(SEND_SLOTS_BUSY, lane, OutboxConcurrentLane::busy)
        .description("Send slots of this pod's CONCURRENT lane that are taken")
        .register(registry);
    Gauge.builder(SEND_SLOTS_MAX, lane, OutboxConcurrentLane::maxInFlight)
        .description("Send slots of this pod's CONCURRENT lane (concurrent.max-in-flight)")
        .register(registry);
  }

  private Counter failed(Lane lane, FailedOutcome outcome) {
    return Counter.builder(FAILED)
        .tag(TAG_LANE, laneTag(lane))
        .tag(TAG_OUTCOME, outcome.name().toLowerCase(Locale.ROOT))
        .description("Failed attempts this pod booked, by what became of the row")
        .register(registry);
  }

  private Timer waitIn(Lane lane) {
    return Timer.builder(WAIT)
        .tag(TAG_LANE, laneTag(lane))
        .description(
            "From the instant a row became deliverable to the start of the send that relayed it,"
                + " for rows relayed at their first attempt")
        .register(registry);
  }

  /**
   * Starts the refresher: the first refresh now, then every {@code metrics-refresh}. A {@link
   * SmartLifecycle} in the relay's phase (1.12.0; a {@code @PostConstruct} up to 1.11.0). Again
   * after a stop, on a new thread, once the previous one has ended (the relay's rule,
   * OUTBOX-RELAY-RESTARTS-AFTER-A-STOP-1); refused, with an ERROR, while it still runs and after
   * the bean's destruction.
   */
  @Override
  public synchronized void start() {
    if (state == State.RUNNING) {
      return;
    }
    if (state == State.DESTROYED) {
      log.error("Outbox gauges' refresher NOT started - it was destroyed");
      return;
    }
    ScheduledExecutorService previous = refresher.get();
    if (previous != null && !previous.isTerminated()) {
      log.error(
          "Outbox gauges' refresher NOT restarted - its previous thread (opentmf-outbox-metrics)"
              + " still runs a query that ignored the stop's interrupt; metrics-age grows until a"
              + " later start finds it ended");
      return;
    }
    state = State.RUNNING;
    ScheduledExecutorService started =
        Executors.newSingleThreadScheduledExecutor(
            runnable -> {
              Thread thread = new Thread(runnable, "opentmf-outbox-metrics");
              thread.setDaemon(true);
              return thread;
            });
    started.scheduleWithFixedDelay(
        this::refresh, 0, refreshEvery.toMillis(), TimeUnit.MILLISECONDS);
    refresher.set(started);
  }

  @Override
  public boolean isRunning() {
    return state == State.RUNNING;
  }

  @Override
  public int getPhase() {
    return OutboxRelay.PHASE;
  }

  /**
   * Stops the refresher in the context's lifecycle stop, before the DataSource is destroyed, and
   * waits up to {@code shutdown-join} for a refresh in flight - its queries and their connection
   * (1.12.0: up to 1.11.0 it returned at once and a query in flight went on while the pool closed).
   * Once per run; {@link #destroy} is the safety net of a context that never ran its lifecycle
   * stop.
   */
  @Override
  public synchronized void stop() {
    if (state == State.STOPPED || state == State.DESTROYED) {
      return;
    }
    state = State.STOPPED;
    ScheduledExecutorService current = refresher.get();
    if (current == null) {
      return;
    }
    current.shutdown(); // no refresh from now on; the one in flight ends
    if (!OutboxStops.awaitUntil(current, System.nanoTime() + shutdownJoin.toNanos())) {
      current.shutdownNow();
      log.warn(
          "Outbox gauges' refresher still running after the shutdown join ({}) - a query that"
              + " ignores interrupts",
          shutdownJoin);
    }
  }

  /** The bean's destruction: the stop, if the lifecycle never ran it - and the end. */
  @PreDestroy
  synchronized void destroy() {
    stop();
    state = State.DESTROYED;
  }

  /**
   * Re-reads the gauge values - four indexed queries over the OPEN rows only, each answering
   * both lanes in one statement and each with a 5 s
   * query timeout, so a database that does not answer becomes a FAILED refresh rather than a
   * stuck one. A failure leaves NaN (no value) until the next refresh succeeds, never reaches a
   * scrape, and lets {@code metrics-age} keep growing. The figures by name are read after these,
   * then the parked rows by receiver, whatever became of the ones before; each fails alone.
   */
  void refresh() {
    OutboxOptInIndexes optIns = indexes.get();
    if (optIns != null) {
      optIns.look();
    }
    refreshLanesAndClasses();
    refreshNames();
    OutboxReceiverMetrics receivers = byReceiver.get();
    if (receivers != null) {
      receivers.refresh();
    }
  }

  private void refreshNames() {
    OutboxNameMetrics names = byName.get();
    if (names == null) {
      return;
    }
    if (stand(Feature.NAMES)) {
      names.refresh();
    } else {
      names.unknown();
    }
  }

  private boolean stand(Feature feature) {
    OutboxOptInIndexes optIns = indexes.get();
    return optIns == null || optIns.stand(feature);
  }

  private void refreshLanesAndClasses() {
    try {
      LaneCounts parked = repository.countParked();
      LaneCounts openNotParked = repository.countOpenNotParked();
      LaneCounts inFlight = repository.countInFlight(clock.now());
      LaneSince openSince = repository.findOldestOpenSince();
      snapshot.set(
          new Snapshot(
              true,
              new LaneValues(
                  (double) openNotParked.getOrdered() + parked.getOrdered(),
                  parked.getOrdered(),
                  inFlight.getOrdered(),
                  openSince.getOrdered()),
              new LaneValues(
                  (double) openNotParked.getConcurrent() + parked.getConcurrent(),
                  parked.getConcurrent(),
                  inFlight.getConcurrent(),
                  openSince.getConcurrent())));
      classes.set(byClass && stand(Feature.PRIORITY) ? readClasses() : null);
      lastRefreshed.set(Instant.now());
    } catch (RuntimeException ex) {
      snapshot.set(Snapshot.NONE);
      classes.set(null);
      log.warn("Outbox gauges not refreshed - they read NaN until the next refresh", ex);
    }
  }

  /** The three classes' values, read as the lanes' are: four bounded statements. */
  private Map<OutboxPriority, LaneValues> readClasses() {
    ClassCounts parked = repository.countParkedByClass();
    ClassCounts openNotParked = repository.countOpenNotParkedByClass();
    ClassCounts inFlight = repository.countInFlightByClass(clock.now());
    ClassSince openSince = repository.findOldestOpenSinceByClass();
    Map<OutboxPriority, LaneValues> values = new EnumMap<>(OutboxPriority.class);
    values.put(
        OutboxPriority.HIGH,
        new LaneValues(
            (double) openNotParked.getHigh() + parked.getHigh(),
            parked.getHigh(),
            inFlight.getHigh(),
            openSince.getHigh()));
    values.put(
        OutboxPriority.NORMAL,
        new LaneValues(
            (double) openNotParked.getNormal() + parked.getNormal(),
            parked.getNormal(),
            inFlight.getNormal(),
            openSince.getNormal()));
    values.put(
        OutboxPriority.LOW,
        new LaneValues(
            (double) openNotParked.getLow() + parked.getLow(),
            parked.getLow(),
            inFlight.getLow(),
            openSince.getLow()));
    return values;
  }

  private LaneValues ofClass(OutboxPriority priority) {
    Map<OutboxPriority, LaneValues> last = classes.get();
    return last == null ? LaneValues.UNKNOWN : last.get(priority);
  }

  /**
   * This pod's claims of {@code transport}'s rows paused or resumed (the claim pause, 1.11.0); its
   * gauge series is registered on the transport's first pause.
   */
  public void claimsPaused(String transport, boolean paused) {
    claimsPaused
        .computeIfAbsent(
            transport,
            name -> {
              AtomicBoolean flag = new AtomicBoolean();
              Gauge.builder(CLAIMS_PAUSED, flag, value -> value.get() ? 1d : 0d)
                  .tag(TAG_TRANSPORT, name)
                  .description("1 while this pod's claims of the transport's rows are paused")
                  .register(registry);
              return flag;
            })
        .set(paused);
  }

  /** How many receivers this pod limits to one send slot now (the slow-receiver limit, 1.13.0). */
  public void receiversLimited(int receivers) {
    receiversLimited.set(receivers);
  }

  /** Books one DROP exhaustion: the per-destination dropped counter (never the relayed one). */
  public void recordDropped(String destination) {
    registry.counter(DROPPED, TAG_DESTINATION, destination).increment();
  }

  /** Books one successful relay: increments the per-destination counter, records attempts. */
  public void recordRelayed(String destination, int attempts) {
    registry.counter(RELAYED, TAG_DESTINATION, destination).increment();
    registry.summary(ATTEMPTS).record(attempts);
  }

  /** Books one failed attempt of a row of {@code lane} - none stamped is ORDERED (1.14.0). */
  void recordFailed(Lane lane, FailedOutcome outcome) {
    failed(ofRow(lane), outcome).increment();
  }

  /**
   * Books how long a row relayed at its first attempt had been deliverable when its send started
   * (1.14.0).
   *
   * @param waited null for a row that was sent before: nothing is booked
   */
  void recordWait(Lane lane, Duration waited) {
    if (waited != null) {
      waitIn(ofRow(lane)).record(waited.isNegative() ? Duration.ZERO : waited);
    }
  }

  /** The lane a row belongs to: a row stamped with none (before 1.3.0) is the ORDERED lane's. */
  private static Lane ofRow(Lane stamped) {
    return stamped == null ? Lane.ORDERED : stamped;
  }

  /**
   * Books one relayed CONCURRENT row on its class's counter (1.13.0) - nothing while the classes
   * are switched off - and, for a row relayed at its first attempt, how long it had been
   * deliverable when the send that relayed it started.
   *
   * @param priority the row's own class; null is NORMAL
   * @param waited null for a row that was sent before: its wait is its backoff's, not the class's
   */
  public void recordRelayedOfClass(OutboxPriority priority, Duration waited) {
    if (!byClass) {
      return;
    }
    OutboxPriority own = priority == null ? OutboxPriority.NORMAL : priority;
    relayedOfClass(own).increment();
    if (waited != null) {
      waitOfClass(own).record(waited.isNegative() ? Duration.ZERO : waited);
    }
  }

  /** Books one committed prune batch: its rows, on the counter of their state (1.12.0). */
  @EventListener
  public void recordPruned(OutboxPruned batch) {
    pruned(batch.state()).increment(batch.rows());
  }

  private Counter pruned(String rowState) {
    return Counter.builder(PRUNED)
        .tag(TAG_STATE, rowState)
        .description("Outbox rows deleted by the retention prune, by the state they had")
        .register(registry);
  }

  /** Seconds since the last successful refresh; NaN before the first. */
  double metricsAgeSeconds() {
    Instant last = lastRefreshed.get();
    return last == null ? Double.NaN : Duration.between(last, Instant.now()).toMillis() / 1000d;
  }

  /** The {@code lane} tag value: {@code ordered} / {@code concurrent}. */
  static String laneTag(Lane lane) {
    return lane.name().toLowerCase(Locale.ROOT);
  }

  /** The {@code priority} tag value: {@code high} / {@code normal} / {@code low}. */
  static String priorityTag(OutboxPriority priority) {
    return priority.name().toLowerCase(Locale.ROOT);
  }

  /**
   * Seconds since the class's oldest open CONCURRENT row that is not parked became deliverable,
   * as of NOW; 0 when the class has none deliverable; NaN before the first refresh.
   */
  double relayLagSeconds(OutboxPriority priority) {
    Map<OutboxPriority, LaneValues> last = classes.get();
    if (last == null) {
      return Double.NaN;
    }
    Instant since = last.get(priority).openSince();
    if (since == null) {
      return 0d;
    }
    return Math.max(0d, Duration.between(since, clock.instant()).toMillis() / 1000d);
  }

  /**
   * Seconds since the lane's oldest open row became deliverable, as of NOW (no database read); 0
   * when no open row of the lane is deliverable yet; NaN before the first refresh.
   */
  double relayLagSeconds(Lane lane) {
    Snapshot last = snapshot.get();
    if (!last.known()) {
      return Double.NaN;
    }
    Instant since = last.of(lane).openSince();
    if (since == null) {
      return 0d;
    }
    return Math.max(0d, Duration.between(since, clock.instant()).toMillis() / 1000d);
  }
}
