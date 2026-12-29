package org.opentmf.outbox.internal;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.opentmf.outbox.OutboxPriority;
import org.opentmf.outbox.OutboxProperties;
import org.opentmf.outbox.OutboxPublisher.Lane;

/**
 * The meters by NAME ({@code opentmf.outbox.names}, 1.13.0): how many rows wait, are held and are
 * parked, and how long the oldest due row has waited, for each name a service gives to a group of
 * {@code aggregate_type}s - and for {@code other}, every row whose kind no name lists. A name comes
 * from the configuration only, never from a row, so the number of series is fixed at the start.
 *
 * <p>Meters of their own beside the ones by lane, there only with names configured; every series
 * exists from the start. {@code opentmf.outbox.name.*} count both lanes, {@code
 * opentmf.outbox.name.lane.*} (1.14.0) give the same figures of the same reading by name and lane,
 * so the two lanes of a name are always its whole; with the priority classes
 * on, {@code opentmf.outbox.name.priority.*} give the same figures by name and class for the
 * CONCURRENT lane, the only one whose claim reads a class.
 *
 * <p>{@link OutboxMetrics#refresh} has them read after its own gauges. A reading that fails, or
 * runs into its time limit, leaves NaN here until the next one succeeds, and touches no other
 * gauge. A scrape reads the last values and never the database.
 */
@Slf4j
class OutboxNameMetrics {

  static final String DUE = "opentmf.outbox.name.due";
  static final String HELD = "opentmf.outbox.name.held";
  static final String PARKED = "opentmf.outbox.name.parked";
  static final String RELAY_LAG = "opentmf.outbox.name.relay-lag";
  static final String LANE_DUE = "opentmf.outbox.name.lane.due";
  static final String LANE_HELD = "opentmf.outbox.name.lane.held";
  static final String LANE_PARKED = "opentmf.outbox.name.lane.parked";
  static final String LANE_RELAY_LAG = "opentmf.outbox.name.lane.relay-lag";
  static final String PRIORITY_DUE = "opentmf.outbox.name.priority.due";
  static final String PRIORITY_HELD = "opentmf.outbox.name.priority.held";
  static final String PRIORITY_PARKED = "opentmf.outbox.name.priority.parked";
  static final String PRIORITY_RELAY_LAG = "opentmf.outbox.name.priority.relay-lag";
  static final String TAG_NAME = "name";

  /**
   * One kind's open rows.
   *
   * @param kind the {@code aggregate_type}; null = the rows of every kind that is not listed
   * @param lane the lane, null in a reading by class (CONCURRENT rows only)
   * @param priority the class, null in a reading that is not by class
   * @param due rows deliverable now that are not parked
   * @param held rows not deliverable yet: a hold or a backoff that has not passed
   * @param dueSince the instant the oldest due row became deliverable; null without one
   */
  record KindRows(
      String kind,
      Lane lane,
      OutboxPriority priority,
      long due,
      long held,
      long parked,
      Instant dueSince) {}

  /** Reads the open rows of the listed kinds, and of all others together, from the database. */
  interface Reading {

    /** The rows of both lanes, by kind and lane. */
    List<KindRows> byKind(OffsetDateTime now);

    /** The CONCURRENT lane's rows, by kind and class. */
    List<KindRows> byKindAndClass(OffsetDateTime now);
  }

  /** One series: a name with its lane, or its class, or neither - the name's both lanes. */
  private record Key(String name, Lane lane, OutboxPriority priority) {}

  /** One series' last values; {@code dueSince} null = no due row. */
  private record Values(double due, double held, double parked, Instant dueSince) {

    static final Values NONE = new Values(0, 0, 0, null);
    static final Values UNKNOWN = new Values(Double.NaN, Double.NaN, Double.NaN, null);

    Values plus(Values more) {
      return new Values(
          due + more.due,
          held + more.held,
          parked + more.parked,
          earlier(dueSince, more.dueSince));
    }

    private static Instant earlier(Instant one, Instant other) {
      if (one == null || other == null) {
        return one == null ? other : one;
      }
      return one.isBefore(other) ? one : other;
    }
  }

  private final Map<String, String> nameOfKind = new HashMap<>();
  private final boolean byClass;
  private final Reading reading;
  private final OutboxClock clock;

  /** The last values by series; null = not known: every gauge reads NaN. */
  private final AtomicReference<Map<Key, Values>> last = new AtomicReference<>();

  /**
   * Registers every series.
   *
   * @param names each name with the kinds it lists, as validated by {@code OutboxProperties}
   * @param byClass whether the priority classes are switched on
   */
  OutboxNameMetrics(
      MeterRegistry registry,
      Map<String, List<String>> names,
      boolean byClass,
      Reading reading,
      OutboxClock clock) {
    this.byClass = byClass;
    this.reading = reading;
    this.clock = clock;
    names.forEach((name, kinds) -> kinds.forEach(kind -> nameOfKind.put(kind, name)));
    names.keySet().forEach(name -> register(registry, name));
    register(registry, OutboxProperties.OTHER_NAME);
  }

  private void register(MeterRegistry registry, String name) {
    Key both = new Key(name, null, null);
    Tags tags = Tags.of(TAG_NAME, name);
    gauge(registry, DUE, tags, () -> of(both).due(), "Outbox rows due now, not parked");
    gauge(registry, HELD, tags, () -> of(both).held(), "Outbox rows held or backing off");
    gauge(registry, PARKED, tags, () -> of(both).parked(), "Outbox rows parked");
    lag(registry, RELAY_LAG, tags, both);
    for (Lane lane : Lane.values()) {
      Key key = new Key(name, lane, null);
      Tags laneTags = tags.and(OutboxMetrics.TAG_LANE, OutboxMetrics.laneTag(lane));
      gauge(
          registry,
          LANE_DUE,
          laneTags,
          () -> of(key).due(),
          "Outbox rows of the lane due now, not parked");
      gauge(
          registry,
          LANE_HELD,
          laneTags,
          () -> of(key).held(),
          "Outbox rows of the lane held or backing off");
      gauge(
          registry,
          LANE_PARKED,
          laneTags,
          () -> of(key).parked(),
          "Outbox rows of the lane parked");
      lag(registry, LANE_RELAY_LAG, laneTags, key);
    }
    if (!byClass) {
      return;
    }
    for (OutboxPriority priority : OutboxPriority.values()) {
      Key key = new Key(name, null, priority);
      Tags classTags = tags.and(OutboxMetrics.TAG_PRIORITY, OutboxMetrics.priorityTag(priority));
      gauge(
          registry,
          PRIORITY_DUE,
          classTags,
          () -> of(key).due(),
          "CONCURRENT outbox rows of the class due now, not parked");
      gauge(
          registry,
          PRIORITY_HELD,
          classTags,
          () -> of(key).held(),
          "CONCURRENT outbox rows of the class held or backing off");
      gauge(
          registry,
          PRIORITY_PARKED,
          classTags,
          () -> of(key).parked(),
          "CONCURRENT outbox rows of the class parked");
      lag(registry, PRIORITY_RELAY_LAG, classTags, key);
    }
  }

  private static void gauge(
      MeterRegistry registry, String meter, Tags tags, Supplier<Number> value, String text) {
    Gauge.builder(meter, value).tags(tags).description(text).register(registry);
  }

  private void lag(MeterRegistry registry, String meter, Tags tags, Key key) {
    Gauge.builder(meter, () -> lagSeconds(key))
        .tags(tags)
        .baseUnit("seconds")
        .description("How long the oldest due row that is not parked has been deliverable")
        .register(registry);
  }

  /** Reads the figures again; a failure leaves NaN and goes no further. */
  void refresh() {
    try {
      OffsetDateTime now = clock.now();
      Map<Key, Values> values = new HashMap<>();
      add(values, reading.byKind(now));
      if (byClass) {
        add(values, reading.byKindAndClass(now));
      }
      last.set(values);
    } catch (RuntimeException ex) {
      last.set(null);
      log.warn(
          "Outbox gauges by name not refreshed - they read NaN until the next refresh; the other"
              + " outbox gauges are not affected",
          ex);
    }
  }

  /** Nothing is read while the index does not stand: every gauge reads NaN. */
  void unknown() {
    last.set(null);
  }

  private void add(Map<Key, Values> values, List<KindRows> rows) {
    for (KindRows row : rows) {
      String name = nameOfKind.getOrDefault(row.kind(), OutboxProperties.OTHER_NAME);
      Values counted = new Values(row.due(), row.held(), row.parked(), row.dueSince());
      values.merge(new Key(name, row.lane(), row.priority()), counted, Values::plus);
      if (row.lane() != null) { // the figure of both lanes is their sum, of the same reading
        values.merge(new Key(name, null, null), counted, Values::plus);
      }
    }
  }

  private Values of(Key key) {
    Map<Key, Values> values = last.get();
    return values == null ? Values.UNKNOWN : values.getOrDefault(key, Values.NONE);
  }

  /** As of NOW, so it keeps growing between refreshes; 0 without a due row, NaN when not known. */
  private double lagSeconds(Key key) {
    Values values = of(key);
    if (Double.isNaN(values.due())) {
      return Double.NaN;
    }
    return values.dueSince() == null
        ? 0d
        : Math.max(0d, Duration.between(values.dueSince(), clock.instant()).toMillis() / 1000d);
  }
}
