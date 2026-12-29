package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.opentmf.outbox.OutboxPriority;
import org.opentmf.outbox.OutboxPublisher.Lane;
import org.opentmf.outbox.internal.OutboxEventRepository.LaneCounts;
import org.opentmf.outbox.internal.OutboxEventRepository.LaneSince;
import org.opentmf.outbox.internal.OutboxNameMetrics.KindRows;

/**
 * The figures by name: every kind's rows under the name that lists it, all others under {@code
 * other}; read after today's gauges and failing alone.
 */
class OutboxNameMetricsTests {

  private static final Map<String, List<String>> NAMES =
      Map.of("orders", List.of("productOrder", "serviceOrder"), "print", List.of("document"));

  private final OutboxEventRepository repository = mock(OutboxEventRepository.class);
  private final OutboxNameMetrics.Reading reading = mock(OutboxNameMetrics.Reading.class);
  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
  private final OutboxClock clock = OutboxClock.system();
  private final OutboxMetrics metrics =
      new OutboxMetrics(registry, repository, Duration.ofSeconds(15));

  @BeforeEach
  void threeOrderedRowsAndTwoConcurrentOnesAreOpen() {
    LaneCounts open = mock(LaneCounts.class);
    when(open.getOrdered()).thenReturn(3L);
    when(open.getConcurrent()).thenReturn(2L);
    when(repository.countOpenNotParked()).thenReturn(open);
    when(repository.countParked()).thenReturn(mock(LaneCounts.class));
    when(repository.countInFlight(any())).thenReturn(mock(LaneCounts.class));
    when(repository.findOldestOpenSince()).thenReturn(mock(LaneSince.class));
  }

  private OutboxNameMetrics named(boolean byClass) {
    OutboxNameMetrics names = new OutboxNameMetrics(registry, NAMES, byClass, reading, clock);
    metrics.byName(names);
    return names;
  }

  private double gauge(String meter, String name) {
    return registry.get(meter).tag(OutboxNameMetrics.TAG_NAME, name).gauge().value();
  }

  private double gauge(String meter, String name, String priority) {
    return registry
        .get(meter)
        .tag(OutboxNameMetrics.TAG_NAME, name)
        .tag(OutboxMetrics.TAG_PRIORITY, priority)
        .gauge()
        .value();
  }

  private double pendingOrdered() {
    return registry
        .get(OutboxMetrics.PENDING)
        .tag(OutboxMetrics.TAG_LANE, "ordered")
        .gauge()
        .value();
  }

  @Test
  void withoutNames_noMeterByNameExists_andARefreshReadsNone() {
    metrics.refresh();

    assertThat(registry.getMeters())
        .extracting(meter -> meter.getId().getName())
        .noneMatch(name -> name.startsWith("opentmf.outbox.name."));
    verifyNoInteractions(reading);
    assertThat(pendingOrdered()).isEqualTo(3);
  }

  @Test
  void everyMeter_isOneSeriesPerName_andOneForTheRest_readingNaNBeforeTheFirstRefresh() {
    named(false);

    for (String meter :
        List.of(
            OutboxNameMetrics.DUE,
            OutboxNameMetrics.HELD,
            OutboxNameMetrics.PARKED,
            OutboxNameMetrics.RELAY_LAG)) {
      assertThat(registry.find(meter).gauges())
          .as(meter)
          .allSatisfy(gauge -> assertThat(gauge.value()).isNaN())
          .extracting(gauge -> gauge.getId().getTag(OutboxNameMetrics.TAG_NAME))
          .containsExactlyInAnyOrder("orders", "print", "other");
    }
    assertThat(registry.find(OutboxNameMetrics.PRIORITY_DUE).gauges()).isEmpty();
    verifyNoInteractions(reading); // a scrape never reads the database
  }

  @Test
  void aRefresh_addsTheKindsOfAName_andPutsAKindNobodyListsUnderOther() {
    Instant now = clock.instant();
    when(reading.byKind(any(OffsetDateTime.class)))
        .thenReturn(
            List.of(
                new KindRows("productOrder", Lane.ORDERED, null, 4, 1, 2, now.minusSeconds(30)),
                new KindRows("serviceOrder", Lane.ORDERED, null, 5, 10, 20, now.minusSeconds(90)),
                new KindRows(null, Lane.ORDERED, null, 7, 0, 1, now.minusSeconds(10))));
    named(false);

    metrics.refresh();

    assertThat(gauge(OutboxNameMetrics.DUE, "orders")).isEqualTo(9);
    assertThat(gauge(OutboxNameMetrics.HELD, "orders")).isEqualTo(11);
    assertThat(gauge(OutboxNameMetrics.PARKED, "orders")).isEqualTo(22);
    assertThat(gauge(OutboxNameMetrics.RELAY_LAG, "orders")).isCloseTo(90, within(5d));
    assertThat(gauge(OutboxNameMetrics.DUE, "other")).isEqualTo(7);
    assertThat(gauge(OutboxNameMetrics.HELD, "other")).isZero();
    assertThat(gauge(OutboxNameMetrics.PARKED, "other")).isEqualTo(1);
    assertThat(gauge(OutboxNameMetrics.RELAY_LAG, "other")).isCloseTo(10, within(5d));
    // nothing open under the name: zero, not "no value"
    assertThat(gauge(OutboxNameMetrics.DUE, "print")).isZero();
    assertThat(gauge(OutboxNameMetrics.RELAY_LAG, "print")).isZero();
    verify(reading, never()).byKindAndClass(any()); // the classes are off
  }

  /** The lanes of a name and the name itself come from one reading: they can never disagree. */
  @Test
  void aRefresh_givesEachLaneOfAName_andTheNameTheirSum() {
    Instant now = clock.instant();
    when(reading.byKind(any(OffsetDateTime.class)))
        .thenReturn(
            List.of(
                new KindRows("productOrder", Lane.ORDERED, null, 4, 1, 2, now.minusSeconds(30)),
                new KindRows("serviceOrder", Lane.ORDERED, null, 1, 0, 0, now.minusSeconds(20)),
                new KindRows("productOrder", Lane.CONCURRENT, null, 5, 10, 20, null),
                new KindRows(null, Lane.CONCURRENT, null, 7, 0, 1, now.minusSeconds(90))));
    named(false);
    assertThat(registry.find(OutboxNameMetrics.LANE_DUE).gauges())
        .hasSize(6) // three names, two lanes
        .allSatisfy(gauge -> assertThat(gauge.value()).isNaN());

    metrics.refresh();

    assertThat(ofLane(OutboxNameMetrics.LANE_DUE, "orders", "ordered")).isEqualTo(5);
    assertThat(ofLane(OutboxNameMetrics.LANE_HELD, "orders", "ordered")).isEqualTo(1);
    assertThat(ofLane(OutboxNameMetrics.LANE_PARKED, "orders", "ordered")).isEqualTo(2);
    assertThat(ofLane(OutboxNameMetrics.LANE_RELAY_LAG, "orders", "ordered"))
        .isCloseTo(30, within(5d));
    assertThat(ofLane(OutboxNameMetrics.LANE_DUE, "orders", "concurrent")).isEqualTo(5);
    assertThat(ofLane(OutboxNameMetrics.LANE_HELD, "orders", "concurrent")).isEqualTo(10);
    assertThat(ofLane(OutboxNameMetrics.LANE_PARKED, "orders", "concurrent")).isEqualTo(20);
    assertThat(ofLane(OutboxNameMetrics.LANE_RELAY_LAG, "orders", "concurrent")).isZero();
    assertThat(ofLane(OutboxNameMetrics.LANE_DUE, "other", "ordered")).isZero();
    assertThat(ofLane(OutboxNameMetrics.LANE_RELAY_LAG, "other", "concurrent"))
        .isCloseTo(90, within(5d));
    assertThat(gauge(OutboxNameMetrics.DUE, "orders")).isEqualTo(10);
    assertThat(gauge(OutboxNameMetrics.HELD, "orders")).isEqualTo(11);
    assertThat(gauge(OutboxNameMetrics.PARKED, "orders")).isEqualTo(22);
    assertThat(gauge(OutboxNameMetrics.RELAY_LAG, "orders")).isCloseTo(30, within(5d));
    verify(reading).byKind(any(OffsetDateTime.class)); // one reading for both
  }

  private double ofLane(String meter, String name, String lane) {
    return registry
        .get(meter)
        .tags(OutboxNameMetrics.TAG_NAME, name, OutboxMetrics.TAG_LANE, lane)
        .gauge()
        .value();
  }

  @Test
  void aNameWithHeldRowsOnly_hasNoneDue_andDoesNotLag() {
    when(reading.byKind(any(OffsetDateTime.class)))
        .thenReturn(List.of(new KindRows("document", Lane.ORDERED, null, 0, 6, 0, null)));
    named(false);

    metrics.refresh();

    assertThat(gauge(OutboxNameMetrics.DUE, "print")).isZero();
    assertThat(gauge(OutboxNameMetrics.HELD, "print")).isEqualTo(6);
    assertThat(gauge(OutboxNameMetrics.RELAY_LAG, "print")).isZero();
  }

  /** Its index is gone: the figures of the last reading would be stale, so none is shown. */
  @Test
  void unknown_clearsWhatTheLastReadingFound() {
    when(reading.byKind(any(OffsetDateTime.class)))
        .thenReturn(
            List.of(new KindRows("document", Lane.ORDERED, null, 4, 6, 1, clock.instant())));
    OutboxNameMetrics names = named(false);
    names.refresh();
    assertThat(gauge(OutboxNameMetrics.DUE, "print")).isEqualTo(4);

    names.unknown();

    assertThat(gauge(OutboxNameMetrics.DUE, "print")).isNaN();
    assertThat(gauge(OutboxNameMetrics.RELAY_LAG, "print")).isNaN();
  }

  @Test
  void theLag_isNeverNegative_andGrowsBetweenRefreshes() {
    Instant since = clock.instant().plusSeconds(60);
    when(reading.byKind(any(OffsetDateTime.class)))
        .thenReturn(List.of(new KindRows("document", Lane.ORDERED, null, 1, 0, 0, since)));
    named(false);
    metrics.refresh();
    assertThat(gauge(OutboxNameMetrics.RELAY_LAG, "print")).isZero();

    when(reading.byKind(any(OffsetDateTime.class)))
        .thenReturn(
            List.of(
                new KindRows(
                    "document", Lane.ORDERED, null, 1, 0, 0, clock.instant().minusSeconds(5))));
    metrics.refresh();
    Gauge lag =
        registry
            .get(OutboxNameMetrics.RELAY_LAG)
            .tag(OutboxNameMetrics.TAG_NAME, "print")
            .gauge();
    double first = lag.value();
    clearInvocations(reading);
    await()
        .atMost(Duration.ofSeconds(5))
        .until(() -> lag.value() > first);
    verifyNoInteractions(reading);
  }

  @Test
  void withTheClassesOn_theSameFigures_byNameAndClass() {
    Instant now = clock.instant();
    when(reading.byKind(any(OffsetDateTime.class))).thenReturn(List.of());
    when(reading.byKindAndClass(any(OffsetDateTime.class)))
        .thenReturn(
            List.of(
                new KindRows(
                    "productOrder", null, OutboxPriority.HIGH, 1, 2, 3, now.minusSeconds(20)),
                new KindRows("serviceOrder", null, OutboxPriority.HIGH, 10, 20, 30, null),
                new KindRows(
                    "productOrder", null, OutboxPriority.LOW, 5, 0, 0, now.minusSeconds(40)),
                new KindRows(null, null, OutboxPriority.NORMAL, 8, 0, 0, now.minusSeconds(60))));
    named(true);
    assertThat(registry.find(OutboxNameMetrics.PRIORITY_DUE).gauges()).hasSize(9);
    assertThat(gauge(OutboxNameMetrics.PRIORITY_DUE, "print", "low")).isNaN();

    metrics.refresh();

    assertThat(gauge(OutboxNameMetrics.PRIORITY_DUE, "orders", "high")).isEqualTo(11);
    assertThat(gauge(OutboxNameMetrics.PRIORITY_HELD, "orders", "high")).isEqualTo(22);
    assertThat(gauge(OutboxNameMetrics.PRIORITY_PARKED, "orders", "high")).isEqualTo(33);
    assertThat(gauge(OutboxNameMetrics.PRIORITY_RELAY_LAG, "orders", "high"))
        .isCloseTo(20, within(5d));
    assertThat(gauge(OutboxNameMetrics.PRIORITY_DUE, "orders", "low")).isEqualTo(5);
    assertThat(gauge(OutboxNameMetrics.PRIORITY_DUE, "orders", "normal")).isZero();
    assertThat(gauge(OutboxNameMetrics.PRIORITY_DUE, "other", "normal")).isEqualTo(8);
    assertThat(gauge(OutboxNameMetrics.PRIORITY_RELAY_LAG, "print", "low")).isZero();
    // the figures of both lanes are their own reading, never a sum of the classes
    assertThat(gauge(OutboxNameMetrics.DUE, "orders")).isZero();
  }

  @Test
  void aFailedReadingByName_readsNaN_andLeavesTodaysGaugesAsTheyAre() {
    when(reading.byKind(any(OffsetDateTime.class)))
        .thenReturn(List.of(new KindRows("document", Lane.ORDERED, null, 1, 0, 0, null)))
        .thenThrow(new IllegalStateException("canceling statement due to user request"))
        .thenReturn(List.of(new KindRows("document", Lane.ORDERED, null, 2, 0, 0, null)));
    named(false);
    metrics.refresh();
    assertThat(gauge(OutboxNameMetrics.DUE, "print")).isEqualTo(1);

    metrics.refresh();

    assertThat(gauge(OutboxNameMetrics.DUE, "print")).isNaN();
    assertThat(gauge(OutboxNameMetrics.RELAY_LAG, "print")).isNaN();
    assertThat(pendingOrdered()).isEqualTo(3);
    assertThat(registry.get(OutboxMetrics.METRICS_AGE).gauge().value()).isLessThan(5);

    metrics.refresh();
    assertThat(gauge(OutboxNameMetrics.DUE, "print")).isEqualTo(2);
  }

  @Test
  void aFailedRefreshOfTodaysGauges_doesNotStopTheReadingByName() {
    when(repository.countParked()).thenThrow(new IllegalStateException("no answer"));
    when(reading.byKind(any(OffsetDateTime.class)))
        .thenReturn(List.of(new KindRows("document", Lane.ORDERED, null, 1, 0, 0, null)));
    named(false);

    metrics.refresh();

    assertThat(pendingOrdered()).isNaN();
    assertThat(gauge(OutboxNameMetrics.DUE, "print")).isEqualTo(1);
  }
}
