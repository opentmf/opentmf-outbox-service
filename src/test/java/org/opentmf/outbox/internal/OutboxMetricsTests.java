package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.opentmf.outbox.OutboxPriority;
import org.opentmf.outbox.OutboxPublisher.Lane;
import org.opentmf.outbox.internal.OutboxEventRepository.ClassCounts;
import org.opentmf.outbox.internal.OutboxEventRepository.ClassSince;
import org.opentmf.outbox.internal.OutboxEventRepository.LaneCounts;
import org.opentmf.outbox.internal.OutboxEventRepository.LaneSince;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

/**
 * The gauge family: values from the last REFRESH (pending = open-not-parked + parked), relay-lag
 * computed at read time from the oldest open row's instant, NaN before the first refresh and
 * after a failed one - and a scrape never touches the database. Since 1.4.0 every row gauge is
 * two series by {@code lane}; {@code metrics-age} stays one.
 */
class OutboxMetricsTests {

  private static final String ORDERED = "ordered";
  private static final String CONCURRENT = "concurrent";

  private final OutboxEventRepository repository = mock(OutboxEventRepository.class);
  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
  private final OutboxMetrics metrics =
      new OutboxMetrics(registry, repository, Duration.ofSeconds(15));

  private static LaneCounts counts(long ordered, long concurrent) {
    return new LaneCounts() {
      @Override
      public long getOrdered() {
        return ordered;
      }

      @Override
      public long getConcurrent() {
        return concurrent;
      }
    };
  }

  private static LaneSince since(Instant ordered, Instant concurrent) {
    return new LaneSince() {
      @Override
      public Instant getOrdered() {
        return ordered;
      }

      @Override
      public Instant getConcurrent() {
        return concurrent;
      }
    };
  }

  /** An empty outbox, unless a test says otherwise. */
  @BeforeEach
  void anEmptyOutbox() {
    when(repository.countOpenNotParked()).thenReturn(counts(0, 0));
    when(repository.countParked()).thenReturn(counts(0, 0));
    when(repository.countInFlight(any(OffsetDateTime.class))).thenReturn(counts(0, 0));
    when(repository.findOldestOpenSince()).thenReturn(since(null, null));
  }

  private double gauge(String name, String lane) {
    return registry.get(name).tag(OutboxMetrics.TAG_LANE, lane).gauge().value();
  }

  private double gauge(String name) {
    return registry.get(name).gauge().value();
  }

  @Test
  void everyRowGauge_isOneSeriesPerLane_andMetricsAgeIsOne() {
    for (String name :
        List.of(
            OutboxMetrics.PENDING,
            OutboxMetrics.PARKED,
            OutboxMetrics.IN_FLIGHT,
            OutboxMetrics.RELAY_LAG)) {
      assertThat(registry.find(name).gauges())
          .as(name)
          .extracting(g -> g.getId().getTag(OutboxMetrics.TAG_LANE))
          .containsExactlyInAnyOrder(ORDERED, CONCURRENT);
    }
    assertThat(registry.find(OutboxMetrics.METRICS_AGE).gauges())
        .singleElement()
        .satisfies(g -> assertThat(g.getId().getTags()).isEmpty());
  }

  @Test
  void beforeTheFirstRefresh_theGaugesReadNaN_neverAMisleadingZero() {
    for (String lane : List.of(ORDERED, CONCURRENT)) {
      assertThat(gauge(OutboxMetrics.PENDING, lane)).isNaN();
      assertThat(gauge(OutboxMetrics.PARKED, lane)).isNaN();
      assertThat(gauge(OutboxMetrics.IN_FLIGHT, lane)).isNaN();
      assertThat(gauge(OutboxMetrics.RELAY_LAG, lane)).isNaN();
    }
    assertThat(gauge(OutboxMetrics.METRICS_AGE)).isNaN(); // never refreshed
  }

  @Test
  void theSnapshotsAge_restartsOnEverySuccess_andKeepsGrowingThroughFailures() throws Exception {
    metrics.refresh();
    assertThat(gauge(OutboxMetrics.METRICS_AGE)).isBetween(0d, 1d);

    when(repository.countParked()).thenThrow(new IllegalStateException("database gone"));
    assertThat(new CountDownLatch(1).await(1100, TimeUnit.MILLISECONDS)).isFalse(); // time passes
    metrics.refresh(); // fails: the values go NaN, the age does NOT restart

    assertThat(gauge(OutboxMetrics.PARKED, ORDERED)).isNaN();
    // bounded BOTH ways: ~1.1 s, in SECONDS (the millis-to-seconds division is load-bearing)
    assertThat(gauge(OutboxMetrics.METRICS_AGE)).isBetween(1d, 5d);
  }

  @Test
  void aRefresh_setsEachLanesGauges_pendingIncludesParked() {
    when(repository.countOpenNotParked()).thenReturn(counts(4, 40));
    when(repository.countParked()).thenReturn(counts(1, 10));
    when(repository.countInFlight(any(OffsetDateTime.class))).thenReturn(counts(1, 8));

    metrics.refresh();

    assertThat(gauge(OutboxMetrics.PENDING, ORDERED)).isEqualTo(5d);
    assertThat(gauge(OutboxMetrics.PENDING, CONCURRENT)).isEqualTo(50d);
    assertThat(gauge(OutboxMetrics.PARKED, ORDERED)).isEqualTo(1d);
    assertThat(gauge(OutboxMetrics.PARKED, CONCURRENT)).isEqualTo(10d);
    assertThat(gauge(OutboxMetrics.IN_FLIGHT, ORDERED)).isEqualTo(1d);
    assertThat(gauge(OutboxMetrics.IN_FLIGHT, CONCURRENT)).isEqualTo(8d);
    assertThat(gauge(OutboxMetrics.RELAY_LAG, ORDERED)).isZero(); // nothing open in either
    assertThat(gauge(OutboxMetrics.RELAY_LAG, CONCURRENT)).isZero();
  }

  @Test
  void relayLag_isEachLanesOldestOpenRowsAge_asOfReadTime_zeroWhileItIsHeld() {
    when(repository.findOldestOpenSince())
        .thenReturn(since(Instant.now().minusSeconds(90), Instant.now().minusSeconds(600)));
    metrics.refresh();
    // bounded BOTH ways: in SECONDS (the millis-to-seconds division is load-bearing), and the
    // slow CONCURRENT subscriber's lag does not leak into the ORDERED series
    assertThat(metrics.relayLagSeconds(Lane.ORDERED)).isBetween(85d, 95d);
    assertThat(metrics.relayLagSeconds(Lane.CONCURRENT)).isBetween(595d, 605d);

    when(repository.findOldestOpenSince())
        .thenReturn(since(Instant.now().plusSeconds(3600), null)); // only held rows open
    metrics.refresh();
    assertThat(metrics.relayLagSeconds(Lane.ORDERED)).isZero();
    assertThat(metrics.relayLagSeconds(Lane.CONCURRENT)).isZero();
  }

  @Test
  void aFailedRefresh_readsNaN_untilTheNextOneSucceeds() {
    when(repository.countParked()).thenReturn(counts(1, 0));
    metrics.refresh();
    assertThat(gauge(OutboxMetrics.PARKED, ORDERED)).isEqualTo(1d);

    when(repository.countParked()).thenThrow(new IllegalStateException("database gone"));
    metrics.refresh();

    for (String lane : List.of(ORDERED, CONCURRENT)) {
      assertThat(gauge(OutboxMetrics.PARKED, lane)).isNaN();
      assertThat(gauge(OutboxMetrics.RELAY_LAG, lane)).isNaN();
    }
  }

  @Test
  void theRefresher_runsOnStart_onADaemonThread_andStops() {
    when(repository.countParked()).thenReturn(counts(0, 2));

    metrics.start();
    try {
      await()
          .atMost(Duration.ofSeconds(5))
          .until(() -> gauge(OutboxMetrics.PARKED, CONCURRENT) == 2d);
      assertThat(
              Thread.getAllStackTraces().keySet().stream()
                  .filter(t -> "opentmf-outbox-metrics".equals(t.getName()))
                  .findFirst())
          .hasValueSatisfying(t -> assertThat(t.isDaemon()).isTrue());
    } finally {
      metrics.stop();
    }
    new OutboxMetrics(new SimpleMeterRegistry(), repository, Duration.ofSeconds(1)).stop();
  }

  /** Both series exist from the start (0, not "no data"); each batch adds its rows to its state. */
  @Test
  void recordPruned_addsEachBatchsRows_toTheCounterOfTheirState() {
    assertThat(prunedCount(OutboxPruned.RELAYED)).isZero();
    assertThat(prunedCount(OutboxPruned.CANCELLED)).isZero();

    metrics.recordPruned(new OutboxPruned(OutboxPruned.RELAYED, 5_000));
    metrics.recordPruned(new OutboxPruned(OutboxPruned.RELAYED, 1_200));
    metrics.recordPruned(new OutboxPruned(OutboxPruned.CANCELLED, 7));

    assertThat(prunedCount(OutboxPruned.RELAYED)).isEqualTo(6_200d);
    assertThat(prunedCount(OutboxPruned.CANCELLED)).isEqualTo(7d);
  }

  private double prunedCount(String state) {
    return registry
        .get(OutboxMetrics.PRUNED)
        .tag(OutboxMetrics.TAG_STATE, state)
        .counter()
        .count();
  }

  @Test
  void recordDropped_countsPerDestination_neverAsRelayed() {
    metrics.recordDropped("hub");

    assertThat(
            registry
                .get(OutboxMetrics.DROPPED)
                .tag(OutboxMetrics.TAG_DESTINATION, "hub")
                .counter()
                .count())
        .isEqualTo(1d);
    assertThat(registry.find(OutboxMetrics.RELAYED).counters()).isEmpty();
  }

  /**
   * F-2 (load test 2026-10-06): a scrape must never hold a thread on the database - reading
   * every gauge reads the last refreshed values, never the repository.
   */
  @Test
  void aScrape_neverTouchesTheDatabase() {
    clearInvocations(repository);
    registry.getMeters().forEach(meter -> meter.measure().forEach(m -> m.getValue()));

    verifyNoInteractions(repository);
  }

  /**
   * 1.12.0: a stop waits for the refresh in flight - its queries and their connection - before it
   * returns. Up to 1.11.0 it returned at once and the query went on while the pool closed.
   */
  @Test
  void aStop_waitsForTheRefreshInFlight() throws Exception {
    CountDownLatch querying = new CountDownLatch(1);
    when(repository.countOpenNotParked())
        .thenAnswer(
            invocation -> {
              querying.countDown();
              UninterruptibleHold.hold(Duration.ofMillis(300)); // a query, slow
              return counts(0, 0);
            });
    metrics.start();
    assertThat(querying.await(5, TimeUnit.SECONDS)).isTrue();

    metrics.stop();

    assertThat(registry.get(OutboxMetrics.METRICS_AGE).gauge().value())
        .as("the refresh in flight ended before the stop returned")
        .isNotNaN();
  }

  /**
   * OUTBOX-RELAY-RESTARTS-AFTER-A-STOP-1: a start after a stop refreshes again, on a new thread -
   * up to the fix the refresher stayed stopped and metrics-age grew for good.
   */
  @Test
  void aStoppedRefresher_startedAgain_refreshesAgain() {
    OutboxMetrics fast = new OutboxMetrics(registry, repository, Duration.ofMillis(50));
    fast.start();
    fast.stop();
    assertThat(fast.isRunning()).isFalse();
    clearInvocations(repository);

    fast.start();
    try {
      assertThat(fast.isRunning()).isTrue();
      verify(repository, timeout(5000).atLeast(2)).countParked();
    } finally {
      fast.stop();
    }
  }

  /** The bean's destruction is the end: a start after it is refused, with an ERROR. */
  @Test
  @ExtendWith(OutputCaptureExtension.class)
  void aDestroyedRefresher_isNeverStartedAgain(CapturedOutput output) {
    metrics.start();
    metrics.destroy();
    clearInvocations(repository);

    metrics.start();

    assertThat(metrics.isRunning()).isFalse();
    assertThat(output).contains("Outbox gauges' refresher NOT started - it was destroyed");
    verifyNoInteractions(repository);
  }

  /** A start while the previous run's query still runs is refused, with an ERROR; later it runs. */
  @Test
  @ExtendWith(OutputCaptureExtension.class)
  void aStartWhileTheOldRefreshStillRuns_isRefused_withAnError(CapturedOutput output)
      throws Exception {
    CountDownLatch querying = new CountDownLatch(1);
    when(repository.countParked())
        .thenAnswer(
            invocation -> {
              querying.countDown();
              UninterruptibleHold.hold(Duration.ofSeconds(1)); // a query that ignores interrupts
              return counts(0, 0);
            });
    metrics.shutdownJoin(Duration.ofMillis(50));
    metrics.start();
    assertThat(querying.await(5, TimeUnit.SECONDS)).isTrue();
    metrics.stop(); // the join runs out: the query still runs

    metrics.start();

    assertThat(metrics.isRunning()).isFalse();
    assertThat(output).contains("Outbox gauges' refresher NOT restarted").contains("ERROR");
    await()
        .atMost(Duration.ofSeconds(10))
        .untilAsserted(
            () -> {
              metrics.start();
              assertThat(metrics.isRunning()).isTrue();
            });
    metrics.stop();
  }

  /** opentmf.outbox.relay.running: 1 while the watched relay runs, 0 once it does not. */
  @Test
  void theRelayRunningGauge_readsTheRelaysState() {
    OutboxRelay relay = mock(OutboxRelay.class);
    when(relay.isRunning()).thenReturn(true, false);
    metrics.watchRelay(relay);

    assertThat(registry.get(OutboxMetrics.RELAY_RUNNING).gauge().value()).isEqualTo(1d);
    assertThat(registry.get(OutboxMetrics.RELAY_RUNNING).gauge().value()).isZero();
    verify(relay, atLeastOnce()).isRunning();
  }

  // ------------------------------------- the failed attempts, the wait, the send slots (1.14.0)

  @Test
  void theFailedAttemptsAndTheWait_areThereFromTheStart_atZero() {
    assertThat(registry.find("opentmf.outbox.failed").counters())
        .hasSize(6)
        .allSatisfy(counter -> assertThat(counter.count()).isZero())
        .extracting(
            counter -> counter.getId().getTag("lane") + " " + counter.getId().getTag("outcome"))
        .containsExactlyInAnyOrder(
            "ordered retry", "ordered parked", "ordered dropped",
            "concurrent retry", "concurrent parked", "concurrent dropped");
    assertThat(registry.find("opentmf.outbox.wait").timers())
        .hasSize(2)
        .allSatisfy(timer -> assertThat(timer.count()).isZero())
        .extracting(timer -> timer.getId().getTag("lane"))
        .containsExactlyInAnyOrder("ordered", "concurrent");
  }

  @Test
  void theSendSlots_readHowManyAreBusy_besideHowManyThereAre() {
    OutboxConcurrentLane lane = new OutboxConcurrentLane(3, 10, false, Duration.ofSeconds(5));
    metrics.watchSendSlots(lane);
    assertThat(slots("busy")).isZero();
    assertThat(slots("max")).isEqualTo(3d);

    CountDownLatch gate = new CountDownLatch(1);
    CountDownLatch sending = new CountDownLatch(2);
    for (int i = 0; i < 2; i++) {
      lane.submit(
          () -> {
            sending.countDown();
            passed(gate);
          });
    }
    passed(sending);
    assertThat(slots("busy")).isEqualTo(2d);
    assertThat(slots("max")).isEqualTo(3d);

    gate.countDown();
    await().atMost(Duration.ofSeconds(5)).until(() -> slots("busy") == 0d);
    lane.close();
  }

  private double slots(String which) {
    return registry.get("opentmf.outbox.send-slots." + which).gauge().value();
  }

  private static void passed(CountDownLatch latch) {
    try {
      assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
    }
  }

  // ------------------------------------------------------ the meters by priority class (1.13.0)

  private static ClassCounts classCounts(long high, long normal, long low) {
    return new ClassCounts() {
      @Override
      public long getHigh() {
        return high;
      }

      @Override
      public long getNormal() {
        return normal;
      }

      @Override
      public long getLow() {
        return low;
      }
    };
  }

  private static ClassSince classSince(Instant high, Instant normal, Instant low) {
    return new ClassSince() {
      @Override
      public Instant getHigh() {
        return high;
      }

      @Override
      public Instant getNormal() {
        return normal;
      }

      @Override
      public Instant getLow() {
        return low;
      }
    };
  }

  private void noRowOfAnyClass() {
    when(repository.countOpenNotParkedByClass()).thenReturn(classCounts(0, 0, 0));
    when(repository.countParkedByClass()).thenReturn(classCounts(0, 0, 0));
    when(repository.countInFlightByClass(any(OffsetDateTime.class)))
        .thenReturn(classCounts(0, 0, 0));
    when(repository.findOldestOpenSinceByClass()).thenReturn(classSince(null, null, null));
  }

  private double classGauge(String name, String priority) {
    return registry.get(name).tag(OutboxMetrics.TAG_PRIORITY, priority).gauge().value();
  }

  private static final List<String> CLASS_METERS =
      List.of(
          OutboxMetrics.PRIORITY_PENDING,
          OutboxMetrics.PRIORITY_PARKED,
          OutboxMetrics.PRIORITY_IN_FLIGHT,
          OutboxMetrics.PRIORITY_RELAY_LAG,
          OutboxMetrics.PRIORITY_RELAYED,
          OutboxMetrics.PRIORITY_WAIT);

  /** With the classes off - the default - there is no class meter and no class statement. */
  @Test
  void withTheClassesOff_noClassMeterExists_andARefreshReadsNoClass() {
    metrics.refresh();
    metrics.recordRelayedOfClass(OutboxPriority.HIGH, Duration.ofSeconds(1));

    for (String meter : CLASS_METERS) {
      assertThat(registry.find(meter).meters()).as(meter).isEmpty();
    }
    verify(repository, never()).countOpenNotParkedByClass();
    verify(repository, never()).countParkedByClass();
    verify(repository, never()).countInFlightByClass(any(OffsetDateTime.class));
    verify(repository, never()).findOldestOpenSinceByClass();
  }

  /** Switched on: six meters, each three series - there from the start, not from the first row. */
  @Test
  void withTheClassesOn_everyClassMeter_isThreeSeriesFromTheStart() {
    metrics.byPriorityClass();

    for (String meter : CLASS_METERS) {
      assertThat(registry.find(meter).meters())
          .as(meter)
          .extracting(m -> m.getId().getTag(OutboxMetrics.TAG_PRIORITY))
          .containsExactlyInAnyOrder("high", "normal", "low");
    }
    // not refreshed yet: no value, never a misleading zero
    assertThat(classGauge(OutboxMetrics.PRIORITY_PENDING, "high")).isNaN();
    assertThat(classGauge(OutboxMetrics.PRIORITY_RELAY_LAG, "low")).isNaN();
    // the meters by lane are untouched: still two series each
    assertThat(registry.find(OutboxMetrics.PENDING).gauges()).hasSize(2);
  }

  @Test
  void aRefresh_setsEachClassesGauges_pendingIncludesParked() {
    metrics.byPriorityClass();
    when(repository.countOpenNotParkedByClass()).thenReturn(classCounts(1, 20, 300));
    when(repository.countParkedByClass()).thenReturn(classCounts(5, 2, 30));
    when(repository.countInFlightByClass(any(OffsetDateTime.class)))
        .thenReturn(classCounts(1, 4, 3));
    Instant now = Instant.now();
    when(repository.findOldestOpenSinceByClass())
        .thenReturn(classSince(null, now.minusSeconds(90), now.minusSeconds(600)));

    metrics.refresh();

    assertThat(classGauge(OutboxMetrics.PRIORITY_PENDING, "high")).isEqualTo(6d);
    assertThat(classGauge(OutboxMetrics.PRIORITY_PENDING, "normal")).isEqualTo(22d);
    assertThat(classGauge(OutboxMetrics.PRIORITY_PENDING, "low")).isEqualTo(330d);
    assertThat(classGauge(OutboxMetrics.PRIORITY_PARKED, "high")).isEqualTo(5d);
    assertThat(classGauge(OutboxMetrics.PRIORITY_PARKED, "normal")).isEqualTo(2d);
    assertThat(classGauge(OutboxMetrics.PRIORITY_PARKED, "low")).isEqualTo(30d);
    assertThat(classGauge(OutboxMetrics.PRIORITY_IN_FLIGHT, "high")).isEqualTo(1d);
    assertThat(classGauge(OutboxMetrics.PRIORITY_IN_FLIGHT, "normal")).isEqualTo(4d);
    assertThat(classGauge(OutboxMetrics.PRIORITY_IN_FLIGHT, "low")).isEqualTo(3d);
    // each class's own lag, in seconds; a class with nothing deliverable does not lag
    assertThat(classGauge(OutboxMetrics.PRIORITY_RELAY_LAG, "high")).isZero();
    assertThat(classGauge(OutboxMetrics.PRIORITY_RELAY_LAG, "normal")).isBetween(85d, 95d);
    assertThat(classGauge(OutboxMetrics.PRIORITY_RELAY_LAG, "low")).isBetween(595d, 605d);
  }

  /** A class statement that fails is a failed refresh: every gauge NaN, the lanes' too. */
  @Test
  void aFailedClassStatement_isAFailedRefresh() {
    metrics.byPriorityClass();
    noRowOfAnyClass();
    metrics.refresh();
    assertThat(classGauge(OutboxMetrics.PRIORITY_PENDING, "low")).isZero();

    when(repository.countParkedByClass()).thenThrow(new IllegalStateException("database gone"));
    metrics.refresh();

    for (String priority : List.of("high", "normal", "low")) {
      assertThat(classGauge(OutboxMetrics.PRIORITY_PENDING, priority)).isNaN();
      assertThat(classGauge(OutboxMetrics.PRIORITY_RELAY_LAG, priority)).isNaN();
    }
    assertThat(gauge(OutboxMetrics.PENDING, CONCURRENT)).isNaN();
  }

  /** A relayed row counts in its OWN class - none is NORMAL - and its wait only when given. */
  @Test
  void aRelayedRow_countsInItsOwnClass_andItsWaitOnlyAtItsFirstAttempt() {
    metrics.byPriorityClass();

    metrics.recordRelayedOfClass(OutboxPriority.HIGH, Duration.ofMillis(40));
    metrics.recordRelayedOfClass(OutboxPriority.HIGH, null); // sent before: no wait recorded
    metrics.recordRelayedOfClass(null, Duration.ofSeconds(2));
    metrics.recordRelayedOfClass(OutboxPriority.LOW, Duration.ofSeconds(-1)); // clocks apart

    assertThat(classCounter("high")).isEqualTo(2d);
    assertThat(classCounter("normal")).isEqualTo(1d);
    assertThat(classCounter("low")).isEqualTo(1d);
    assertThat(classTimer("high").count()).isEqualTo(1);
    assertThat(classTimer("high").totalTime(TimeUnit.MILLISECONDS)).isEqualTo(40d);
    assertThat(classTimer("normal").totalTime(TimeUnit.MILLISECONDS)).isEqualTo(2000d);
    assertThat(classTimer("low").count()).isEqualTo(1);
    assertThat(classTimer("low").totalTime(TimeUnit.MILLISECONDS)).isZero();
  }

  private double classCounter(String priority) {
    return registry
        .get(OutboxMetrics.PRIORITY_RELAYED)
        .tag(OutboxMetrics.TAG_PRIORITY, priority)
        .counter()
        .count();
  }

  private Timer classTimer(String priority) {
    return registry
        .get(OutboxMetrics.PRIORITY_WAIT)
        .tag(OutboxMetrics.TAG_PRIORITY, priority)
        .timer();
  }
}
