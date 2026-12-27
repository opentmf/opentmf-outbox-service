package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.opentmf.outbox.OutboxProperties;
import org.opentmf.outbox.internal.OutboxRelayWorker.Batch;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.SmartLifecycle;

/**
 * One relay thread; pokes drain and coalesce - however many arrive during a pass, ONE follow-up
 * pass; room in the CONCURRENT lane nudges; the ORDERED claim runs only when ORDERED rows may be
 * due AND the ORDERED lane is idle, and the lane going idle nudges it (1.8.0); a pass survives
 * worker exceptions; lifecycle is safe and closes both lanes.
 */
class OutboxRelayTests {

  private static final Batch EMPTY = new Batch(0, 0, false, false);

  private static OutboxConcurrentLane lane() {
    return new OutboxConcurrentLane(1, 100, false, Duration.ofSeconds(1));
  }

  private static OutboxOrderedLane orderedLane() {
    return new OutboxOrderedLane(Duration.ofSeconds(1));
  }

  private static void hold(CountDownLatch gate) {
    try {
      assertThat(gate.await(10, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
    }
  }

  @Test
  void pokeBeforeStart_isIgnored() {
    OutboxConcurrentLane stoppedLane = lane();
    OutboxOrderedLane stoppedOrderedLane = orderedLane();
    OutboxRelay relay =
        new OutboxRelay(mock(OutboxRelayWorker.class),
            new OutboxProperties(),
            stoppedLane,
            stoppedOrderedLane, OutboxSendHeartbeatFixture.idle(), OutboxClock.system());
    assertThatCode(
            () -> {
              relay.poke(); // no executor yet
              relay.pokeOrdered();
              relay.stop(); // stop before start
            })
        .doesNotThrowAnyException();
    assertThat(stoppedLane.submit(() -> {})).isFalse(); // the lanes are closed all the same
    assertThat(stoppedOrderedLane.submit(() -> {})).isFalse();
  }

  @Test
  void aPokedPass_drainsWhileBatchesComeBackFull() {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);
    OutboxProperties properties = new OutboxProperties();
    AtomicInteger calls = new AtomicInteger();
    when(worker.relayBatch(anyBoolean()))
        .thenAnswer(
            inv ->
                calls.incrementAndGet() == 1
                    ? new Batch(0, properties.getBatchSize(), false, true)
                    : EMPTY);
    OutboxRelay relay = new OutboxRelay(worker, properties, lane(), orderedLane(), OutboxSendHeartbeatFixture.idle(), OutboxClock.system());
    relay.start();
    try {
      relay.poke();
      await()
          .atMost(Duration.ofSeconds(5))
          .untilAsserted(
              () -> assertThat(calls.get()).isGreaterThanOrEqualTo(2)); // full claim drained again
      // the relay thread is a DAEMON - it must never hold the JVM open on shutdown
      assertThat(
              Thread.getAllStackTraces().keySet().stream()
                  .filter(t -> "opentmf-outbox-relay".equals(t.getName()))
                  .findFirst())
          .hasValueSatisfying(t -> assertThat(t.isDaemon()).isTrue());
    } finally {
      relay.stop();
    }
  }

  @Test
  void aFullConcurrentClaim_drainsAgain_onlyWhileTheLaneHasRoom() throws Exception {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);
    OutboxConcurrentLane lane = new OutboxConcurrentLane(1, 4, false, Duration.ofSeconds(1));
    CountDownLatch gate = new CountDownLatch(1);
    CountDownLatch busy = new CountDownLatch(1);
    lane.submit(
        () -> {
          busy.countDown();
          try {
            assertThat(gate.await(10, TimeUnit.SECONDS)).isTrue();
          } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
          }
        });
    assertThat(busy.await(5, TimeUnit.SECONDS)).isTrue();
    AtomicInteger calls = new AtomicInteger();
    when(worker.relayBatch(anyBoolean()))
        .thenAnswer(
            inv -> {
              if (calls.incrementAndGet() == 1) {
                lane.submit(() -> {}); // the lane fills up: no room after this claim
                lane.submit(() -> {});
                lane.submit(() -> {});
                return new Batch(0, 3, false, true);
              }
              return new Batch(0, 1, false, true); // full, and room again
            });
    OutboxRelay relay = new OutboxRelay(worker, new OutboxProperties(), lane, orderedLane(), OutboxSendHeartbeatFixture.idle(), OutboxClock.system());

    relay.relayPass(); // full - but the queue is above half: no second claim

    assertThat(calls.get()).isEqualTo(1);
    gate.countDown();
    lane.close();
  }

  /** A relay, not started, whose claims leave the rows {@code lefts} names, claim after claim. */
  private static OutboxRelay relayLeaving(OutboxRelayWorker worker, List<List<Long>> lefts) {
    AtomicInteger calls = new AtomicInteger();
    when(worker.relayBatch(anyBoolean()))
        .thenAnswer(
            inv -> {
              int call = Math.min(calls.getAndIncrement(), lefts.size() - 1);
              return new Batch(0, 0, false, false, lefts.get(call));
            });
    return new OutboxRelay(
        worker,
        new OutboxProperties(),
        lane(),
        orderedLane(),
        OutboxSendHeartbeatFixture.idle(),
        OutboxClock.system());
  }

  private static List<Long> ids(long from, long to) {
    return LongStream.range(from, to).boxed().toList();
  }

  /** The claims have been round once a claim leaves no row this sweep has not read before. */
  @Test
  void aSweep_readsOnPastTheRowsLeft_untilItHasBeenRound() {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);

    relayLeaving(worker, List.of(ids(0, 10), ids(10, 20), ids(15, 25), ids(0, 10))).sweep();

    verify(worker, times(4)).relayBatch(anyBoolean());
  }

  @Test
  void aSweep_readsNoMoreRowsLeftThanItsBound() {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);
    int window = 100;
    List<List<Long>> lefts = new ArrayList<>();
    for (long claim = 0; claim < 100; claim++) {
      lefts.add(ids(claim * window, (claim + 1) * window));
    }

    relayLeaving(worker, lefts).sweep();

    verify(worker, times(OutboxRelay.SWEEP_LEFT_ROWS / window)).relayBatch(anyBoolean());
  }

  /** A window as large as the bound: the sweep's one claim, as before. */
  @Test
  void aSweepWhoseFirstClaimReadsItsBound_claimsOnce() {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);

    relayLeaving(worker, List.of(ids(0, OutboxRelay.SWEEP_LEFT_ROWS), ids(5_000, 5_001))).sweep();

    verify(worker, times(1)).relayBatch(anyBoolean());
  }

  /** A busy pod is nudged by every send: a nudged pass reads one window of the rows left. */
  @Test
  void aNudgedPass_neverReadsOnPastTheRowsLeft() {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);

    relayLeaving(worker, List.of(ids(0, 10), ids(10, 20))).relayPass();

    verify(worker, times(1)).relayBatch(anyBoolean());
  }

  /** No receiver limited, no transport paused: nothing is left, and a sweep is one claim. */
  @Test
  void aSweepOfAPodThatLeavesNothing_claimsOnce() {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);

    relayLeaving(worker, List.of(List.of())).sweep();

    verify(worker, times(1)).relayBatch(anyBoolean());
  }

  @Test
  void aFailingPass_neverKillsTheRelay() {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);
    AtomicInteger calls = new AtomicInteger();
    when(worker.relayBatch(anyBoolean()))
        .thenAnswer(
            inv -> {
              if (calls.incrementAndGet() == 1) {
                throw new RuntimeException("transient");
              }
              return EMPTY;
            });
    OutboxRelay relay = new OutboxRelay(worker, new OutboxProperties(), lane(), orderedLane(), OutboxSendHeartbeatFixture.idle(), OutboxClock.system());
    relay.start();
    try {
      relay.poke(); // throws inside - swallowed
      await().atMost(Duration.ofSeconds(5)).until(() -> calls.get() >= 1);
      relay.poke(); // still serviced (after the first pass ran: back-to-back pokes coalesce)
      await()
          .atMost(Duration.ofSeconds(5))
          .untilAsserted(() -> assertThat(calls.get()).isGreaterThanOrEqualTo(2));
    } finally {
      relay.stop();
    }
    relay.poke(); // after stop - ignored, never throws
  }

  @Test
  void roomInTheLane_nudgesTheRelay_andStopClosesTheLane() {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);
    AtomicInteger calls = new AtomicInteger();
    when(worker.relayBatch(anyBoolean()))
        .thenAnswer(
            inv -> {
              calls.incrementAndGet();
              return EMPTY;
            });
    OutboxConcurrentLane lane = lane();
    OutboxOrderedLane orderedLane = orderedLane();
    OutboxRelay relay = new OutboxRelay(worker, new OutboxProperties(), lane, orderedLane, OutboxSendHeartbeatFixture.idle(), OutboxClock.system());
    relay.start();
    try {
      assertThat(lane.submit(() -> {})).isTrue(); // the worker runs dry - the relay is nudged
      await()
          .atMost(Duration.ofSeconds(5))
          .untilAsserted(() -> assertThat(calls.get()).isGreaterThanOrEqualTo(1));
    } finally {
      relay.stop();
    }
    assertThat(lane.submit(() -> {})).isFalse(); // closed with the relay
    assertThat(orderedLane.submit(() -> {})).isFalse();
  }

  @Test
  void nudgesWhileAPassIsQueued_coalesceIntoIt() throws Exception {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);
    CountDownLatch inFirstPass = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger calls = new AtomicInteger();
    when(worker.relayBatch(anyBoolean()))
        .thenAnswer(
            inv -> {
              if (calls.incrementAndGet() == 1) {
                inFirstPass.countDown();
                release.await();
              }
              return EMPTY;
            });
    OutboxRelay relay = new OutboxRelay(worker, new OutboxProperties(), lane(), orderedLane(), OutboxSendHeartbeatFixture.idle(), OutboxClock.system());
    relay.start();
    try {
      relay.poke();
      assertThat(inFirstPass.await(5, TimeUnit.SECONDS)).isTrue();
      for (int i = 0; i < 10; i++) {
        relay.poke(); // the first queues ONE pass, the other nine ride it
      }
      release.countDown();
      await()
          .atMost(Duration.ofSeconds(5))
          .untilAsserted(() -> assertThat(calls.get()).isEqualTo(2));
      await() // and no third pass follows
          .during(Duration.ofMillis(200))
          .atMost(Duration.ofSeconds(1))
          .until(() -> calls.get() == 2);
    } finally {
      relay.stop();
    }
  }

  /**
   * The claim-cadence pin (OUTBOX-RELAY-CLAIM-CADENCE-1): fifty sends finish during one pass -
   * every one returns its slot, the queue crosses half-way, the workers run dry - and the relay
   * makes ONE follow-up pass, never one per released slot.
   */
  @Test
  void fiftyReleasesDuringAPass_makeOneFollowUpPass() throws Exception {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);
    OutboxConcurrentLane lane = new OutboxConcurrentLane(8, 100, false, Duration.ofSeconds(1));
    CountDownLatch inFirstPass = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger calls = new AtomicInteger();
    when(worker.relayBatch(anyBoolean()))
        .thenAnswer(
            inv -> {
              if (calls.incrementAndGet() == 1) {
                inFirstPass.countDown();
                release.await();
              }
              return EMPTY;
            });
    OutboxRelay relay = new OutboxRelay(worker, new OutboxProperties(), lane, orderedLane(), OutboxSendHeartbeatFixture.idle(), OutboxClock.system());
    relay.start();
    try {
      relay.poke();
      assertThat(inFirstPass.await(5, TimeUnit.SECONDS)).isTrue();
      AtomicInteger sent = new AtomicInteger();
      for (int i = 0; i < 50; i++) {
        lane.submit(sent::incrementAndGet);
      }
      await().atMost(Duration.ofSeconds(5)).until(() -> sent.get() == 50);
      await().atMost(Duration.ofSeconds(5)).until(() -> lane.available() == 8);
      release.countDown();
      await()
          .atMost(Duration.ofSeconds(5))
          .untilAsserted(() -> assertThat(calls.get()).isEqualTo(2));
      await()
          .during(Duration.ofMillis(300))
          .atMost(Duration.ofSeconds(1))
          .until(() -> calls.get() == 2);
    } finally {
      relay.stop();
    }
  }

  @Test
  void theOrderedClaim_runsOnlyWhenOrderedRowsMayBeDue() {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);
    List<Boolean> withOrdered = new CopyOnWriteArrayList<>();
    AtomicInteger fullOrdered = new AtomicInteger();
    when(worker.relayBatch(anyBoolean()))
        .thenAnswer(
            inv -> {
              withOrdered.add(inv.getArgument(0));
              return fullOrdered.getAndDecrement() > 0 ? new Batch(100, 0, true, false) : EMPTY;
            });
    OutboxRelay relay = new OutboxRelay(worker, new OutboxProperties(), lane(), orderedLane(), OutboxSendHeartbeatFixture.idle(), OutboxClock.system());

    relay.relayPass(); // the first pass: whatever was pending at start
    relay.relayPass(); // a CONCURRENT nudge: one claim, not two
    relay.pokeOrdered(); // not started: only arms the claim
    relay.relayPass();
    relay.relayPass();
    relay.sweep(); // the sweep always claims it
    fullOrdered.set(1);
    relay.pokeOrdered();
    relay.relayPass(); // a full ORDERED batch: the pass ends, the claim stays armed (1.8.0)
    relay.relayPass(); // the next pass (the idle lane's nudge) claims it again
    relay.relayPass();

    assertThat(withOrdered).containsExactly(true, false, true, false, true, true, true, false);
  }

  /**
   * OUTBOX-CONCURRENT-CLAIM-INDEPENDENT-1 (1.8.0): while the ORDERED lane sends a batch, a pass
   * claims the CONCURRENT lane alone and the ORDERED claim stays armed; the lane going idle
   * nudges the relay, and that pass claims the ORDERED lane.
   */
  @Test
  void whileTheOrderedLaneSends_aPassClaimsOnlyTheConcurrentLane_andTheIdleLaneNudges() {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);
    List<Boolean> withOrdered = new CopyOnWriteArrayList<>();
    when(worker.relayBatch(anyBoolean()))
        .thenAnswer(
            inv -> {
              withOrdered.add(inv.getArgument(0));
              return EMPTY;
            });
    OutboxProperties properties = new OutboxProperties();
    properties.setSweepInterval(Duration.ofHours(1)); // only the nudges run passes
    OutboxOrderedLane orderedLane = orderedLane();
    CountDownLatch gate = new CountDownLatch(1);
    assertThat(orderedLane.submit(() -> hold(gate))).isTrue(); // a batch is sending
    OutboxRelay relay = new OutboxRelay(worker, properties, lane(), orderedLane, OutboxSendHeartbeatFixture.idle(), OutboxClock.system());
    relay.start();
    try {
      relay.pokeOrdered(); // an ORDERED row was appended - but the lane is busy
      await().atMost(Duration.ofSeconds(5)).until(() -> withOrdered.size() == 1);
      relay.poke(); // a CONCURRENT row: claimed at once, the ORDERED claim still waits
      await().atMost(Duration.ofSeconds(5)).until(() -> withOrdered.size() == 2);

      gate.countDown(); // the batch is sent: the lane nudges the relay

      await().atMost(Duration.ofSeconds(5)).until(() -> withOrdered.size() == 3);
      assertThat(withOrdered).containsExactly(false, false, true);
    } finally {
      relay.stop();
    }
  }

  @Test
  void anOrderedNudge_runsAPassThatClaimsTheOrderedLane() {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);
    List<Boolean> withOrdered = new CopyOnWriteArrayList<>();
    when(worker.relayBatch(anyBoolean()))
        .thenAnswer(
            inv -> {
              withOrdered.add(inv.getArgument(0));
              return EMPTY;
            });
    OutboxProperties properties = new OutboxProperties();
    properties.setSweepInterval(Duration.ofHours(1)); // only the nudges run passes
    OutboxRelay relay = new OutboxRelay(worker, properties, lane(), orderedLane(), OutboxSendHeartbeatFixture.idle(), OutboxClock.system());
    relay.start();
    try {
      relay.poke(); // the first pass claims the ORDERED lane anyway
      await().atMost(Duration.ofSeconds(5)).until(() -> withOrdered.size() == 1);
      relay.pokeOrdered();
      await().atMost(Duration.ofSeconds(5)).until(() -> withOrdered.size() == 2);
      relay.poke();
      await().atMost(Duration.ofSeconds(5)).until(() -> withOrdered.size() == 3);

      assertThat(withOrdered).containsExactly(true, true, false);
    } finally {
      relay.stop();
    }
  }

  @Test
  void aFailedPass_claimsTheOrderedLaneAgainNextTime() {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);
    List<Boolean> withOrdered = new CopyOnWriteArrayList<>();
    AtomicInteger calls = new AtomicInteger();
    when(worker.relayBatch(anyBoolean()))
        .thenAnswer(
            inv -> {
              withOrdered.add(inv.getArgument(0));
              if (calls.incrementAndGet() == 2) {
                throw new IllegalStateException("database gone mid-claim");
              }
              return EMPTY;
            });
    OutboxRelay relay = new OutboxRelay(worker, new OutboxProperties(), lane(), orderedLane(), OutboxSendHeartbeatFixture.idle(), OutboxClock.system());

    relay.relayPass();
    relay.relayPass(); // fails
    relay.relayPass();

    assertThat(withOrdered).containsExactly(true, false, true);
  }

  /**
   * 1.12.0: the relay is a SmartLifecycle between the web server's stop and the Kafka producers'.
   * It stops ONCE, on one deadline: the grace for what runs, then the worker closed (nothing more
   * is booked), the interrupt, and a join, so no thread of it is alive when the stop returns.
   */
  @Test
  void theRelay_stopsOnce_onOneDeadline_andNoThreadOfItOutlivesTheStop() throws Exception {
    assertThat(OutboxRelay.PHASE)
        .isLessThan(SmartLifecycle.DEFAULT_PHASE - 2048) // after the web server's stop
        .isGreaterThan(Integer.MIN_VALUE); // before Spring Kafka's producer factory
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);
    when(worker.relayBatch(anyBoolean())).thenReturn(EMPTY);
    OutboxProperties properties = new OutboxProperties();
    properties.setShutdownGrace(Duration.ofMillis(200));
    properties.setShutdownJoin(Duration.ofSeconds(2));
    OutboxConcurrentLane lane = new OutboxConcurrentLane(2, 10, false, Duration.ofMillis(200));
    OutboxRelay relay =
        new OutboxRelay(
            worker,
            properties,
            lane,
            orderedLane(),
            OutboxSendHeartbeatFixture.idle(),
            OutboxClock.system());
    relay.start();
    assertThat(relay.isRunning()).isTrue();
    assertThat(relay.getPhase()).isEqualTo(OutboxRelay.PHASE);
    CountDownLatch sending = new CountDownLatch(1);
    lane.submit(
        () -> {
          sending.countDown();
          try {
            new CountDownLatch(1).await(); // a send, until the stop interrupts it
          } catch (InterruptedException ex) {
            UninterruptibleHold.hold(Duration.ofMillis(300)); // then its late booking
          }
        });
    assertThat(sending.await(5, TimeUnit.SECONDS)).isTrue();

    long started = System.nanoTime();
    relay.stop();
    Duration took = Duration.ofNanos(System.nanoTime() - started);
    relay.stop(); // a stop of a stopped relay: nothing more
    relay.destroy(); // the @PreDestroy safety net after the lifecycle stop: nothing more

    verify(worker).close(); // from the grace's end nothing is booked
    assertThat(relay.isRunning()).isFalse();
    assertThat(lane.alive()).as("no send worker alive after the stop").isEmpty();
    assertThat(
            Thread.getAllStackTraces().keySet().stream()
                .filter(Thread::isAlive)
                .map(Thread::getName)
                .filter(name -> name.equals("opentmf-outbox-relay")))
        .as("the relay thread ended")
        .isEmpty();
    assertThat(took).isLessThan(Duration.ofMillis(200 + 2000 + 500)); // within grace + join
  }

  private static long relayThreads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(Thread::isAlive)
        .filter(thread -> thread.getName().equals("opentmf-outbox-relay"))
        .count();
  }

  /**
   * OUTBOX-RELAY-RESTARTS-AFTER-A-STOP-1: a start after a stop runs the relay again - the worker
   * and both lanes open, new threads, the nudge and the sweep pass again (the context's stop and
   * start; Spring's test-context cache pausing and restarting a cached context).
   */
  @Test
  void aStoppedRelay_startedAgain_relaysAgain_onNewThreads() throws Exception {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);
    when(worker.relayBatch(anyBoolean())).thenReturn(EMPTY);
    OutboxProperties properties = new OutboxProperties();
    properties.setSweepInterval(Duration.ofHours(1)); // every pass here is a nudge
    OutboxConcurrentLane lane = lane();
    OutboxOrderedLane orderedLane = orderedLane();
    OutboxRelay relay =
        new OutboxRelay(
            worker,
            properties,
            lane,
            orderedLane,
            OutboxSendHeartbeatFixture.idle(),
            OutboxClock.system());
    relay.start();
    relay.stop();
    assertThat(relay.isRunning()).isFalse();
    assertThat(lane.submit(() -> {})).isFalse(); // stopped: the lanes take nothing
    await().atMost(Duration.ofSeconds(5)).until(() -> relayThreads() == 0);
    clearInvocations(worker);

    relay.start();
    try {
      assertThat(relay.isRunning()).isTrue();
      verify(worker).open();
      relay.poke();
      verify(worker, timeout(5000)).relayBatch(true); // the new run's first pass: ORDERED too
      CountDownLatch sent = new CountDownLatch(1);
      CountDownLatch batch = new CountDownLatch(1);
      assertThat(lane.submit(sent::countDown)).isTrue();
      assertThat(orderedLane.submit(batch::countDown)).isTrue();
      assertThat(sent.await(5, TimeUnit.SECONDS)).as("the lane sends again").isTrue();
      assertThat(batch.await(5, TimeUnit.SECONDS)).as("the ordered lane sends again").isTrue();
      assertThat(relayThreads()).isEqualTo(1);
    } finally {
      relay.stop();
    }
  }

  /**
   * A stop that left a thread running (a call that ignored its interrupt) is followed by no new
   * run while it runs: the start is refused with an ERROR naming it - so no send of the old run
   * returns into the new one - and a later start, once it has ended, runs.
   */
  @Test
  @ExtendWith(OutputCaptureExtension.class)
  void aStartWhileAThreadOfThePreviousRunStillRuns_isRefused_withAnError(CapturedOutput output)
      throws Exception {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);
    when(worker.relayBatch(anyBoolean())).thenReturn(EMPTY);
    OutboxProperties properties = new OutboxProperties();
    properties.setShutdownGrace(Duration.ofMillis(100));
    properties.setShutdownJoin(Duration.ofMillis(100));
    OutboxConcurrentLane lane = new OutboxConcurrentLane(1, 10, false, Duration.ofMillis(100));
    OutboxRelay relay =
        new OutboxRelay(
            worker,
            properties,
            lane,
            orderedLane(),
            OutboxSendHeartbeatFixture.idle(),
            OutboxClock.system());
    relay.start();
    CountDownLatch sending = new CountDownLatch(1);
    lane.submit(
        () -> {
          sending.countDown();
          UninterruptibleHold.hold(Duration.ofSeconds(2)); // the stop's interrupt changes nothing
        });
    assertThat(sending.await(5, TimeUnit.SECONDS)).isTrue();
    relay.stop();
    assertThat(lane.alive()).isNotEmpty();

    relay.start();

    assertThat(relay.isRunning()).as("refused while the old send runs").isFalse();
    verify(worker, never()).open();
    assertThat(output)
        .contains("Outbox relay NOT restarted")
        .contains("opentmf-outbox-send-")
        .contains("ERROR");
    await().atMost(Duration.ofSeconds(10)).until(() -> lane.alive().isEmpty());
    relay.start();
    try {
      assertThat(relay.isRunning()).as("the old send ended: the next start runs").isTrue();
      verify(worker).open();
    } finally {
      relay.stop();
    }
  }

  /** The bean's destruction is the end: a start after it is refused, with an ERROR. */
  @Test
  @ExtendWith(OutputCaptureExtension.class)
  void aDestroyedRelay_isNeverStartedAgain(CapturedOutput output) {
    OutboxRelayWorker worker = mock(OutboxRelayWorker.class);
    OutboxConcurrentLane lane = lane();
    OutboxRelay relay =
        new OutboxRelay(
            worker,
            new OutboxProperties(),
            lane,
            orderedLane(),
            OutboxSendHeartbeatFixture.idle(),
            OutboxClock.system());
    relay.start();
    relay.destroy();

    relay.start();

    assertThat(relay.isRunning()).isFalse();
    verify(worker, atLeastOnce()).close();
    verify(worker, never()).open();
    assertThat(lane.submit(() -> {})).isFalse();
    assertThat(output).contains("Outbox relay NOT started - it was destroyed").contains("ERROR");
  }
}
