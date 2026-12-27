package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/** One pod's slow-receiver limit on a hand-moved clock. */
class OutboxSlowReceiversTests {

  private static final RuntimeException LATE = new IllegalStateException("503 after a long wait");
  private static final long SLOW = Duration.ofSeconds(11).toNanos();
  private static final long FAST = Duration.ofMillis(20).toNanos();

  private final AtomicLong nanos = new AtomicLong(1_000_000_000L);
  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
  private final OutboxMetrics metrics =
      new OutboxMetrics(registry, mock(OutboxEventRepository.class), Duration.ofSeconds(15));
  private final OutboxSlowReceivers receivers = limit(3, 8);

  private OutboxSlowReceivers limit(int afterFailures, int slots) {
    return new OutboxSlowReceivers(
        afterFailures, Duration.ofSeconds(1), slots, nanos::get, metrics);
  }

  private void failSlowly(OutboxSlowReceivers on, String receiver, int times) {
    for (int i = 0; i < times; i++) {
      on.failed(receiver, SLOW, LATE);
    }
  }

  private double gauge() {
    return registry.get(OutboxMetrics.RECEIVERS_LIMITED).gauge().value();
  }

  @Test
  void theGaugeReadsZero_fromTheStart() {
    assertThat(gauge()).isZero();
    assertThat(receivers.anyLimited()).isFalse();
    assertThat(receivers.allowed("h")).isEqualTo(OutboxSlowReceivers.ALL);
  }

  @Test
  void belowTheThreshold_theReceiverHoldsEverySlot() {
    failSlowly(receivers, "h", 2);

    assertThat(receivers.allowed("h")).isEqualTo(OutboxSlowReceivers.ALL);
    assertThat(receivers.anyLimited()).isFalse();
    assertThat(gauge()).isZero();
  }

  @Test
  void threeSlowFailuresInARow_limitTheReceiverToOneSlot() {
    failSlowly(receivers, "h", 3);

    assertThat(receivers.allowed("h")).isEqualTo(1);
    assertThat(receivers.anyLimited()).isTrue();
    assertThat(receivers.limited()).isEqualTo(1);
    assertThat(gauge()).isEqualTo(1d);
  }

  @Test
  void aSuccessBetweenSlowFailures_startsTheRunOver() {
    failSlowly(receivers, "h", 2);
    receivers.succeeded("h");
    failSlowly(receivers, "h", 2);

    assertThat(receivers.allowed("h")).isEqualTo(OutboxSlowReceivers.ALL);
  }

  /** A receiver that refuses at once holds no slot: its failures never limit it. */
  @Test
  void aReceiverThatRefusesAtOnce_isNeverLimited() {
    for (int i = 0; i < 1_000; i++) {
      receivers.failed("h", FAST, LATE);
    }

    assertThat(receivers.allowed("h")).isEqualTo(OutboxSlowReceivers.ALL);
    assertThat(gauge()).isZero();
  }

  /**
   * The line that says a receiver is limited names the failure's TYPE: its message may carry the
   * address with its query, or a piece of the payload.
   */
  @Test
  void theLineOfTheLimit_namesTheFailuresType_neverItsMessage() {
    Logger logger = (Logger) LoggerFactory.getLogger(OutboxSlowReceivers.class);
    ListAppender<ILoggingEvent> log = new ListAppender<>();
    log.start();
    logger.addAppender(log);
    try {
      for (int i = 0; i < 3; i++) {
        receivers.failed(
            "https://h", SLOW, new IllegalStateException("POST https://h/x?token=s3cret failed"));
      }
    } finally {
      logger.detachAppender(log);
    }
    assertThat(log.list).hasSize(1);
    assertThat(log.list.get(0).getFormattedMessage())
        .contains("https://h is LIMITED", "java.lang.IllegalStateException")
        .doesNotContain("token", "s3cret", "failed)");
    assertThat(log.list.get(0).getThrowableProxy()).isNull();
  }

  /** A receiver that refused at once was heard of: it is not silent. */
  @Test
  void aFastFailureOfALimitedReceiver_isHeardOf() {
    failSlowly(receivers, "h", 3);
    nanos.addAndGet(OutboxSlowReceivers.SILENT.toNanos() - 1);
    receivers.failed("h", FAST, LATE);
    nanos.addAndGet(Duration.ofMinutes(1).toNanos());

    receivers.endTheSilent(name -> false);

    assertThat(receivers.allowed("h")).isEqualTo(2);
  }

  /** Not limited: a fast failure is neither slow nor a success, the run of slow ones stands. */
  @Test
  void aFastFailureBetweenSlowOnes_changesNothing() {
    failSlowly(receivers, "h", 2);
    receivers.failed("h", FAST, LATE);
    assertThat(receivers.anyLimited()).isFalse();

    failSlowly(receivers, "h", 1);

    assertThat(receivers.allowed("h")).isEqualTo(1);
  }

  /** Slow is LONGER than {@code slower-than}: a send that held its slot that long is not. */
  @Test
  void aFailureThatHeldItsSlotExactlySlowerThan_isNotSlow() {
    for (int i = 0; i < 3; i++) {
      receivers.failed("h", Duration.ofSeconds(1).toNanos(), LATE);
    }
    assertThat(receivers.anyLimited()).isFalse();

    for (int i = 0; i < 3; i++) {
      receivers.failed("h", Duration.ofSeconds(1).toNanos() + 1, LATE);
    }
    assertThat(receivers.allowed("h")).isEqualTo(1);
  }

  /** One, two, four - and with eight slots, the third success in a row ends the limit. */
  @Test
  void everySuccessDoublesTheSlots_andWithAllOfThemTheLimitIsGone() {
    failSlowly(receivers, "h", 3);

    receivers.succeeded("h");
    assertThat(receivers.allowed("h")).isEqualTo(2);
    receivers.succeeded("h");
    assertThat(receivers.allowed("h")).isEqualTo(4);
    assertThat(gauge()).isEqualTo(1d);
    receivers.succeeded("h");

    assertThat(receivers.allowed("h")).isEqualTo(OutboxSlowReceivers.ALL);
    assertThat(receivers.anyLimited()).isFalse();
    assertThat(gauge()).isZero();
  }

  @Test
  void aSlowFailureWhileLimited_putsTheReceiverBackToOneSlot() {
    failSlowly(receivers, "h", 3);
    receivers.succeeded("h");
    receivers.succeeded("h");
    assertThat(receivers.allowed("h")).isEqualTo(4);

    failSlowly(receivers, "h", 1);

    assertThat(receivers.allowed("h")).isEqualTo(1);
    assertThat(gauge()).isEqualTo(1d);
  }

  /** Once the limit is gone, it takes the whole run of slow failures again. */
  @Test
  void afterTheLimitIsGone_oneSlowFailureDoesNotBringItBack() {
    failSlowly(receivers, "h", 3);
    for (int i = 0; i < 3; i++) {
      receivers.succeeded("h");
    }

    failSlowly(receivers, "h", 2);
    assertThat(receivers.allowed("h")).isEqualTo(OutboxSlowReceivers.ALL);
    failSlowly(receivers, "h", 1);
    assertThat(receivers.allowed("h")).isEqualTo(1);
  }

  /** The limit keeps slots from sends that hold them: one that fails at once holds none. */
  @Test
  void aFastFailureWhileLimited_doublesTheSlots_andWithAllOfThemTheLimitIsGone() {
    failSlowly(receivers, "h", 3);

    receivers.failed("h", FAST, LATE);
    assertThat(receivers.allowed("h")).isEqualTo(2);
    receivers.failed("h", FAST, LATE);
    assertThat(receivers.allowed("h")).isEqualTo(4);
    receivers.failed("h", FAST, LATE);

    assertThat(receivers.allowed("h")).isEqualTo(OutboxSlowReceivers.ALL);
    assertThat(gauge()).isZero();
    failSlowly(receivers, "h", 2); // the run of slow failures started over
    assertThat(receivers.anyLimited()).isFalse();
    failSlowly(receivers, "h", 1);
    assertThat(receivers.allowed("h")).isEqualTo(1);
  }

  @Test
  void aSlowFailureAfterFastOnes_putsALimitedReceiverBackToOneSlot() {
    failSlowly(receivers, "h", 3);
    receivers.failed("h", FAST, LATE);
    receivers.failed("h", FAST, LATE);

    failSlowly(receivers, "h", 1);

    assertThat(receivers.allowed("h")).isEqualTo(1);
  }

  @Test
  void oneReceiversLimit_isNotAnothers_andTheGaugeCountsThem() {
    failSlowly(receivers, "h", 3);
    failSlowly(receivers, "g", 2);

    assertThat(receivers.allowed("h")).isEqualTo(1);
    assertThat(receivers.allowed("g")).isEqualTo(OutboxSlowReceivers.ALL);
    assertThat(receivers.allowed("never-seen")).isEqualTo(OutboxSlowReceivers.ALL);

    failSlowly(receivers, "g", 1);

    assertThat(receivers.limited()).isEqualTo(2);
    assertThat(gauge()).isEqualTo(2d);
    for (int i = 0; i < 3; i++) {
      receivers.succeeded("h");
    }
    assertThat(receivers.allowed("g")).isEqualTo(1);
    assertThat(gauge()).isEqualTo(1d);
  }

  @Test
  void aSuccessOfAReceiverNeverSeenFailing_keepsNothing() {
    receivers.succeeded("g");

    assertThat(receivers.allowed("g")).isEqualTo(OutboxSlowReceivers.ALL);
    assertThat(receivers.anyLimited()).isFalse();
  }

  @Test
  void switchedOff_nothingIsEverLimited() {
    OutboxSlowReceivers off = limit(0, 8);

    failSlowly(off, "h", 100);

    assertThat(off.enabled()).isFalse();
    assertThat(off.allowed("h")).isEqualTo(OutboxSlowReceivers.ALL);
    assertThat(off.anyLimited()).isFalse();
    assertThat(gauge()).isZero();
  }

  @Test
  void aSendWithoutANamedReceiver_countsForNobody() {
    failSlowly(receivers, null, 100);
    receivers.succeeded(null);

    assertThat(receivers.allowed(null)).isEqualTo(OutboxSlowReceivers.ALL);
    assertThat(receivers.anyLimited()).isFalse();
  }

  /** A lane of one slot: the limit is the lane itself, and the first success ends it. */
  @Test
  void withOneSlot_theFirstSuccessEndsTheLimit() {
    OutboxSlowReceivers one = limit(3, 1);
    failSlowly(one, "h", 3);
    assertThat(one.allowed("h")).isEqualTo(1);

    one.succeeded("h");

    assertThat(one.allowed("h")).isEqualTo(OutboxSlowReceivers.ALL);
  }

  /** Three slots: one, two - and four would be more than the lane has, so the limit is gone. */
  @Test
  void withThreeSlots_theSecondSuccessEndsTheLimit() {
    OutboxSlowReceivers three = limit(3, 3);
    failSlowly(three, "h", 3);

    three.succeeded("h");
    assertThat(three.allowed("h")).isEqualTo(2);
    three.succeeded("h");

    assertThat(three.allowed("h")).isEqualTo(OutboxSlowReceivers.ALL);
  }

  /** Many receivers no send has gone to for an hour are forgotten: the map does not grow on. */
  @Test
  void manyReceiversNotHeardOfForAnHour_areForgotten() {
    for (int i = 0; i < 1_001; i++) {
      failSlowly(receivers, "gone-" + i, 3);
    }
    assertThat(receivers.limited()).isEqualTo(1_001);

    nanos.addAndGet(Duration.ofMinutes(61).toNanos());
    failSlowly(receivers, "h", 1);

    assertThat(receivers.limited()).isZero();
    assertThat(gauge()).isZero();
    assertThat(receivers.allowed("gone-7")).isEqualTo(OutboxSlowReceivers.ALL);
  }

  /** Fewer than a thousand are kept however long ago they were heard of: nothing to save. */
  @Test
  void aFewSilentReceivers_areKept() {
    failSlowly(receivers, "h", 3);

    nanos.addAndGet(Duration.ofHours(5).toNanos());
    failSlowly(receivers, "g", 1);

    assertThat(receivers.allowed("h")).isEqualTo(1);
  }

  /**
   * A limited receiver with no row left: no send will ever succeed to end its limit, so the limit
   * ends by itself once nothing was sent to it for a quarter of an hour - the gauge does not stay
   * up for a receiver nobody sends to.
   */
  @Test
  void aLimitedReceiverNothingWasSentToForLong_andThatHoldsNoRow_isLimitedNoMore() {
    failSlowly(receivers, "h", 3);

    nanos.addAndGet(OutboxSlowReceivers.SILENT.plusSeconds(1).toNanos());
    receivers.endTheSilent(name -> false);

    assertThat(receivers.allowed("h")).isEqualTo(OutboxSlowReceivers.ALL);
    assertThat(receivers.anyLimited()).isFalse();
    assertThat(gauge()).isZero();
    // and it takes the whole run of slow failures to limit it again
    failSlowly(receivers, "h", 2);
    assertThat(receivers.anyLimited()).isFalse();
  }

  /** The claims ask at every pass; the silent are looked for once in ten seconds, not more. */
  @Test
  void theSilentAreLookedFor_onceInTenSeconds() {
    failSlowly(receivers, "h", 3);
    nanos.addAndGet(OutboxSlowReceivers.SILENT.plusSeconds(1).toNanos());
    receivers.endTheSilent("h"::equals); // looked: it holds a row, the limit stands

    nanos.addAndGet(Duration.ofSeconds(5).toNanos());
    receivers.endTheSilent(name -> false); // too soon after the last look
    assertThat(receivers.allowed("h")).isEqualTo(1);

    nanos.addAndGet(Duration.ofSeconds(5).toNanos());
    receivers.endTheSilent(name -> false); // ten seconds after it
    assertThat(receivers.allowed("h")).isEqualTo(OutboxSlowReceivers.ALL);
    assertThat(gauge()).isZero();
  }

  /** A send that still runs is no silence: the receiver holds its slot, the limit stands. */
  @Test
  void aLimitedReceiverThatStillHoldsARow_staysLimited_howeverLongItsSendRuns() {
    failSlowly(receivers, "h", 3);

    nanos.addAndGet(Duration.ofHours(2).toNanos());
    receivers.endTheSilent("h"::equals);

    assertThat(receivers.allowed("h")).isEqualTo(1);
    assertThat(gauge()).isEqualTo(1d);
  }

  @Test
  void aLimitedReceiverHeardOfLately_staysLimited() {
    failSlowly(receivers, "h", 3);
    nanos.addAndGet(Duration.ofMinutes(10).toNanos());
    failSlowly(receivers, "h", 1); // its probe failed again
    nanos.addAndGet(Duration.ofMinutes(10).toNanos());

    receivers.endTheSilent(name -> false);

    assertThat(receivers.allowed("h")).isEqualTo(1);
  }

  @Test
  void onlyTheSilentOne_isLetGo() {
    failSlowly(receivers, "h", 3);
    nanos.addAndGet(Duration.ofMinutes(10).toNanos());
    failSlowly(receivers, "g", 3);
    nanos.addAndGet(Duration.ofMinutes(6).toNanos());

    receivers.endTheSilent(name -> false);

    assertThat(receivers.allowed("h")).isEqualTo(OutboxSlowReceivers.ALL);
    assertThat(receivers.allowed("g")).isEqualTo(1);
    assertThat(gauge()).isEqualTo(1d);
  }
}
