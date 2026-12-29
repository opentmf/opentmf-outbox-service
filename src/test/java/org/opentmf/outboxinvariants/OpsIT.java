package org.opentmf.outboxinvariants;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.opentmf.outbox.OutboxMaintenanceService;
import org.opentmf.outbox.OutboxRowInFlightException;
import org.opentmf.outbox.OutboxRowNotParkedException;
import org.opentmf.outbox.OutboxStateFilter;
import org.opentmf.outboxinvariants.Receiver.Script;
import org.opentmf.outboxinvariants.Receiver.Step;
import org.springframework.data.domain.PageRequest;

/**
 * H - the ops surface while the relay works. H2 (the per-lane gauges against the table) is I4,
 * checked at the end of EVERY scenario.
 */
class OpsIT {

  /**
   * H1: with sends in flight, rows pending, parked, relayed and cancelled at once, the list by
   * state adds up to the table (pending + relayed + cancelled - sent-but-cancelled = total; parked
   * within pending), and the inspect of a sending row shows it in flight.
   */
  @Test
  void h1_listByStateAddsUp_andInspectShowsInFlight_underLoad() {
    try (Scenario s = Scenario.start("H1-ops-consistency-under-load", 1)) {
      Receiver.script("inv:h1done/", Script.concurrent());
      Receiver.script(
          "inv:h1park/", Script.concurrent().steps(Step.fail()).budget(1, Duration.ofMillis(50)));
      Receiver.script("inv:h1hold/", Script.concurrent().steps(Step.holdUntilReleased()));
      for (int i = 0; i < 10; i++) {
        s.pod(0).append("inv:h1done/k" + i, "done-" + i);
        s.pod(0).append("inv:h1park/k" + i, "park-" + i);
      }
      await()
          .atMost(Duration.ofSeconds(30))
          .until(
              () ->
                  Scenario.count("relayed_on is not null") == 10
                      && Scenario.count("parked_on is not null") == 10);
      List<Long> holding = new ArrayList<>();
      for (int i = 0; i < 30; i++) {
        holding.add(s.pod(0).append("inv:h1hold/k" + i, "hold-" + i));
      }
      await().atMost(Duration.ofSeconds(10)).until(() -> Receiver.sending().size() == 8);
      List<Long> refused = new ArrayList<>();
      for (long id : holding.subList(25, 30)) {
        if (!Receiver.sending().containsKey(id)) {
          try {
            s.pod(0).maintenance().cancel(id);
          } catch (OutboxRowInFlightException ex) {
            refused.add(id); // claimed into the hand-off queue, not sending
          }
        }
      }
      OutboxMaintenanceService ops = s.pod(0).maintenance();
      long pending = total(ops, OutboxStateFilter.PENDING);
      long parked = total(ops, OutboxStateFilter.PARKED);
      long relayed = total(ops, OutboxStateFilter.RELAYED);
      long cancelled = total(ops, OutboxStateFilter.CANCELLED);
      long all = ops.list(null, null, PageRequest.of(0, 1)).getTotalElements();
      long both = Scenario.count("relayed_on is not null and cancelled_on is not null");
      long sending = Receiver.sending().keySet().iterator().next();
      boolean inFlight = ops.inspect(sending).inFlight();
      long waiting =
          holding.stream()
              .filter(id -> !Receiver.sending().containsKey(id))
              .findFirst()
              .orElseThrow();
      // The relay may give the row back between two reads: judge an inspect only when the row's
      // lease read the same before and after it.
      String lease;
      boolean waitingInFlight;
      int reads = 0;
      do {
        lease = leaseOf(waiting);
        waitingInFlight = ops.inspect(waiting).inFlight();
        reads++;
      } while (!lease.equals(leaseOf(waiting)) && reads < 100);
      boolean claimedWhenInspected = lease.startsWith("live");
      Receiver.release();
      Findings f = s.finish(Duration.ofSeconds(60), Expect.strict());
      f.figure(
          "pending=%d parked=%d relayed=%d cancelled=%d all=%d"
              .formatted(pending, parked, relayed, cancelled, all));
      if (pending + relayed + cancelled - both != all) {
        f.add(
            "S",
            "the states do not add up: pending %d + relayed %d + cancelled %d - both %d != all %d"
                .formatted(pending, relayed, cancelled, both, all));
      }
      if (parked > pending) {
        f.add("S", "parked %d exceeds pending %d".formatted(parked, pending));
      }
      if (!inFlight) {
        f.add("S", "the inspect of a sending row does not show it in flight");
      }
      f.figure("cancels refused as claimed (queued, decision #233): " + refused);
      if (waitingInFlight != claimedWhenInspected) {
        f.add(
            "S",
            "the inspect of a waiting row says in flight=%s, its lease says claimed=%s"
                .formatted(waitingInFlight, claimedWhenInspected));
      }
      f.assertNone();
    }
  }

  /**
   * The failed attempts by what became of the row, and the wait before the first send, over a real
   * relay: six rows a lane fail once and are tried again, or are parked at once and given back.
   * None of the twelve was relayed at its first attempt, so none counts in the wait - the given
   * back ones begin at attempt zero again and are left out all the same.
   */
  @Test
  void theFailedAttempts_andTheWait_countWhatHappened() {
    try (Scenario s = Scenario.start("S-failed-and-wait", 1)) {
      Duration soon = Duration.ofMillis(50);
      for (String lane : List.of("ordered", "concurrent")) {
        for (String then : List.of("retry", "park")) {
          Script script = lane.equals("ordered") ? Script.ordered() : Script.concurrent();
          Receiver.script(
              "inv:fw-" + lane + "-" + then + "/",
              script
                  .steps(Step.fail(), Step.ok())
                  .byDelivery()
                  .budget(then.equals("park") ? 1 : 5, soon));
          for (int i = 0; i < 3; i++) {
            s.pod(0).append("inv:fw-" + lane + "-" + then + "/k" + i, lane + then + i);
          }
        }
      }
      await()
          .atMost(Duration.ofSeconds(30))
          .until(
              () ->
                  Scenario.count("relayed_on is not null") == 6
                      && Scenario.count("parked_on is not null") == 6);
      assertThat(waits(s, "ordered") + waits(s, "concurrent")).isZero();
      OutboxMaintenanceService ops = s.pod(0).maintenance();
      ops.list(null, OutboxStateFilter.PARKED, PageRequest.of(0, 10))
          .forEach(row -> ops.unpark(row.id()));

      Findings f = s.finish(Duration.ofSeconds(60), Expect.strict());

      for (String lane : List.of("ordered", "concurrent")) {
        assertThat(failed(s, lane, "retry")).as(lane + " tried again").isEqualTo(3d);
        assertThat(failed(s, lane, "parked")).as(lane + " parked").isEqualTo(3d);
        assertThat(failed(s, lane, "dropped")).as(lane + " dropped").isZero();
        // the end of a scenario sends one probe row in each lane: the only first attempt
        assertThat(waits(s, lane)).as(lane + " relayed at the first attempt").isEqualTo(1);
      }
      assertThat(s.pod(0).registry().get("opentmf.outbox.send-slots.max").gauge().value())
          .isEqualTo(8d);
      f.assertNone();
    }
  }

  private static double failed(Scenario s, String lane, String outcome) {
    return s.pod(0)
        .registry()
        .get("opentmf.outbox.failed")
        .tags("lane", lane, "outcome", outcome)
        .counter()
        .count();
  }

  private static long waits(Scenario s, String lane) {
    return s.pod(0).registry().get("opentmf.outbox.wait").tag("lane", lane).timer().count();
  }

  /**
   * In a rolling upgrade an administrator reaches a pod of the previous release, and that pod gives
   * the row back; the cancel only while parked, asked of a pod of this build with what was read
   * before, then closes nothing. The row is on hold, so that no relay sends it meanwhile.
   */
  @Test
  void aRowGivenBackByAPodOfThePreviousRelease_isNotCancelledAsParked() {
    try (Scenario s = Scenario.start("S-cancel-parked-beside-previous", 1)) {
      long id =
          Long.parseLong(
              Scenario.sql1(
                  """
                  insert into outbox (aggregate_type, aggregate_id, event_type, destination,
                    payload, created_on, attempts, next_attempt_on, lane, release_at, parked_on)
                  values ('it', 'a', 'it.parked.v1', 'inv:cancel-parked/a', '{}', now(), 10, now(),
                    'CONCURRENT', now() + interval '1 hour', now()) returning id\
                  """));
      OutboxMaintenanceService ops = s.pod(0).maintenance();
      OffsetDateTime seen = ops.inspect(id).parkedOn();
      assertThat(seen).isNotNull();

      s.startPreviousReleasePod(
          "pod-previous", "inv:cancel-parked/", "it.child.unpark=" + id);

      assertThat(ops.inspect(id).parkedOn()).as("given back by the previous release").isNull();
      assertThatThrownBy(() -> ops.cancelParked(id, seen))
          .isInstanceOf(OutboxRowNotParkedException.class);
      assertThat(ops.inspect(id).cancelledOn()).isNull();

      ops.cancel(id); // as ever: a row that waits
      s.finish(Duration.ofSeconds(60), Expect.strict()).assertNone();
    }
  }

  /** Whether the row's lease is live, and its end: one text, equal while nobody touches it. */
  private static String leaseOf(long id) {
    return Scenario.sql1(
        "select case when claimed_until > now() then 'live ' else 'none ' end"
            + " || coalesce(claimed_until::text, '') from outbox where id = "
            + id);
  }

  private static long total(OutboxMaintenanceService ops, OutboxStateFilter state) {
    return ops.list(null, state, PageRequest.of(0, 1)).getTotalElements();
  }
}
