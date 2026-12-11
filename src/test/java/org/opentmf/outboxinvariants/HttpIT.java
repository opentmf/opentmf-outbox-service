package org.opentmf.outboxinvariants;

import static java.util.stream.Collectors.joining;
import static java.util.stream.Collectors.toMap;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.opentmf.outbox.OutboxAppend;
import org.opentmf.outbox.OutboxHeaders;
import org.opentmf.outbox.OutboxProperties;
import org.opentmf.outbox.OutboxRowInFlightException;
import org.opentmf.outboxinvariants.HttpReceiver.Answer;
import org.opentmf.outboxinvariants.HttpReceiver.Request;
import org.opentmf.outboxinvariants.Receiver.Delivery;

/**
 * F - the library's own HTTP publisher against a programmable receiver, each scenario on both plain
 * clients (1.12.0): Apache HttpClient, which this classpath carries and so the library picks, and
 * the JDK's, which a consumer without Apache gets ({@code it.http.client=jdk}, PodApp).
 *
 * <p><b>Note - the free-slot check (I3) is blind to HTTP rows.</b> {@link HttpReceiver} cannot tell
 * which pod sent a request, so it records every delivery under the pod {@code "http"}; I3's
 * free-slot view counts a pod's busy slots from that pod's deliveries only, and so sees every slot
 * of every pod free while HTTP rows are sent. For an HTTP row I3 therefore fires on any wait past
 * its bound (one sweep plus the lease) even with every slot busy, and never tells a busy slot from
 * a free one. F1 to F5 wait far below that bound; F6 measures its healthy receiver's wait itself
 * and skips I3.
 */
class HttpIT {

  /** The scenario's properties, on that plain client. */
  private static String[] on(String client, String... properties) {
    return Stream.concat(Stream.of(properties), Stream.of("it.http.client=" + client))
        .toArray(String[]::new);
  }

  private static final String[] HTTP = {
    "it.http.profiles=true",
    "opentmf.outbox.max-attempts=3",
    "opentmf.outbox.backoff-base=200ms",
    "opentmf.outbox.backoff-cap=1s"
  };

  private static OutboxAppend row(String url, String aggregate) {
    return OutboxAppend.of("it", aggregate, "it.http.v1", url, Map.of("a", aggregate));
  }

  /**
   * F1: a row naming a client profile the resolver does not know - parked with the reason, never
   * sent through the plain client (no auth); a known profile is used. I3: see the class note.
   */
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"apache", "jdk"})
  void f1_anUnknownClientProfile_parksWithTheReason(String client) {
    try (Scenario s = Scenario.start("F1-unknown-client-profile-" + client, 1, on(client, HTTP));
        HttpReceiver http = new HttpReceiver()) {
      long known = s.pod(0).append(row(http.url("/f1/known"), "known").withClientProfile("good"));
      long unknown =
          s.pod(0).append(row(http.url("/f1/unknown"), "unknown").withClientProfile("nope"));
      Findings f = s.finish(Duration.ofSeconds(60), Expect.strict());
      boolean knownUsedProfile =
          http.requests.stream()
              .anyMatch(r -> r.path().equals("/f1/known") && "good".equals(first(r, "X-Client")));
      if (!knownUsedProfile) {
        f.add("S", "a row of a known profile was not sent through the profile's client");
      }
      if (http.hits("/f1/unknown") > 0) {
        f.add(
            "S",
            "a row naming an UNKNOWN client profile was sent through the plain client (%d requests) - expected: parked with the reason"
                .formatted(http.hits("/f1/unknown")));
      } else if (Scenario.count(
              "id = " + unknown + " and parked_on is not null and last_error like '%profile%'")
          != 1) {
        f.add("S", "the unknown-profile row is not parked with a reason naming the profile");
      }
      f.figure("unknown-profile requests=%d known=%d".formatted(http.hits("/f1/unknown"), known));
      f.assertNone();
    }
  }

  /**
   * F2: a 401 once, on a profile whose client re-authenticates - relayed in ONE attempt. I3: see
   * the class note.
   */
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"apache", "jdk"})
  void f2_a401Once_reAuthenticates_relayedInOneAttempt(String client) {
    try (Scenario s = Scenario.start("F2-401-reauth-" + client, 1, on(client, HTTP));
        HttpReceiver http = new HttpReceiver()) {
      http.answer("/f2", n -> n == 1 ? Answer.status(401) : Answer.ok());
      long id = s.pod(0).append(row(http.url("/f2"), "f2").withClientProfile("auth"));
      Findings f = s.finish(Duration.ofSeconds(60), Expect.strict().mayDuplicate(id));
      if (Scenario.count("id = " + id + " and relayed_on is not null and attempts = 0") != 1) {
        f.add("S", "a 401 the client re-authenticated past was not relayed in one attempt");
      }
      List<String> tokens =
          http.requests.stream()
              .filter(r -> r.path().equals("/f2"))
              .map(r -> first(r, "Authorization"))
              .toList();
      f.figure("authorizations seen: " + tokens);
      f.assertNone();
    }
  }

  /**
   * F3: a stored header named like a client default header - ONE header arrives, the stored one; a
   * stored header named like a relay header - ONE, the relay's. I3: see the class note.
   */
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"apache", "jdk"})
  void f3_storedHeaderVsClientHeader_oneHeaderTheStoredOne(String client) {
    try (Scenario s = Scenario.start("F3-header-collision-" + client, 1, on(client, HTTP));
        HttpReceiver http = new HttpReceiver()) {
      s.pod(0)
          .append(
              row(http.url("/f3"), "f3")
                  .withClientProfile("good")
                  .withHeaders(
                      Map.of("X-Tenant", "stored", OutboxHeaders.IDEMPOTENCY_KEY, "forged")));
      Findings f = s.finish(Duration.ofSeconds(60), Expect.strict());
      await().atMost(Duration.ofSeconds(5)).until(() -> !http.requests.isEmpty());
      Request request = http.requests.get(0);
      List<String> tenant = values(request, "X-Tenant");
      List<String> key = values(request, OutboxHeaders.IDEMPOTENCY_KEY);
      f.figure("X-Tenant=" + tenant + " x-idempotency-key=" + key);
      if (!tenant.equals(List.of("stored"))) {
        f.add("S", "the stored X-Tenant should arrive alone, arrived as " + tenant);
      }
      if (key.size() != 1 || key.get(0).equals("forged")) {
        f.add("S", "the relay's idempotency key should replace a stored one, arrived as " + key);
      }
      f.assertNone();
    }
  }

  /**
   * F4: a slow-loris receiver (the status line and headers, then nothing) - the send ends within
   * the send timeout and counts as a failed attempt; it never holds a slot for as long as the
   * receiver likes. Two pods, a five-second lease. I3: see the class note.
   */
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"apache", "jdk"})
  void f4_aSlowLorisReceiver_timesOut_andCountsAnAttempt(String client) {
    try (Scenario s =
            Scenario.start(
                "F4-slow-loris-" + client,
                2,
                on(
                    client,
                    "it.http.profiles=true",
                    "opentmf.outbox.lease=5s",
                    "opentmf.outbox.send-timeout=2s",
                    "opentmf.outbox.max-attempts=5",
                    "opentmf.outbox.backoff-base=200ms",
                    "opentmf.outbox.backoff-cap=1s"));
        HttpReceiver http = new HttpReceiver()) {
      // request 1 never answers (12 s, then the status); request 2 sends its headers and stalls the
      // body
      http.answer(
          "/f4/silent",
          n -> n == 1 ? new Answer(200, "", Duration.ofSeconds(12), false, Map.of()) : Answer.ok());
      http.answer(
          "/f4/loris",
          n ->
              n == 1 ? new Answer(200, "{}", Duration.ofSeconds(12), true, Map.of()) : Answer.ok());
      long silent = s.pod(0).append(row(http.url("/f4/silent"), "f4-silent"));
      long loris = s.pod(0).append(row(http.url("/f4/loris"), "f4-loris"));
      Findings f =
          s.finish(Duration.ofMinutes(2), Expect.strict().mayDuplicate(silent).mayDuplicate(loris));
      for (long id : List.of(silent, loris)) {
        String path = id == silent ? "/f4/silent" : "/f4/loris";
        f.figure(
            "%s: requests=%d, attempts booked=%d, last_error=%s"
                .formatted(
                    path,
                    http.hits(path),
                    Scenario.count("id = " + id + " and attempts > 0"),
                    Scenario.sql1("select last_error from outbox where id = " + id)));
      }
      // silent: the read timeout fails the attempt (and the retry relays), never a takeover
      if (Scenario.count("id = " + silent + " and attempts > 0") == 0) {
        f.add(
            "S",
            "/f4/silent: a receiver that held the request 12 s never failed an attempt - no read timeout on the HTTP client (%d requests, the lease 5 s)"
                .formatted(http.hits("/f4/silent")));
      } else if (http.hits("/f4/silent") > 2) {
        f.add(
            "S",
            "/f4/silent: %d requests - the held request was also taken over"
                .formatted(http.hits("/f4/silent")));
      }
      // loris: its 200 status line is the acceptance - relayed at once, the stalled body unread
      if (Scenario.count("id = " + loris + " and relayed_on is not null and attempts = 0") != 1
          || http.hits("/f4/loris") != 1) {
        f.add(
            "S",
            "/f4/loris: a 200 whose body stalls was not relayed at once on its status (%d requests)"
                .formatted(http.hits("/f4/loris")));
      }
      f.assertNone();
    }
  }

  /**
   * F5: 200 with a body, 204, 202 - relayed; a 302 - not followed into a second POST. I3: see the
   * class note.
   */
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"apache", "jdk"})
  void f5_2xxVariantsRelay_a3xxIsNeverFollowedIntoASecondPost(String client) {
    try (Scenario s = Scenario.start("F5-2xx-and-3xx-" + client, 1, on(client, HTTP));
        HttpReceiver http = new HttpReceiver()) {
      http.answer(
          "/f5/200",
          n ->
              new Answer(
                  200,
                  "{\"ok\":true}",
                  Duration.ZERO,
                  false,
                  Map.of("Content-Type", "application/json")));
      http.answer("/f5/204", n -> Answer.status(204));
      http.answer("/f5/202", n -> Answer.status(202));
      http.answer(
          "/f5/302",
          n ->
              new Answer(
                  302, "", Duration.ZERO, false, Map.of("Location", http.url("/f5/target"))));
      long r200 = s.pod(0).append(row(http.url("/f5/200"), "200"));
      long r204 = s.pod(0).append(row(http.url("/f5/204"), "204"));
      long r202 = s.pod(0).append(row(http.url("/f5/202"), "202"));
      long r302 = s.pod(0).append(row(http.url("/f5/302"), "302"));
      Findings f = s.finish(Duration.ofSeconds(60), Expect.strict());
      for (long id : List.of(r200, r204, r202)) {
        if (Scenario.count("id = " + id + " and relayed_on is not null and attempts = 0") != 1) {
          f.add("S", "a 2xx row %d was not relayed at the first attempt".formatted(id));
        }
      }
      if (http.hits("/f5/target") > 0) {
        f.add(
            "S",
            "the 302 was followed: %d request(s) to its Location"
                .formatted(http.hits("/f5/target")));
      }
      if (Scenario.count("id = " + r302 + " and relayed_on is not null and parked_on is null")
          == 1) {
        f.add(
            "S",
            "a 302 was booked RELAYED - the receiver never processed the request (the publisher's"
                + " javadoc says non-2xx throws)");
      }
      f.assertNone();
    }
  }

  /** F6's healthy receiver G: rows a second, appended over the window, each on its own key. */
  private static final int F6_G_RATE = 20;

  private static final Duration F6_WINDOW = Duration.ofSeconds(120);

  /** F6's backlog for receiver H, appended before the window. */
  private static final int F6_H_ROWS = 2_000;

  /**
   * F6's {@code send-timeout}, the library's default, and G's bound past one sweep. The HTTP
   * publisher's send bound is the larger of {@code lease} and {@code send-timeout} - two minutes
   * on the defaults, a plain-client read timeout of 98 s - so the hanging case sets its lease to
   * this too, to keep the run short.
   */
  private static final Duration F6_SEND_BOUND = Duration.ofSeconds(10);

  /**
   * F6's receiver H: how it answers, and the lease of its case. REFUSING answers a 503 at once;
   * SLOW_FAILING a 503 after 11 s, inside the default bound (two minutes); HANGING answers nothing
   * for 30 s, well past the plain client's read timeout, which ends every send to it.
   */
  enum F6Receiver {
    REFUSING(Duration.ZERO, null),
    SLOW_FAILING(Duration.ofSeconds(11), null),
    HANGING(Duration.ofSeconds(30), F6_SEND_BOUND);

    final Duration answerAfter;
    final Duration lease;

    F6Receiver(Duration answerAfter, Duration lease) {
      this.answerAfter = answerAfter;
      this.lease = lease;
    }
  }

  /**
   * F6: a hanging receiver's backlog does not hold a healthy receiver's rows - in three cases of
   * receiver H ({@link F6Receiver}): one that refuses at once (the baseline), one that fails
   * slowly, one that never answers. Two pods, the CONCURRENT lane at its default eight slots each,
   * the library's default backoff, attempts and {@code send-timeout}. 2,000 rows for H, each on
   * its own key, are appended first, so they are due or backing off through the whole run.
   * Receiver G answers at once; its rows are appended at 20 a second for two minutes, each on its
   * own key, the keys of both receivers interleaved in key order. Pass: no G row waits from its
   * append to its send longer than one sweep plus {@code send-timeout}. Read and printed: every G
   * row's wait, the share of the send slots H's sends held, the attempts H's rows paid. After the
   * window H's rows are cancelled (each once no relay holds it) and the invariants are checked as
   * for every scenario.
   */
  @Test
  void f6_aRefusingReceiversBacklog_doesNotHoldAHealthyReceiversRows() {
    f6(F6Receiver.REFUSING);
  }

  /** F6, H failing slowly: a 503 after 11 s, the lease (and so the bound) the default. */
  @Test
  @Disabled(
      "RED until its cure, OUTBOX-A-HANGING-RECEIVER-DOES-NOT-TAKE-THE-SLOTS-OF-THE-HEALTHY-ONES-1:"
          + " measured 2026-12-11 (seed 345575947323687): H held 99% of the 16 slots, 2,385 of"
          + " 2,401 G rows waited past 11 s (p50 279 s, max 348 s)")
  void f6_aSlowlyFailingReceiversBacklog_doesNotHoldAHealthyReceiversRows() {
    f6(F6Receiver.SLOW_FAILING);
  }

  /** F6, H never answering: the client's read timeout ends every send (bound 10 s). */
  @Test
  @Disabled(
      "RED until its cure, OUTBOX-A-HANGING-RECEIVER-DOES-NOT-TAKE-THE-SLOTS-OF-THE-HEALTHY-ONES-1:"
          + " measured 2026-12-11 (seed 346002284193658): H held 99% of the 16 slots, 2,376 of"
          + " 2,401 G rows waited past 11 s (p50 318 s, max 438 s)")
  void f6_aHangingReceiversBacklog_doesNotHoldAHealthyReceiversRows() {
    f6(F6Receiver.HANGING);
  }

  private static void f6(F6Receiver receiver) {
    Duration sweep = Duration.ofSeconds(1);
    List<String> overrides =
        new ArrayList<>(
            List.of(
                "opentmf.outbox.sweep-interval=" + sweep.toMillis() + "ms",
                "opentmf.outbox.send-timeout=" + F6_SEND_BOUND.toMillis() + "ms"));
    if (receiver.lease != null) {
      overrides.add("opentmf.outbox.lease=" + receiver.lease.toMillis() + "ms");
    }
    try (Scenario s =
            Scenario.start(
                "F6-receiver-" + receiver.name().toLowerCase(Locale.ROOT),
                2,
                on("apache", overrides.toArray(String[]::new)));
        HttpReceiver http = new HttpReceiver()) {
      OutboxProperties properties = s.pod(0).bean(OutboxProperties.class);
      Duration readTimeout = properties.httpReadTimeout();
      // a send to H holds its slot until H answers or the client's read timeout ends it
      Duration hold =
          receiver.answerAfter.compareTo(readTimeout) < 0 ? receiver.answerAfter : readTimeout;
      // H never answers a 2xx: a 503, at once, late, or long after the client gave up
      Answer h = new Answer(503, "", receiver.answerAfter, false, Map.of());
      http.answerEndingWith("/h", n -> h);
      Random keys = new Random(s.seed());
      List<Long> hRows = new ArrayList<>();
      for (int i = 0; i < F6_H_ROWS; i++) {
        hRows.add(s.pod(i % 2).append(row(http.url(f6Path(keys, i, "h")), "f6-h-" + i)));
      }
      List<Long> gRows = new CopyOnWriteArrayList<>();
      AtomicInteger g = new AtomicInteger();
      ScheduledExecutorService appender = Executors.newSingleThreadScheduledExecutor();
      Instant windowFrom = Instant.now();
      appender.scheduleAtFixedRate(
          () -> {
            int i = g.getAndIncrement();
            gRows.add(s.pod(i % 2).append(row(http.url(f6Path(keys, i, "g")), "f6-g-" + i)));
          },
          0,
          1_000 / F6_G_RATE,
          TimeUnit.MILLISECONDS);
      Waits.deafly(F6_WINDOW);
      appender.shutdown();
      awaitQuietly(appender);
      Instant windowTo = Instant.now();
      // G's rows drain (bounded: when H holds them, the figures say how far they got)
      boolean gDrained = true;
      try {
        await()
            .pollInterval(Duration.ofSeconds(1))
            .atMost(Duration.ofMinutes(3))
            .until(() -> gRows.stream().allMatch(HttpIT::relayed));
      } catch (ConditionTimeoutException ex) {
        gDrained = false;
      }
      Instant cancelFrom = Instant.now();
      long hAttempts = sum("attempts", hRows);
      long hRelayed = hRows.stream().filter(HttpIT::relayed).count();
      cancelAll(s.pod(0), hRows);
      // no I3 (the class note: blind to HTTP rows) - G's wait is measured here
      Findings f = s.finish(Duration.ofMinutes(3), Expect.strict().skipStarvation());
      // the figures
      Map<Long, Instant> created = createdOn(gRows);
      Map<Long, Instant> firstSend = new HashMap<>();
      for (Delivery d : Receiver.deliveries()) {
        if (d.destination().endsWith("/g")) {
          firstSend.merge(d.rowId(), d.start(), (a, b) -> a.isBefore(b) ? a : b);
        }
      }
      List<Duration> waits =
          gRows.stream()
              .map(
                  id ->
                      Duration.between(
                          created.get(id), firstSend.getOrDefault(id, Instant.now())))
              .sorted()
              .toList();
      Duration bound = sweep.plus(F6_SEND_BOUND);
      long over = waits.stream().filter(w -> w.compareTo(bound) > 0).count();
      int slots = 2 * 8;
      f.figure(
          "G: %d rows appended in %ds, %d sent before H's cancel (drained=%s); wait p50=%dms"
                  .formatted(
                      gRows.size(),
                      Duration.between(windowFrom, windowTo).toSeconds(),
                      firstSend.values().stream().filter(t -> t.isBefore(cancelFrom)).count(),
                      gDrained,
                      percentile(waits, 50).toMillis())
              + " p95=%dms p99=%dms max=%dms; over the bound %dms: %d"
                  .formatted(
                      percentile(waits, 95).toMillis(),
                      percentile(waits, 99).toMillis(),
                      waits.get(waits.size() - 1).toMillis(),
                      bound.toMillis(),
                      over));
      f.figure(
          "H: %d rows, %d requests, %d attempts booked, %d relayed by the cancel"
              .formatted(hRows.size(), http.hitsEndingWith("/h"), hAttempts, hRelayed));
      f.figure(
          "H's share of the %d send slots over the window: %d%%; per 10 s: %s"
              .formatted(
                  slots,
                  slotShare(windowFrom, windowTo, slots, hold),
                  slotSharePer(windowFrom, windowTo, Duration.ofSeconds(10), slots, hold)));
      f.figure(
          "send bound %ds, read timeout %ds, a send to H held its slot up to %ds"
              .formatted(
                  properties.sendBound().toSeconds(), readTimeout.toSeconds(), hold.toSeconds()));
      System.out.println("INVARIANTS: F6-" + receiver + " " + String.join("; ", f.figures));
      if (over > 0) {
        f.add(
            "F6",
            ("%d of %d G rows waited longer than one sweep plus one send bound of H (%dms);"
                    + " the longest %dms")
                .formatted(
                    over, waits.size(), bound.toMillis(), waits.get(waits.size() - 1).toMillis()));
      }
      f.assertNone();
    }
  }

  /** A path of its own per row; the random part first, so H's and G's keys interleave. */
  private static String f6Path(Random keys, int i, String receiver) {
    return "/f6/%08x-%05d/%s".formatted(keys.nextInt(), i, receiver);
  }

  private static boolean relayed(long id) {
    return Scenario.count("id = " + id + " and relayed_on is not null") == 1;
  }

  private static long sum(String column, List<Long> ids) {
    String sum =
        Scenario.sql1(
            "select coalesce(sum(%s), 0) from outbox where id in (%s)"
                .formatted(column, ids.stream().map(String::valueOf).collect(joining(","))));
    return Long.parseLong(sum);
  }

  private static Map<Long, Instant> createdOn(List<Long> ids) {
    Set<Long> wanted = Set.copyOf(ids);
    return Invariants.load().stream()
        .filter(r -> wanted.contains(r.id()))
        .collect(toMap(Invariants.Row::id, Invariants.Row::created));
  }

  /** Cancels every open row of {@code ids}, each once no relay holds a live lease on it. */
  private static void cancelAll(Pod pod, List<Long> ids) {
    await()
        .pollInterval(Duration.ofSeconds(1))
        .atMost(Duration.ofMinutes(4))
        .until(
            () -> {
              boolean all = true;
              for (long id : ids) {
                if (Scenario.count(
                        "id = " + id + " and coalesce(relayed_on, cancelled_on, parked_on) is null")
                    == 0) {
                  continue;
                }
                try {
                  pod.maintenance().cancel(id);
                } catch (OutboxRowInFlightException ex) {
                  all = false;
                }
              }
              return all;
            });
  }

  /**
   * H's sends' share of the slots between from and to, each send counted up to {@code hold} (the
   * client's read timeout: the receiver sees the request end only when it answers).
   */
  private static long slotShare(Instant from, Instant to, int slots, Duration hold) {
    long held = 0;
    for (Delivery d : Receiver.deliveries()) {
      if (!d.destination().endsWith("/h")) {
        continue;
      }
      Instant bounded = d.start().plus(hold);
      Instant end = d.end().isBefore(bounded) ? d.end() : bounded;
      Instant a = d.start().isAfter(from) ? d.start() : from;
      Instant b = end.isBefore(to) ? end : to;
      if (b.isAfter(a)) {
        held += Duration.between(a, b).toMillis();
      }
    }
    long room = Duration.between(from, to).toMillis() * slots;
    return room == 0 ? 0 : 100 * held / room;
  }

  private static List<Long> slotSharePer(
      Instant from, Instant to, Duration step, int slots, Duration hold) {
    List<Long> shares = new ArrayList<>();
    for (Instant a = from; a.isBefore(to); a = a.plus(step)) {
      Instant b = a.plus(step).isBefore(to) ? a.plus(step) : to;
      shares.add(slotShare(a, b, slots, hold));
    }
    return shares;
  }

  private static Duration percentile(List<Duration> sorted, int p) {
    if (sorted.isEmpty()) {
      return Duration.ZERO;
    }
    return sorted.get(Math.min(sorted.size() - 1, sorted.size() * p / 100));
  }

  private static void awaitQuietly(ScheduledExecutorService executor) {
    try {
      if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
        executor.shutdownNow();
      }
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
    }
  }

  private static String first(Request r, String header) {
    List<String> v = values(r, header);
    return v.isEmpty() ? null : v.get(0);
  }

  private static List<String> values(Request r, String header) {
    return r.headers().entrySet().stream()
        .filter(e -> e.getKey().equalsIgnoreCase(header))
        .flatMap(e -> e.getValue().stream())
        .toList();
  }
}
