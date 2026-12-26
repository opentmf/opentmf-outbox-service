package org.opentmf.outboxinvariants;

import static java.util.stream.Collectors.joining;
import static java.util.stream.Collectors.toMap;
import static org.awaitility.Awaitility.await;

import io.micrometer.core.instrument.MeterRegistry;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.awaitility.core.ConditionTimeoutException;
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
   * Receiver G - another origin: a receiver of its own - answers at once; its rows are appended at
   * 20 a second for two minutes, each on its own key, the keys of both receivers interleaved in
   * key order. Pass: no G row waits from its append to its send longer than one sweep plus {@code
   * send-timeout}. Read and printed: every G row's wait, the share of the send slots H's sends
   * held, the attempts H's rows paid. After the window H's rows are cancelled (each once no relay
   * holds it) and the invariants are checked as for every scenario.
   *
   * <p>The slow-failing and the hanging case hold since the slow-receiver limit (1.13.0): after
   * three sends in a row that failed only after holding their slots, H holds one slot a pod. Up
   * to 1.12.0 H's sends held 99% of the 16 slots in both: of 2,401 G rows 2,385 waited past the
   * bound with H failing slowly (p50 279 s, max 348 s), 2,376 with H hanging (p50 318 s, max
   * 438 s).
   */
  @Test
  void f6_aRefusingReceiversBacklog_doesNotHoldAHealthyReceiversRows() {
    f6(F6Receiver.REFUSING);
  }

  /** F6, H failing slowly: a 503 after 11 s, the lease (and so the bound) the default. */
  @Test
  void f6_aSlowlyFailingReceiversBacklog_doesNotHoldAHealthyReceiversRows() {
    f6(F6Receiver.SLOW_FAILING);
  }

  /** F6, H never answering: the client's read timeout ends every send (bound 10 s). */
  @Test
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
    overrides.addAll(f6Limit());
    try (Scenario s =
            Scenario.start(
                "F6-receiver-" + receiver.name().toLowerCase(Locale.ROOT),
                2,
                on("apache", overrides.toArray(String[]::new)));
        HttpReceiver http = new HttpReceiver();
        HttpReceiver healthy = new HttpReceiver()) {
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
            String url = healthy.url(f6Path(keys, i, "g"));
            gRows.add(s.pod(i % 2).append(row(url, "f6-g-" + i)));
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

  /**
   * The slow-receiver limit as a run asks for it: {@code -Dit.slow-receiver.after-failures=0}
   * switches it off, which is the lane of 1.12.0 - the slow-failing, the hanging and the degraded
   * case are then red. Nothing set: the library's default.
   */
  private static List<String> f6Limit() {
    String afterFailures = System.getProperty("it.slow-receiver.after-failures");
    return afterFailures == null
        ? List.of()
        : List.of("opentmf.outbox.concurrent.slow-receiver.after-failures=" + afterFailures);
  }

  /** How long F6's degraded receiver D mostly works before its outage, and how long that lasts. */
  private static final Duration F6_D_WORKING = Duration.ofSeconds(30);

  private static final Duration F6_D_OUTAGE = Duration.ofSeconds(45);

  /**
   * F6, a receiver that is degraded and not dead - what the slow-receiver limit (1.13.0) must not
   * cost. Receiver D answers nine requests in ten at once and fails the tenth after 2 s; then,
   * for 45 s, it fails every request after 5 s; then it answers every request at once. Receiver G
   * answers at once throughout. Rows for both are appended at 20 a second each, every row on its
   * own key, the keys interleaved. Two pods, eight slots each, the library's defaults. Pass:
   *
   * <ul>
   *   <li>no G row waits longer than one sweep plus {@code send-timeout}, in any part of the run -
   *       the limit coming and going does not show in G's wait;
   *   <li>while D mostly works, none of ITS rows waits longer than that either: its slow failures
   *       are too few in a row to limit it;
   *   <li>in the outage both pods limit D, and from 15 s into it D holds one slot a pod;
   *   <li>once D answers again, every row appended for it up to then is relayed within a minute
   *       - the rows the limit left were never attempted and are due at once - and the limit is
   *       gone on both pods.
   * </ul>
   */
  @Test
  void f6_aReceiverDegradedAndNotDead_keepsItsThroughput_andTheLimitDoesNotShowInGsWait() {
    Duration sweep = Duration.ofSeconds(1);
    List<String> overrides =
        new ArrayList<>(
            List.of(
                "opentmf.outbox.sweep-interval=" + sweep.toMillis() + "ms",
                "opentmf.outbox.send-timeout=" + F6_SEND_BOUND.toMillis() + "ms"));
    overrides.addAll(f6Limit());
    try (Scenario s =
            Scenario.start(
                "F6-receiver-degraded", 2, on("apache", overrides.toArray(String[]::new)));
        HttpReceiver degraded = new HttpReceiver();
        HttpReceiver healthy = new HttpReceiver()) {
      AtomicBoolean outage = new AtomicBoolean();
      AtomicBoolean recovered = new AtomicBoolean();
      AtomicInteger dRequests = new AtomicInteger();
      Answer late = new Answer(503, "", Duration.ofSeconds(2), false, Map.of());
      Answer down = new Answer(503, "", Duration.ofSeconds(5), false, Map.of());
      degraded.answerEndingWith(
          "/d",
          n -> {
            if (outage.get()) {
              return down;
            }
            return !recovered.get() && dRequests.incrementAndGet() % 10 == 0 ? late : Answer.ok();
          });
      Random keys = new Random(s.seed());
      List<Long> dRows = new CopyOnWriteArrayList<>();
      List<Long> gRows = new CopyOnWriteArrayList<>();
      AtomicInteger appended = new AtomicInteger();
      ScheduledExecutorService appender = Executors.newSingleThreadScheduledExecutor();
      appender.scheduleAtFixedRate(
          () -> {
            int i = appended.getAndIncrement();
            String d = degraded.url(f6Path(keys, i, "d"));
            String g = healthy.url(f6Path(keys, i, "g"));
            dRows.add(s.pod(i % 2).append(row(d, "f6-d-" + i)));
            gRows.add(s.pod(i % 2).append(row(g, "f6-g-" + i)));
          },
          0,
          1_000 / F6_G_RATE,
          TimeUnit.MILLISECONDS);
      Waits.deafly(F6_D_WORKING);
      Instant outageFrom = Instant.now();
      outage.set(true);
      Waits.deafly(F6_D_OUTAGE.minusSeconds(2));
      double limitedInTheOutage = f6Limited(s.pod(0)) + f6Limited(s.pod(1));
      Waits.deafly(Duration.ofSeconds(2));
      recovered.set(true);
      outage.set(false);
      Instant outageTo = Instant.now();
      // D's backlog: every row appended for it up to its recovery
      String backlog = "destination like '%/d' and created_on <= timestamptz '" + outageTo + "'";
      Instant drainedAt = null;
      try {
        await()
            .pollInterval(Duration.ofMillis(250))
            .atMost(Duration.ofSeconds(90))
            .until(() -> Scenario.count(backlog + " and relayed_on is null") == 0);
        drainedAt = Instant.now();
      } catch (ConditionTimeoutException ex) {
        // the figure says how far it got
      }
      long backlogRows = Scenario.count(backlog);
      long backlogLeft = Scenario.count(backlog + " and relayed_on is null");
      Waits.deafly(Duration.ofSeconds(10)); // G's wait is watched past the limit's end too
      appender.shutdown();
      awaitQuietly(appender);
      Findings f = s.finish(Duration.ofMinutes(3), Expect.strict().skipStarvation());
      double limitedAtTheEnd = f6Limited(s.pod(0)) + f6Limited(s.pod(1));
      // the figures
      Duration bound = sweep.plus(F6_SEND_BOUND);
      List<Duration> gWaits = f6Waits(gRows, "/g");
      long gOver = gWaits.stream().filter(w -> w.compareTo(bound) > 0).count();
      Map<Long, Instant> dCreated = createdOn(dRows);
      List<Long> whileWorking =
          dRows.stream()
              .filter(id -> dCreated.get(id).isBefore(outageFrom.minusSeconds(1)))
              .toList();
      List<Duration> dWaits = f6Waits(whileWorking, "/d");
      long dOver = dWaits.stream().filter(w -> w.compareTo(bound) > 0).count();
      int dAtOnce = f6AtOnce("/d", outageFrom.plusSeconds(15), outageTo);
      f.figure(
          "G: %d rows; wait p50=%dms p99=%dms max=%dms; over the bound %dms: %d"
              .formatted(
                  gRows.size(),
                  percentile(gWaits, 50).toMillis(),
                  percentile(gWaits, 99).toMillis(),
                  gWaits.get(gWaits.size() - 1).toMillis(),
                  bound.toMillis(),
                  gOver));
      f.figure(
          "D while it mostly worked: %d rows; wait p50=%dms p99=%dms max=%dms; over the bound: %d"
              .formatted(
                  whileWorking.size(),
                  percentile(dWaits, 50).toMillis(),
                  percentile(dWaits, 99).toMillis(),
                  dWaits.get(dWaits.size() - 1).toMillis(),
                  dOver));
      f.figure(
          ("D in its outage of %ds: pods limiting it %.0f of 2; its sends at once from 15 s in:"
                  + " %d; requests %d")
              .formatted(
                  Duration.between(outageFrom, outageTo).toSeconds(),
                  limitedInTheOutage,
                  dAtOnce,
                  degraded.hitsEndingWith("/d")));
      f.figure(
          "D after it: %d rows appended up to its recovery, %d left after 90 s; relayed %s"
              .formatted(
                  backlogRows,
                  backlogLeft,
                  drainedAt == null
                      ? "not within 90 s"
                      : Duration.between(outageTo, drainedAt).toMillis() + " ms after it")
              + "; pods still limiting it at the end: %.0f".formatted(limitedAtTheEnd));
      System.out.println("INVARIANTS: F6-DEGRADED " + String.join("; ", f.figures));
      if (gOver > 0) {
        f.add(
            "F6",
            "%d of %d G rows waited longer than %dms; the longest %dms"
                .formatted(
                    gOver,
                    gWaits.size(),
                    bound.toMillis(),
                    gWaits.get(gWaits.size() - 1).toMillis()));
      }
      if (dOver > 0) {
        f.add(
            "F6",
            "while D mostly worked, %d of %d of its rows waited longer than %dms; the longest %dms"
                .formatted(
                    dOver,
                    dWaits.size(),
                    bound.toMillis(),
                    dWaits.get(dWaits.size() - 1).toMillis()));
      }
      if (limitedInTheOutage < 2) {
        f.add("F6", "in D's outage %.0f of 2 pods limited it".formatted(limitedInTheOutage));
      }
      if (dAtOnce > 2) {
        f.add("F6", "from 15 s into its outage D held %d slots at once, not 2".formatted(dAtOnce));
      }
      if (drainedAt == null || Duration.between(outageTo, drainedAt).toSeconds() > 60) {
        f.add(
            "F6",
            "D's %d rows were not all relayed within a minute of its recovery (%d left after 90 s)"
                .formatted(backlogRows, backlogLeft));
      }
      if (limitedAtTheEnd > 0) {
        f.add("F6", "%.0f pods still limit D at the end".formatted(limitedAtTheEnd));
      }
      f.assertNone();
    }
  }

  /** How many receivers the pod limits now: its {@code receivers.limited} gauge. */
  private static double f6Limited(Pod pod) {
    return pod.bean(MeterRegistry.class).get("opentmf.outbox.receivers.limited").gauge().value();
  }

  /** Each row's wait from its append to its first send, to paths ending so; sorted. */
  private static List<Duration> f6Waits(List<Long> ids, String suffix) {
    Map<Long, Instant> created = createdOn(ids);
    Map<Long, Instant> firstSend = new HashMap<>();
    for (Delivery d : Receiver.deliveries()) {
      if (d.destination().endsWith(suffix)) {
        firstSend.merge(d.rowId(), d.start(), (a, b) -> a.isBefore(b) ? a : b);
      }
    }
    return ids.stream()
        .map(id -> Duration.between(created.get(id), firstSend.getOrDefault(id, Instant.now())))
        .sorted()
        .toList();
  }

  /** The most sends to paths ending so that ran at once between two instants. */
  private static int f6AtOnce(String suffix, Instant from, Instant to) {
    List<Map.Entry<Instant, Integer>> edges = new ArrayList<>();
    for (Delivery d : Receiver.deliveries()) {
      if (d.destination().endsWith(suffix) && d.end().isAfter(from) && d.start().isBefore(to)) {
        edges.add(Map.entry(d.start().isAfter(from) ? d.start() : from, 1));
        edges.add(Map.entry(d.end().isBefore(to) ? d.end() : to, -1));
      }
    }
    edges.sort(
        Map.Entry.<Instant, Integer>comparingByKey().thenComparing(Map.Entry.comparingByValue()));
    int atOnce = 0;
    int most = 0;
    for (Map.Entry<Instant, Integer> edge : edges) {
      atOnce += edge.getValue();
      most = Math.max(most, atOnce);
    }
    return most;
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
