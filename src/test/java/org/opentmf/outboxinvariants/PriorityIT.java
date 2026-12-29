package org.opentmf.outboxinvariants;

import static org.awaitility.Awaitility.await;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.opentmf.outbox.OutboxAppend;
import org.opentmf.outbox.OutboxPriority;
import org.opentmf.outboxinvariants.Receiver.Delivery;
import org.opentmf.outboxinvariants.Receiver.Script;
import org.opentmf.outboxinvariants.Receiver.Step;

/**
 * P - the relay serves the CONCURRENT lane's rows BY PRIORITY CLASS with a reserved share
 * ({@code opentmf.outbox.priority.enabled=true}): the urgent class leaves first, the two lower
 * classes move at their shares under a standing urgent flood - with a claim's room of one row as
 * well - and an urgent row is not held by a flood of the lowest class. What the classes must NEVER
 * change is checked in every cell by the six invariants, as everywhere, and aimed at in P4: the
 * rows of one ordering key go in id order whatever their classes, never two in flight. A class
 * given while the switch is off is stored and changes nothing (P6).
 *
 * <p>{@code -Dit.priority.enabled=false} runs the cells with the switch off: P1, P2, P3 and P5
 * are then red - the proof that they see the classes - and P4 stays green: key order holds with
 * and without them.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class PriorityIT {

  private static final Duration END = Duration.ofMinutes(2);

  private static final String CLASSES =
      "opentmf.outbox.priority.enabled=" + System.getProperty("it.priority.enabled", "true");

  /** What a consumer of the classes includes: the library's changelog, then the opt-in indexes. */
  private static final String INDEXES =
      "spring.liquibase.change-log=classpath:db/test-changelog-priority.xml";

  /** The scenarios of the classes after this one run on the library's own schema again. */
  @AfterAll
  static void dropTheClassIndexes() {
    for (String index : List.of("keyed", "unkeyed", "since", "parked")) {
      Scenario.sql("drop index if exists ix_outbox_priority_" + index);
    }
    Scenario.sql(
        "delete from databasechangelog where id = 'priority-001-claim-and-gauge-indexes'");
  }

  private static String slots(int slots) {
    return "opentmf.outbox.concurrent.max-in-flight=" + slots;
  }

  /** Each row's class as the table holds it; {@code "NORMAL"} for a row without one. */
  private static Map<Long, String> classes() {
    Map<Long, String> classes = new HashMap<>();
    try (Connection c = Infra.connect();
        Statement st = c.createStatement();
        ResultSet rs = st.executeQuery("select id, coalesce(priority, 'NORMAL') from outbox")) {
      while (rs.next()) {
        classes.put(rs.getLong(1), rs.getString(2));
      }
    } catch (SQLException ex) {
      throw new IllegalStateException(ex);
    }
    return classes;
  }

  /** Every row's first send, in the order the sends started. */
  private static List<Delivery> firstSends() {
    Map<Long, Delivery> first = new HashMap<>();
    for (Delivery d : Receiver.deliveries()) {
      first.merge(d.rowId(), d, (a, b) -> a.start().isAfter(b.start()) ? b : a);
    }
    return first.values().stream().sorted(Comparator.comparing(Delivery::start)).toList();
  }

  /** When the last row of the class started its first send. */
  private static Instant lastStart(List<Delivery> sends, Map<Long, String> classes, String cls) {
    return sends.stream()
        .filter(d -> cls.equals(classes.get(d.rowId())))
        .map(Delivery::start)
        .max(Comparator.naturalOrder())
        .orElseThrow();
  }

  private static long startedBy(
      List<Delivery> sends, Map<Long, String> classes, String cls, Instant by) {
    return sends.stream()
        .filter(d -> cls.equals(classes.get(d.rowId())) && !d.start().isAfter(by))
        .count();
  }

  /**
   * P1: a backlog of 40 LOW, 40 NORMAL and - appended last, on the keys that sort last - 10 HIGH
   * rows, one row a key. The HIGH rows leave first: next to none of the others start before the
   * last of them (without the classes, nearly all 80 do).
   */
  @Test
  void p1_theUrgentClassLeavesFirst() {
    try (Scenario s = Scenario.start("P1-urgent-first", 0, CLASSES, INDEXES, slots(2))) {
      s.startPod("pod-migrate").close(); // the schema, before the backlog
      Receiver.script("inv:p1/", Script.concurrent().latency(Duration.ofMillis(20)));
      Scenario.insertConcurrent("inv:p1/a-low-", 40, 1, "LOW", true);
      Scenario.insertConcurrent("inv:p1/b-normal-", 40, 1, null, true);
      Scenario.insertConcurrent("inv:p1/c-high-", 10, 1, "HIGH", true);
      s.startPod("pod-a");
      Findings f = s.finish(END, Expect.strict());
      Map<Long, String> classes = classes();
      List<Delivery> sends = firstSends();
      Instant lastHigh = lastStart(sends, classes, "HIGH");
      long before =
          startedBy(sends, classes, "NORMAL", lastHigh)
              + startedBy(sends, classes, "LOW", lastHigh);
      f.figure("rows of the lower classes started before the last HIGH row: " + before);
      if (before > 8) {
        f.add("P1", before + " rows of the lower classes started before the last HIGH row");
      }
      f.assertNone();
    }
  }

  /**
   * P2: a standing HIGH flood beside a NORMAL and a LOW backlog that outlast it. While HIGH rows
   * are waiting, the NORMAL class gets about its 20 percent of the sends and the LOW class about
   * its 10 - with a claim's room of ONE row ({@code batch-size=1}, where a percentage of one claim
   * is no row at all) and with the default room.
   */
  @ParameterizedTest(name = "batch-size={0}")
  @ValueSource(ints = {1, 100})
  void p2_underAStandingUrgentFlood_theLowerClassesMoveAtTheirShares(int batchSize) {
    int scale = batchSize == 1 ? 1 : 4;
    try (Scenario s =
        Scenario.start(
            "P2-shares-" + batchSize,
            0,
            CLASSES,
            INDEXES,
            "opentmf.outbox.batch-size=" + batchSize,
            slots(batchSize == 1 ? 1 : 4))) {
      s.startPod("pod-migrate").close(); // the schema, before the backlog
      Receiver.script("inv:p2/", Script.concurrent().latency(Duration.ofMillis(10)));
      Scenario.insertConcurrent("inv:p2/low-", 100 * scale, 1, "LOW", true);
      Scenario.insertConcurrent("inv:p2/normal-", 100 * scale, 2, null, true);
      Scenario.insertConcurrent("inv:p2/high-", 100 * scale, 3, "HIGH", true);
      s.startPod("pod-a");
      Findings f = s.finish(END, Expect.strict());
      Map<Long, String> classes = classes();
      List<Delivery> sends = firstSends();
      // the flood stands while HIGH rows wait: up to the start of the last HIGH row but twenty
      List<Instant> highStarts =
          sends.stream()
              .filter(d -> "HIGH".equals(classes.get(d.rowId())))
              .map(Delivery::start)
              .toList();
      Instant flood = highStarts.get(highStarts.size() - 21);
      long high = startedBy(sends, classes, "HIGH", flood);
      long normal = startedBy(sends, classes, "NORMAL", flood);
      long low = startedBy(sends, classes, "LOW", flood);
      double all = high + normal + low;
      f.figure(
          "while the HIGH flood stood: HIGH %d, NORMAL %d (%.1f%%), LOW %d (%.1f%%)"
              .formatted(high, normal, 100 * normal / all, low, 100 * low / all));
      if (normal / all < 0.16 || normal / all > 0.24) {
        f.add(
            "P2",
            "the NORMAL class got %.1f%% of the sends, not about 20".formatted(100 * normal / all));
      }
      if (low / all < 0.07 || low / all > 0.13) {
        f.add(
            "P2", "the LOW class got %.1f%% of the sends, not about 10".formatted(100 * low / all));
      }
      f.assertNone();
    }
  }

  /**
   * P3: a pod drains a LOW flood of 3,000 rows, one row a key - half a minute of work for its two
   * slots - and a HIGH row is appended two seconds in, on the key that sorts last. It is sent
   * within seconds, behind no more LOW rows than were already handed to the slots - not at the end
   * of the round over the 3,000 keys, where the claim without classes sends it.
   */
  @Test
  void p3_aFloodOfTheLowestClass_doesNotHoldAnUrgentRow() {
    try (Scenario s = Scenario.start("P3-low-flood", 0, CLASSES, INDEXES, slots(2))) {
      s.startPod("pod-migrate").close(); // the schema, before the backlog
      Receiver.script("inv:p3/", Script.concurrent().latency(Duration.ofMillis(20)));
      Scenario.insertConcurrent("inv:p3/low-", 3_000, 1, "LOW", true);
      Pod pod = s.startPod("pod-a");
      Waits.deafly(Duration.ofSeconds(2));
      Instant appended = Instant.now();
      long urgent =
          pod.append(
              OutboxAppend.of("it", "urgent", "it.event.v1", "inv:p3/urgent", Map.of("a", "u"))
                  .withPriority(OutboxPriority.HIGH));
      Findings f = s.finish(END, Expect.strict());
      List<Delivery> sends = firstSends();
      Delivery sent = sends.stream().filter(d -> d.rowId() == urgent).findFirst().orElseThrow();
      Duration waited = Duration.between(appended, sent.start());
      long passedBy =
          sends.stream()
              .filter(d -> d.rowId() != urgent)
              .filter(d -> d.start().isAfter(appended) && d.start().isBefore(sent.start()))
              .count();
      f.figure("the HIGH row waited %s behind %d LOW rows".formatted(waited, passedBy));
      if (waited.compareTo(Duration.ofSeconds(4)) > 0) {
        f.add("P3", "the HIGH row waited " + waited + " behind the LOW flood");
      }
      f.assertNone();
    }
  }

  /**
   * P4: THE ORDER OF A KEY'S ROWS. Twenty keys of twelve rows each, their classes LOW, HIGH,
   * NORMAL in turn, in a flood of single-row keys of the urgent and the lowest class, two pods.
   * Every key's rows are delivered in id order, never two at once - the invariants' I2 - whatever
   * the classes: an urgent row brings the rows of its key before it along, it never passes one.
   * With a key's run of one row and of eight.
   */
  @ParameterizedTest(name = "key-run={0}")
  @ValueSource(ints = {1, 8})
  void p4_aKeysRowsKeepTheirOrder_whateverTheirClasses(int keyRun) {
    try (Scenario s =
        Scenario.start(
            "P4-key-order-" + keyRun, 0, CLASSES, INDEXES, Scenario.KEY_RUN + "=" + keyRun)) {
      s.startPod("pod-migrate").close(); // the schema, before the backlog
      Receiver.script(
          "inv:p4/", Script.concurrent().latency(Duration.ofMillis(5), Duration.ofMillis(30)));
      Scenario.insertConcurrent("inv:p4/a-low-", 200, 1, "LOW", true);
      Scenario.sql(
          """
          insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
            created_on, attempts, next_attempt_on, lane, ordering_key, priority)
          select 'it', 'k' || k, 'it.mixed.v1', 'inv:p4/mixed-' || k, '{}', now(), 0, now(),
            'CONCURRENT', 'inv:p4/mixed-' || k, (array['LOW', 'HIGH', null])[1 + (r + k) % 3]
          from generate_series(1, 12) r, generate_series(1, 20) k
          order by r, k\
          """);
      Scenario.insertConcurrent("inv:p4/z-high-", 200, 1, "HIGH", true);
      s.startPod("pod-a");
      s.startPod("pod-b");
      Findings f = s.finish(END, Expect.strict());
      // beyond I2: each mixed key's rows started in id order, one after the other
      Map<String, List<Delivery>> byKey = new HashMap<>();
      for (Delivery d : firstSends()) {
        if (d.destination().startsWith("inv:p4/mixed-")) {
          byKey.computeIfAbsent(d.destination(), key -> new ArrayList<>()).add(d);
        }
      }
      long pulled = 0;
      Map<Long, String> classes = classes();
      for (Map.Entry<String, List<Delivery>> key : byKey.entrySet()) {
        List<Delivery> sends = key.getValue();
        if (sends.size() != 12) {
          f.add("P4", "key %s: %d of its 12 rows were sent".formatted(key.getKey(), sends.size()));
        }
        for (int i = 1; i < sends.size(); i++) {
          Delivery before = sends.get(i - 1);
          Delivery after = sends.get(i);
          if (after.rowId() < before.rowId() || after.start().isBefore(before.end())) {
            f.add(
                "P4",
                "key %s: row %d (%s) started %s, row %d (%s) before it ran %s to %s"
                    .formatted(
                        key.getKey(),
                        after.rowId(),
                        classes.get(after.rowId()),
                        after.start(),
                        before.rowId(),
                        classes.get(before.rowId()),
                        before.start(),
                        before.end()));
          }
          if (!Objects.equals(classes.get(before.rowId()), "HIGH")
              && "HIGH".equals(classes.get(after.rowId()))) {
            pulled++;
          }
        }
      }
      f.figure("rows of a lower class sent right before a HIGH row of their key: " + pulled);
      f.assertNone();
    }
  }

  /**
   * P5: rows WITHOUT an ordering key go by class as well: 60 HIGH rows appended behind 600 LOW
   * ones leave first, the LOW class taking its share meanwhile and no more.
   */
  @Test
  void p5_rowsWithoutAKey_goByClassToo() {
    try (Scenario s = Scenario.start("P5-no-key", 0, CLASSES, INDEXES, slots(2))) {
      s.startPod("pod-migrate").close(); // the schema, before the backlog
      Receiver.script("inv:p5/", Script.concurrent().unkeyed().latency(Duration.ofMillis(10)));
      Scenario.insertConcurrent("inv:p5/low-", 600, 1, "LOW", false);
      Scenario.insertConcurrent("inv:p5/high-", 60, 1, "HIGH", false);
      s.startPod("pod-a");
      Findings f = s.finish(END, Expect.strict());
      Map<Long, String> classes = classes();
      List<Delivery> sends = firstSends();
      long before = startedBy(sends, classes, "LOW", lastStart(sends, classes, "HIGH"));
      f.figure("LOW rows started before the last HIGH row: " + before);
      if (before > 20) {
        f.add("P5", before + " LOW rows without a key started before the last HIGH row");
      }
      f.assertNone();
    }
  }

  /**
   * P6: the switch OFF (the default). The relay does not read the classes the rows carry: P1's
   * backlog leaves as it does without them - the HIGH rows, appended last on the keys that sort
   * last, after nearly everything else.
   */
  @Test
  void p6_aClassGivenWhileTheSwitchIsOff_changesNothing() {
    try (Scenario s =
        Scenario.start("P6-switch-off", 0, "opentmf.outbox.priority.enabled=false", slots(2))) {
      s.startPod("pod-migrate").close(); // the schema, before the backlog
      Receiver.script("inv:p6/", Script.concurrent().latency(Duration.ofMillis(20)));
      Scenario.insertConcurrent("inv:p6/a-low-", 40, 1, "LOW", true);
      Scenario.insertConcurrent("inv:p6/b-normal-", 40, 1, null, true);
      Scenario.insertConcurrent("inv:p6/c-high-", 10, 1, "HIGH", true);
      s.startPod("pod-a");
      Findings f = s.finish(END, Expect.strict());
      Map<Long, String> classes = classes();
      List<Delivery> sends = firstSends();
      Instant firstHigh =
          sends.stream()
              .filter(d -> "HIGH".equals(classes.get(d.rowId())))
              .map(Delivery::start)
              .min(Comparator.naturalOrder())
              .orElseThrow();
      long before =
          startedBy(sends, classes, "NORMAL", firstHigh)
              + startedBy(sends, classes, "LOW", firstHigh);
      f.figure("rows of the lower classes started before the first HIGH row: " + before);
      if (before < 60) {
        f.add(
            "P6",
            "only %d of the 80 other rows started before the first HIGH row".formatted(before));
      }
      f.assertNone();
    }
  }

  /**
   * P8: PODS OF MIXED SETTINGS AND VERSIONS on the one table, as in a rolling upgrade: one pod
   * with the classes on, one with them off, and one pod of the PREVIOUS RELEASE (its released
   * jar, in a child JVM - the statements that release runs). Forty keys of fifteen rows, their
   * classes LOW, HIGH, NORMAL in turn, in a flood of single-row keys. Every key's rows are
   * delivered in id order, never two at once, whichever pod sends which - the key's order rests
   * on the key locks and the re-check, which no pod reads a class for. Each pod relays its part.
   */
  @ParameterizedTest(name = "key-run={0}")
  @ValueSource(ints = {1, 8})
  void p8_podsWithTheClassesOnAndOff_andAPodOfThePreviousRelease_keepEveryKeysOrder(int keyRun) {
    try (Scenario s =
        Scenario.start("P8-mixed-pods-" + keyRun, 0, INDEXES, Scenario.KEY_RUN + "=" + keyRun)) {
      Receiver.script(
          "inv:p8/", Script.concurrent().latency(Duration.ofMillis(20), Duration.ofMillis(60)));
      s.startPod("pod-on", "opentmf.outbox.priority.enabled=true");
      s.startPod("pod-off", "opentmf.outbox.priority.enabled=false");
      ChildPod previous = s.startPreviousReleasePod("pod-previous", "inv:p8/;latency=PT0.04S");
      // a started pod is not yet a pod at work: on a loaded machine the two others had sent all
      // 1,200 rows before its first claim
      AtomicInteger round = new AtomicInteger();
      await()
          .atMost(Duration.ofSeconds(60))
          .pollInterval(Duration.ofMillis(250))
          .until(
              () -> {
                String warmUp = "inv:p8/warm-" + round.incrementAndGet() + "-";
                Scenario.insertConcurrent(warmUp, 40, 1);
                return !previous.started().isEmpty();
              });
      Scenario.insertConcurrent("inv:p8/a-low-", 300, 1, "LOW", true);
      Scenario.sql(
          """
          insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
            created_on, attempts, next_attempt_on, lane, ordering_key, priority)
          select 'it', 'k' || k, 'it.mixed.v1', 'inv:p8/mixed-' || k, '{}', now(), 0, now(),
            'CONCURRENT', 'inv:p8/mixed-' || k, (array['LOW', 'HIGH', null])[1 + (r + k) % 3]
          from generate_series(1, 15) r, generate_series(1, 40) k
          order by r, k\
          """);
      Scenario.insertConcurrent("inv:p8/z-high-", 300, 1, "HIGH", true);
      Findings f = s.finish(END, Expect.strict());
      Map<String, List<Delivery>> byKey = new HashMap<>();
      Map<String, Long> byPod = new TreeMap<>();
      for (Delivery d : firstSends()) {
        if (d.destination().startsWith("inv:p8/")
            && !d.destination().startsWith("inv:p8/warm-")) {
          byPod.merge(d.pod(), 1L, Long::sum);
        }
        if (d.destination().startsWith("inv:p8/mixed-")) {
          byKey.computeIfAbsent(d.destination(), key -> new ArrayList<>()).add(d);
        }
      }
      f.figure("rows first sent by each pod: " + byPod);
      for (String pod : List.of("pod-on", "pod-off", "pod-previous")) {
        if (byPod.getOrDefault(pod, 0L) < 20) {
          f.add(
              "P8",
              "%s sent %d rows: the cell needs all three pods at work"
                  .formatted(pod, byPod.getOrDefault(pod, 0L)));
        }
      }
      if (byKey.size() != 40) {
        f.add("P8", "%d of the 40 keys were sent".formatted(byKey.size()));
      }
      long handovers = 0;
      for (Map.Entry<String, List<Delivery>> key : byKey.entrySet()) {
        List<Delivery> sends = key.getValue();
        if (sends.size() != 15) {
          f.add("P8", "key %s: %d of its 15 rows were sent".formatted(key.getKey(), sends.size()));
        }
        for (int i = 1; i < sends.size(); i++) {
          Delivery before = sends.get(i - 1);
          Delivery after = sends.get(i);
          if (after.rowId() < before.rowId() || after.start().isBefore(before.end())) {
            f.add(
                "P8",
                "key %s: row %d started %s on %s, row %d before it ran %s to %s on %s"
                    .formatted(
                        key.getKey(),
                        after.rowId(),
                        after.start(),
                        after.pod(),
                        before.rowId(),
                        before.start(),
                        before.end(),
                        before.pod()));
          }
          if (!before.pod().equals(after.pod())) {
            handovers++;
          }
        }
      }
      f.figure("consecutive rows of a key sent by two different pods: " + handovers);
      if (handovers == 0) {
        f.add("P8", "no key was ever handed from one pod to another: the cell proved nothing");
      }
      f.assertNone();
    }
  }

  /** The ids of the rows a WHERE clause selects, on the direct link. */
  private static List<Long> ids(String where) {
    List<Long> ids = new ArrayList<>();
    try (Connection c = Infra.connect();
        Statement st = c.createStatement();
        ResultSet rs = st.executeQuery("select id from outbox where " + where + " order by id")) {
      while (rs.next()) {
        ids.add(rs.getLong(1));
      }
    } catch (SQLException ex) {
      throw new IllegalStateException(ex);
    }
    return ids;
  }

  /**
   * P7: THE CLAIM PAUSE with the classes on. A transport is paused on the pod (two failed sends
   * in a row); 200 fresh HIGH rows wait over it, on the keys that sort FIRST. They do not hide
   * the other transport's rows behind them: its 20 HIGH and 100 LOW rows are all relayed while
   * the pause stands, the HIGH ones first - and of the paused transport's rows the pod takes
   * probes only.
   */
  @Test
  void p7_aPausedTransportsUrgentBacklog_doesNotHideTheRowsBehindIt() {
    try (Scenario s =
        Scenario.start(
            "P7-claim-pause",
            1,
            CLASSES,
            INDEXES,
            "opentmf.outbox.claim-pause.after-failures=2",
            "opentmf.outbox.claim-pause.max=10m",
            "opentmf.outbox.backoff-base=500ms")) {
      Receiver.script(
          "inv:p7a-down/",
          Script.concurrent()
              .transport("t7")
              .budget(2, Duration.ofMinutes(10))
              .steps(Step.fail()));
      Receiver.script("inv:p7b/", Script.concurrent().latency(Duration.ofMillis(20)));
      long down1 = s.pod(0).append("inv:p7a-down/0-a", "p7-down-a");
      long down2 = s.pod(0).append("inv:p7a-down/0-b", "p7-down-b");
      await()
          .atMost(Duration.ofSeconds(20))
          .until(
              () ->
                  Receiver.deliveries().stream()
                          .filter(d -> d.rowId() == down1 || d.rowId() == down2)
                          .count()
                      >= 2);
      Scenario.insertConcurrent("inv:p7a-down/high-", 200, 1, "HIGH", true);
      Scenario.insertConcurrent("inv:p7b/low-", 100, 1, "LOW", true);
      Scenario.insertConcurrent("inv:p7b/high-", 20, 1, "HIGH", true);
      Instant flooded = Instant.now();
      await()
          .atMost(Duration.ofSeconds(60))
          .until(() -> Scenario.count("destination like 'inv:p7b/%' and relayed_on is null") == 0);
      Duration drained = Duration.between(flooded, Instant.now());
      Expect expect = Expect.strict().skipStarvation();
      ids("destination like 'inv:p7a-down/%'").forEach(expect::mayStayOpen);
      Findings f = s.finish(Duration.ofSeconds(5), expect);
      Map<Long, String> classes = classes();
      List<Delivery> well =
          firstSends().stream().filter(d -> d.destination().startsWith("inv:p7b/")).toList();
      long lowBeforeLastHigh =
          startedBy(well, classes, "LOW", lastStart(well, classes, "HIGH"));
      long probes =
          Receiver.deliveries().stream()
              .filter(d -> d.destination().startsWith("inv:p7a-down/high-"))
              .count();
      f.figure(
          "the other transport's 120 rows drained in %s; %d of its LOW rows started before its"
                  .formatted(drained, lowBeforeLastHigh)
              + " last HIGH row; sends over the paused transport meanwhile: " + probes);
      if (well.size() != 120) {
        f.add("P7", "%d of the other transport's 120 rows were sent".formatted(well.size()));
      }
      if (lowBeforeLastHigh > 40) {
        f.add(
            "P7",
            lowBeforeLastHigh + " LOW rows started before the last HIGH row of their transport");
      }
      if (probes > 20) {
        f.add("P7", probes + " rows were sent over the paused transport: more than its probes");
      }
      f.assertNone();
    }
  }

  /**
   * P10: A COLUMN ARRIVES UNDER A POD OF THE PREVIOUS RELEASE, as in a rolling upgrade to a release
   * that adds one: its pooled connections hold statements prepared on the table without it. A
   * server-prepared statement that returns the whole row then fails ONCE per connection ("cached
   * plan must not change result type"): a claim that fails runs again, a booking that fails behind
   * a send that succeeded leaves the row to its lease, and it is sent once more. No row is lost,
   * none parks. The column is one no release knows, so the cell holds for every previous release.
   * What it proves: a pod of the previous release, at work when the schema gains a column it does
   * not know, keeps working beside that schema, which is what every rolling upgrade asks of it.
   * Runs last, for it changes the table.
   */
  @Test
  @Order(Integer.MAX_VALUE)
  void p10_aColumnAddedUnderAPodOfThePreviousRelease_losesNoRow_andSendsSomeTwice() {
    try (Scenario s = Scenario.start("P10-column-under-load", 0)) {
      s.startPod("pod-migrate").close(); // the schema, for the pod that does not migrate
      s.startPreviousReleasePod("pod-previous", "inv:p10/;latency=PT0.02S;lease=PT5S");
      Scenario.insertConcurrent("inv:p10/", 1_500, 1);
      await()
          .atMost(Duration.ofSeconds(60))
          .until(() -> Scenario.count("relayed_on is not null") >= 500);
      Scenario.sql("alter table outbox add column of_a_later_release varchar(16)");
      long relayedBefore = Scenario.count("relayed_on is not null");
      Findings f = s.finish(END, Expect.strict().atLeastOnce().skipStarvation());
      Map<Long, Integer> sends = new HashMap<>();
      Receiver.deliveries().stream()
          .filter(d -> d.destination().startsWith("inv:p10/"))
          .forEach(d -> sends.merge(d.rowId(), 1, Integer::sum));
      long twice = sends.values().stream().filter(n -> n > 1).count();
      int most = sends.values().stream().mapToInt(Integer::intValue).max().orElse(0);
      f.figure(
          "the column added after %d of 1500 rows; %d rows sent more than once, %d times at most"
              .formatted(relayedBefore, twice, most));
      System.out.println("INVARIANTS: P10 " + String.join("; ", f.figures));
      if (relayedBefore >= 1_500) {
        f.add("P10", "every row had left before the column came: the cell proved nothing");
      }
      if (twice == 0) {
        f.add("P10", "no booking was refused: the cell proved nothing");
      }
      if (sends.size() != 1_500) {
        f.add("P10", "%d of the 1500 rows were sent".formatted(sends.size()));
      }
      f.assertNone();
    } finally {
      Scenario.sql("alter table outbox drop column if exists of_a_later_release");
    }
  }

  /**
   * P11: THE INDEXES COME AND GO UNDER LOAD. The switch is on and no index of the classes is there:
   * the pod starts, and claims without the classes - the HIGH rows of the keys that sort last wait
   * for the flood in front of them. Under a second flood the changelog's statements build the
   * indexes: the pod goes over by itself and HIGH rows leave first. One index is dropped: it goes
   * back, and HIGH rows wait again. No row is lost, sent twice or out of its key's order on the
   * way. Late in the class: Liquibase remembers in the JVM that a changelog is up to date, so what
   * this drops no later scenario would build again.
   */
  @Test
  @Order(Integer.MAX_VALUE - 1)
  void p11_theIndexesBuiltAndDroppedUnderLoad_thePodGoesOverAndBack() throws IOException {
    dropTheClassIndexes(); // an earlier scenario's
    try (Scenario s =
        Scenario.start(
            "P11-over-and-back", 0, CLASSES, slots(2), "opentmf.outbox.metrics-refresh=1s")) {
      s.startPod("pod-migrate").close(); // the library's own schema, no index of the classes
      Receiver.script("inv:p11/", Script.concurrent().latency(Duration.ofMillis(20)));
      Scenario.insertConcurrent("inv:p11/a-low-", 4_000, 1, "LOW", true);
      Pod pod = s.startPod("pod-a");
      await().atMost(Duration.ofSeconds(30)).until(() -> missingIndexes(pod) == 4);
      Waits.deafly(Duration.ofSeconds(2));
      long sentWaiting = Scenario.count("relayed_on is not null");

      for (String statement : changelogStatements()) {
        Scenario.sql(statement);
      }
      await().atMost(Duration.ofSeconds(30)).until(() -> missingIndexes(pod) == 0);
      Instant over = Instant.now();
      Scenario.insertConcurrent("inv:p11/z-over-", 5, 1, "HIGH", true);
      await()
          .atMost(Duration.ofSeconds(60))
          .until(
              () ->
                  Scenario.count("relayed_on is null and destination like 'inv:p11/z-over-%'")
                      == 0);

      Scenario.sql("drop index ix_outbox_priority_unkeyed");
      await().atMost(Duration.ofSeconds(30)).until(() -> missingIndexes(pod) == 1);
      long leftWhenBack = Scenario.count("relayed_on is null");
      Instant back = Instant.now();
      Scenario.insertConcurrent("inv:p11/z-back-", 5, 1, "HIGH", true);
      Findings f = s.finish(END, Expect.strict());

      long passedOver = lowRowsSentBefore("inv:p11/z-over-", over);
      long passedBack = lowRowsSentBefore("inv:p11/z-back-", back);
      f.figure(
          "%d rows sent without the indexes; LOW rows sent before the last HIGH one: %d with them"
                  .formatted(sentWaiting, passedOver)
              + ", %d of %d after one was dropped".formatted(passedBack, leftWhenBack));
      System.out.println("INVARIANTS: P11 " + String.join("; ", f.figures));
      if (sentWaiting == 0) {
        f.add("P11", "nothing was sent while the indexes were missing");
      }
      if (leftWhenBack < 1_000) {
        f.add("P11", "too little of the flood was left: the cell proved nothing");
      }
      if (passedOver > 400) {
        f.add("P11", passedOver + " LOW rows went before HIGH ones with the indexes there");
      }
      if (passedBack < leftWhenBack / 2) {
        f.add("P11", "HIGH rows still went first with an index dropped");
      }
      f.assertNone();
    }
  }

  /** The LOW rows whose send started after {@code since} and before the last of these rows'. */
  private static long lowRowsSentBefore(String destinations, Instant since) {
    List<Delivery> sends = firstSends();
    Instant last =
        sends.stream()
            .filter(d -> d.destination().startsWith(destinations))
            .map(Delivery::start)
            .max(Comparator.naturalOrder())
            .orElseThrow();
    return sends.stream()
        .filter(d -> d.destination().startsWith("inv:p11/a-low-"))
        .filter(d -> d.start().isAfter(since) && d.start().isBefore(last))
        .count();
  }

  /** The opt-in changelog's statements, as a service that builds the indexes itself runs them. */
  private static List<String> changelogStatements() throws IOException {
    try (InputStream in =
        PriorityIT.class.getResourceAsStream("/db/changelog/opentmf-outbox-priority.sql")) {
      return Arrays.stream(
              new String(in.readAllBytes(), StandardCharsets.UTF_8)
                  .replaceAll("(?m)^--.*$", "")
                  .split(";\\s*\\n"))
          .map(String::strip)
          .filter(each -> !each.isEmpty())
          .toList();
    }
  }

  private static double missingIndexes(Pod pod) {
    Gauge gauge =
        pod.registry().find("opentmf.outbox.indexes.missing").tag("feature", "priority").gauge();
    return gauge == null ? Double.NaN : gauge.value();
  }

  private static double gauge(Pod pod, String name, String priority) {
    Gauge gauge = pod.registry().find(name).tag("priority", priority).gauge();
    return gauge == null ? Double.NaN : gauge.value();
  }

  private static void expect(Findings f, String what, double actual, double expected) {
    f.figure("%s = %s".formatted(what, actual));
    if (Double.compare(actual, expected) != 0) {
      f.add("P9", "%s is %s, not %s".formatted(what, actual, expected));
    }
  }

  /**
   * P9: THE METERS BY CLASS, each row in its own class: 5 HIGH, 7 NORMAL (no class) and 9 LOW rows
   * are relayed and 3 LOW rows park; then 2 HIGH, 4 NORMAL and 3 LOW rows are appended on hold.
   * The gauges, the counter and the timer say exactly that, under {@code priority} = {@code
   * high}, {@code normal}, {@code low} - and the scenario's own two probe rows show the lane: the
   * CONCURRENT one is counted (as NORMAL, it has no class), the ORDERED one is not.
   */
  @Test
  void p9_theMetersByClass_countEachRowInItsOwnClass() {
    try (Scenario s =
        Scenario.start("P9-meters", 0, CLASSES, INDEXES, "opentmf.outbox.metrics-refresh=1h")) {
      s.startPod("pod-migrate").close(); // the schema, before the backlog
      Receiver.script("inv:p9/", Script.concurrent().latency(Duration.ofMillis(10)));
      Receiver.script(
          "inv:p9park/", Script.concurrent().budget(1, Duration.ofSeconds(1)).steps(Step.fail()));
      Scenario.insertConcurrent("inv:p9/high-", 5, 1, "HIGH", true);
      Scenario.insertConcurrent("inv:p9/normal-", 7, 1, null, true);
      Scenario.insertConcurrent("inv:p9/low-", 9, 1, "LOW", true);
      Scenario.insertConcurrent("inv:p9park/low-", 3, 1, "LOW", true);
      Pod pod = s.startPod("pod-a");
      await()
          .atMost(Duration.ofSeconds(30))
          .until(() -> Scenario.count("relayed_on is null and parked_on is null") == 0);
      for (String[] held : new String[][] {{"HIGH", "2"}, {null, "4"}, {"LOW", "3"}}) {
        // held from the insert itself: a row due for an instant would be relayed
        Scenario.sql(
            """
            insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
              created_on, attempts, next_attempt_on, release_at, lane, ordering_key, priority)
            select 'it', 'k' || k, 'it.flood.v1', 'inv:p9/held-%1$s-' || k, '{}', now(), 0,
              now() + interval '1 hour', now() + interval '1 hour', 'CONCURRENT',
              'inv:p9/held-%1$s-' || k, %2$s
            from generate_series(1, %3$s) k\
            """
                .formatted(held[0], held[0] == null ? "null" : "'" + held[0] + "'", held[1]));
      }
      pod.refreshGauges();
      Expect expect = Expect.strict();
      ids("destination like 'inv:p9/held-%'").forEach(expect::mayStayOpen);
      Findings f = s.finish(Duration.ofSeconds(5), expect);
      expect(f, "pending high", gauge(pod, "opentmf.outbox.priority.pending", "high"), 2);
      expect(f, "pending normal", gauge(pod, "opentmf.outbox.priority.pending", "normal"), 4);
      expect(f, "pending low", gauge(pod, "opentmf.outbox.priority.pending", "low"), 6);
      expect(f, "parked high", gauge(pod, "opentmf.outbox.priority.parked", "high"), 0);
      expect(f, "parked normal", gauge(pod, "opentmf.outbox.priority.parked", "normal"), 0);
      expect(f, "parked low", gauge(pod, "opentmf.outbox.priority.parked", "low"), 3);
      for (String priority : List.of("high", "normal", "low")) {
        expect(
            f,
            "in-flight " + priority,
            gauge(pod, "opentmf.outbox.priority.in-flight", priority),
            0);
        // a held row is not deliverable yet and a parked one is left out: no class lags
        expect(
            f,
            "relay-lag " + priority,
            gauge(pod, "opentmf.outbox.priority.relay-lag", priority),
            0);
      }
      // the end of a scenario appends two probe rows of no class, one a lane: the CONCURRENT one
      // is a NORMAL row relayed, the ORDERED one is in no meter by class
      Map<String, Integer> relayed = Map.of("high", 5, "normal", 7 + 1, "low", 9);
      relayed.forEach(
          (priority, rows) -> {
            Counter counter =
                pod.registry()
                    .find("opentmf.outbox.priority.relayed")
                    .tag("priority", priority)
                    .counter();
            expect(f, "relayed " + priority, counter == null ? Double.NaN : counter.count(), rows);
            Timer timer =
                pod.registry()
                    .find("opentmf.outbox.priority.wait")
                    .tag("priority", priority)
                    .timer();
            expect(f, "wait samples " + priority, timer == null ? Double.NaN : timer.count(), rows);
          });
      f.assertNone();
    }
  }
}
