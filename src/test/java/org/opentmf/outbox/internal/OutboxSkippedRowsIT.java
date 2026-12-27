package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.opentmf.outbox.OutboxEvent;
import org.opentmf.outbox.OutboxProperties;
import org.opentmf.outbox.OutboxPublisher;
import org.opentmf.outbox.OutboxTestApplication;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The rows a claim LEAVES never hide the rows behind them (1.13.0), counted in claims on the real
 * engine: a backlog far larger than the skip window, for a receiver that is limited or over a
 * transport that is paused, with and without an ordering key, with the priority classes off and
 * on - and classes whose keys nothing can be served of, which cost a pass one round each. Each test
 * drives a worker of its own, one claim after another; the context's relay is parked (sweep 1h).
 */
// explicit classes (this IT sits in the internal package) switch off nested-config detection
@Import(OutboxSkippedRowsIT.Publishers.class)
@SpringBootTest(
    classes = OutboxTestApplication.class,
    properties = {
      "spring.application.name=outbox-skipped-rows-it",
      "spring.datasource.url=jdbc:tc:postgresql:18.1-alpine3.22:///skippedrows",
      "spring.datasource.driver-class-name=org.testcontainers.jdbc.ContainerDatabaseDriver",
      "spring.liquibase.change-log=classpath:db/test-changelog-priority.xml",
      "spring.jpa.hibernate.ddl-auto=validate",
      "opentmf.outbox.sweep-interval=1h"
    })
@DirtiesContext
class OutboxSkippedRowsIT {

  private static final int SLOTS = 4;

  /** The rows a limited receiver or a paused transport has waiting: fifty skip windows of 40. */
  private static final int BACKLOG = 2_000;

  /**
   * The claims the rows behind such a backlog may take: the backlog over the smallest part of the
   * window one kind of row of one class is read with (a third of 40 rows, half of it), and slack.
   */
  private static final int CLAIMS = BACKLOG / 6 + 20;

  private static final Set<Long> SENT = ConcurrentHashMap.newKeySet();

  /** What a "hang:" row's send waits for: it holds its slot until the test ends. */
  private static volatile CountDownLatch hanging = new CountDownLatch(0);

  @TestConfiguration
  static class Publishers {

    /**
     * "slow:" rows fail after 25 ms at a receiver named slow, "down:" rows at once over the
     * transport named down; a "hang:" row holds its slot, for the receiver slow, until the test
     * ends; every other row is delivered at once to a receiver named well.
     */
    @Bean
    @Order(Ordered.HIGHEST_PRECEDENCE)
    OutboxPublisher skippedRowsPublisher() {
      return new OutboxPublisher() {
        @Override
        public boolean supports(OutboxEvent event) {
          return true;
        }

        @Override
        public Lane lane(OutboxEvent event) {
          return Lane.CONCURRENT;
        }

        @Override
        public String receiver(OutboxEvent event) {
          String destination = event.getDestination();
          return destination.startsWith("slow:") || destination.startsWith("hang:")
              ? "slow"
              : "well";
        }

        @Override
        public String transport(OutboxEvent event) {
          return event.getDestination().startsWith("down:") ? "down" : null;
        }

        @Override
        public void publish(OutboxEvent event) {
          SENT.add(event.getId());
          if (event.getDestination().startsWith("hang:")) {
            try {
              assertThat(hanging.await(60, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException ex) {
              Thread.currentThread().interrupt();
            }
          }
          if (event.getDestination().startsWith("slow:")) {
            try { // the receiver's time to fail: a timed wait on a latch nobody opens
              assertThat(new CountDownLatch(1).await(25, TimeUnit.MILLISECONDS)).isFalse();
            } catch (InterruptedException ex) {
              Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("failed slowly");
          }
          if (event.getDestination().startsWith("down:")) {
            throw new IllegalStateException("out of reach");
          }
        }
      };
    }
  }

  @Autowired private OutboxEventRepository repository;
  @Autowired private OutboxPublisherRouter router;
  @Autowired private OutboxBackoff backoff;
  @Autowired private OutboxMetrics metrics;
  @Autowired private PlatformTransactionManager txManager;
  @Autowired private JdbcTemplate jdbc;
  @Autowired private DataSource dataSource;

  private final OutboxProperties properties = new OutboxProperties();
  private OutboxConcurrentLane lane;

  /** The lane's slots no hanging send holds. */
  private int free;

  private final OutboxOrderedLane orderedLane = new OutboxOrderedLane(Duration.ofSeconds(5));
  private OutboxRelayWorker worker;

  @BeforeEach
  void aWorkerOfItsOwn_onAnEmptyTable() {
    SENT.clear();
    jdbc.execute("truncate table outbox");
    properties.setBatchSize(SLOTS);
    properties.getConcurrent().setMaxInFlight(SLOTS);
    properties.getConcurrent().getSlowReceiver().setAfterFailures(2);
    properties.getConcurrent().getSlowReceiver().setSlowerThan(Duration.ofMillis(5));
    properties.getClaimPause().setAfterFailures(2);
    properties.getClaimPause().setMax(Duration.ofMinutes(10));
    aLaneOf(SLOTS, SLOTS);
  }

  /** A new worker on a lane of {@code slots} slots that claims at most {@code room} rows. */
  private void aLaneOf(int slots, int room) {
    if (lane != null) {
      lane.close();
    }
    lane = new OutboxConcurrentLane(slots, room, false, Duration.ofSeconds(5));
    free = slots;
    worker =
        new OutboxRelayWorker(
            repository,
            router,
            backoff,
            metrics,
            properties,
            List.of(),
            new TransactionTemplate(txManager),
            new TransactionTemplate(txManager),
            lane,
            orderedLane,
            OutboxClock.system(),
            OutboxSendHeartbeatFixture.idle());
  }

  @AfterEach
  void closeTheLanes() {
    hanging.countDown();
    lane.close();
    orderedLane.close();
  }

  /** {@code count} due CONCURRENT rows; a keyed row's key is its own destination. */
  private List<Long> rows(String destination, int count, boolean keyed, String priority) {
    return new ArrayList<>(
        jdbc.queryForList(
            """
            insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
              created_on, attempts, next_attempt_on, lane, ordering_key, priority)
            select 't', 'a', 'e.v1', ? || lpad(g::text, 7, '0'), '{}', now(), 0,
              now() - interval '1 second', 'CONCURRENT',
              case when ? then ? || lpad(g::text, 7, '0') end, ?
            from generate_series(1, ?) g
            returning id""",
            Long.class,
            destination,
            keyed,
            destination,
            priority,
            count));
  }

  private OutboxRelayWorker.Batch claim() {
    OutboxRelayWorker.Batch batch = worker.relayBatch(false);
    await()
        .pollInterval(Duration.ofMillis(1))
        .atMost(Duration.ofSeconds(10))
        .until(() -> lane.available() == free && lane.queued() == 0);
    return batch;
  }

  /** Two failed sends: the receiver "slow" is limited, or the transport "down" paused, from now. */
  private void leave(String destination) {
    List<Long> first = rows(destination + "0-first-", 2, true, null);
    claimsUntilSent(first, 2);
  }

  /** Claims until every row was sent; how many claims that took - at most {@code bound}. */
  private int claimsUntilSent(List<Long> rows, int bound) {
    int claims = 0;
    while (!SENT.containsAll(rows) && claims < bound) {
      claim();
      claims++;
    }
    assertThat(SENT).as("sent after %d claims", claims).containsAll(rows);
    System.out.printf("SKIPPED-ROWS: %d rows sent after %d claims%n", rows.size(), claims);
    return claims;
  }

  /**
   * The classes off. A backlog of the left rows in front, by id and by key; two rows with a key and
   * two without one behind it. Without an ordering key the backlog has no key to walk past.
   */
  @ParameterizedTest(name = "{0} backlog, keyed={1}")
  @CsvSource({"slow:, false", "slow:, true", "down:, false", "down:, true"})
  void aBacklogLeft_doesNotHideTheRowsBehindIt(String destination, boolean keyed) {
    leave(destination);
    rows(destination, BACKLOG, keyed, null);
    List<Long> behind = rows("well:", 2, false, null);
    behind.addAll(rows("well:", 2, true, null));

    claimsUntilSent(behind, CLAIMS);
  }

  /**
   * The classes on. The backlog left is HIGH; behind it rows of every class, with a key and
   * without: the window has a part for each class, so none waits for the HIGH backlog's end.
   */
  @ParameterizedTest(name = "{0} backlog, keyed={1}")
  @CsvSource({"slow:, false", "slow:, true", "down:, false", "down:, true"})
  void anUrgentBacklogLeft_doesNotHideTheRowsBehindIt_ofAnyClass(
      String destination, boolean keyed) {
    properties.getPriority().setEnabled(true);
    leave(destination);
    rows(destination, BACKLOG, keyed, "HIGH");
    List<Long> lower = new ArrayList<>();
    for (String priority : new String[] {null, "LOW"}) {
      lower.addAll(rows("well:" + priority, 20, false, priority));
      lower.addAll(rows("well:" + priority, 20, true, priority));
    }
    List<Long> urgent = rows("well:high", 2, false, "HIGH");
    urgent.addAll(rows("well:high", 2, true, "HIGH"));

    // the lower classes' windows start at their own rows: 80 rows over four slots, and slack
    claimsUntilSent(lower, 40);
    claimsUntilSent(urgent, CLAIMS);
  }

  /**
   * A quiet pod: no append and no send nudges the relay, so only the sweep claims. One sweep reads
   * on past the backlog left, not one window of it: the row behind it is sent after a few sweeps,
   * where one window a sweep took fifty.
   */
  @ParameterizedTest(name = "keyed={0}, classes={1}")
  @CsvSource({"false, false", "true, false", "false, true", "true, true"})
  void onAQuietPod_aSweepReadsOnPastTheBacklogLeft(boolean keyed, boolean classes) {
    properties.getPriority().setEnabled(classes);
    leave("slow:");
    holdTheSlowReceiversSlot();
    rows("slow:", BACKLOG, keyed, null);
    List<Long> behind = rows("well:z", 1, keyed, null);
    OutboxRelay relay =
        new OutboxRelay(
            worker,
            properties,
            lane,
            orderedLane,
            OutboxSendHeartbeatFixture.idle(),
            OutboxClock.system());

    int sweeps = 0;
    while (!SENT.containsAll(behind) && sweeps < 10) {
      relay.sweep();
      await()
          .pollInterval(Duration.ofMillis(1))
          .atMost(Duration.ofSeconds(10))
          .until(() -> lane.available() == free && lane.queued() == 0);
      sweeps++;
    }

    assertThat(SENT).as("sent after %d sweeps", sweeps).containsAll(behind);
    System.out.printf("SKIPPED-ROWS: sent after %d sweeps%n", sweeps);
  }

  /** The same, the backlog left in the class of the rows behind it. */
  @ParameterizedTest(name = "keyed={0}")
  @ValueSource(booleans = {false, true})
  void aBacklogLeft_doesNotHideTheRowsOfItsOwnClass(boolean keyed) {
    properties.getPriority().setEnabled(true);
    leave("slow:");
    rows("slow:", BACKLOG, keyed, "LOW");
    List<Long> behind = rows("well:", 2, false, "LOW");
    behind.addAll(rows("well:", 2, true, "LOW"));

    claimsUntilSent(behind, CLAIMS);
  }

  /**
   * A small room - what a busy lane gives, a slot or two at a time, and it is busy just when a
   * receiver is slow. Rows of the other kind, delivered at once, are due at every claim and fill
   * that room: the backlog left is read past all the same, a window at every claim, and the row
   * behind it is sent. The slow receiver's one slot is held meanwhile, as its probe holds it.
   *
   * @param priority the class of every row, the classes on; "off": the classes off
   */
  @ParameterizedTest(name = "room {0}, {1} backlog, keyed={2}, classes {3}")
  @CsvSource({
    "1, slow:, false, off",
    "1, slow:, true, off",
    "1, down:, false, off",
    "2, slow:, false, off",
    "2, slow:, true, off",
    "1, slow:, false, HIGH",
    "1, slow:, true, LOW",
    "1, down:, false, NORMAL",
    "2, slow:, false, LOW",
    "2, slow:, true, NORMAL"
  })
  void healthyRowsThatFillASmallRoom_doNotHideARowOfTheOtherKindBehindABacklogLeft(
      int room, String destination, boolean keyed, String priority) {
    boolean classes = !priority.equals("off");
    String rowsClass = classes ? priority : null;
    properties.getPriority().setEnabled(classes);
    aLaneOf(room + 1, room);
    leave(destination);
    holdTheSlowReceiversSlot();
    int backlog = 200;
    rows(destination, backlog, keyed, rowsClass);
    rows("well:", 600, !keyed, rowsClass);
    List<Long> behind = rows("well:z", 1, keyed, rowsClass);

    // a claim reads ten times its room of each kind; with the classes on, of both together
    claimsUntilSent(behind, backlog / (classes ? 5 * room : 10 * room) + 10);
  }

  /** A send to the slow receiver holds its slot from now on: its other rows are left. */
  private void holdTheSlowReceiversSlot() {
    hanging = new CountDownLatch(1);
    List<Long> held = rows("hang:", 1, true, null);
    free--;
    claimsUntilSent(held, 3);
  }

  /**
   * A row never passes its own key's head: the head's receiver is limited, so the head is left, and
   * the healthy row behind it in the key waits with it, whatever turns the claims take.
   */
  @ParameterizedTest(name = "classes={0}")
  @ValueSource(booleans = {false, true})
  void aRowBehindALeftHeadOfItsOwnKey_waitsWithIt(boolean classes) {
    properties.getPriority().setEnabled(classes);
    aLaneOf(2, 1);
    leave("slow:");
    holdTheSlowReceiversSlot();
    List<Long> head = rows("slow:", 1, true, "LOW");
    List<Long> behind = rows("well:", 1, true, "HIGH");
    jdbc.update(
        "update outbox set ordering_key = 'one key' where id in (?, ?)",
        head.get(0),
        behind.get(0));
    List<Long> others = rows("well:other", 5, true, null);
    others.addAll(rows("well:other", 5, false, null));

    claimsUntilSent(others, 20);
    for (int claim = 0; claim < 5; claim++) {
      claim();
    }

    assertThat(SENT).doesNotContainAnyElementsOf(head).doesNotContainAnyElementsOf(behind);
  }

  /**
   * Three classes of thousands of keys, none of them due: each class's walk goes round its keys
   * in steps of 200, all three in the same claims - 26 claims for the 5,100 keys of the largest,
   * not a new round of one class for every step of another.
   */
  @Test
  void classesWithNothingToServe_costAPassOneRound_notOnePerClassAndStep() {
    properties.getPriority().setEnabled(true);
    rows("well:a", 5_100, true, "HIGH");
    rows("well:b", 3_100, true, null);
    rows("well:c", 2_300, true, "LOW");
    jdbc.update("update outbox set next_attempt_on = now() + interval '1 hour'");

    int claims = 0;
    boolean again = true;
    while (again && claims < 500) { // what one pass of the relay does
      again = claim().concurrentFull();
      claims++;
    }
    System.out.printf("SKIPPED-ROWS: a pass over 10,500 idle keys took %d claims%n", claims);
    assertThat(claims).isBetween(26, 30);
  }

  /**
   * Another transaction holds the first HIGH keys' heads locked, more of them than a claim has
   * room for: the class's cursor goes past them, as the claim without classes does.
   */
  @Test
  void headsAnotherTransactionHoldsLocked_doNotStopTheirClass() throws SQLException {
    properties.getPriority().setEnabled(true);
    rows("well:a", 40, true, "HIGH");
    List<Long> behind = rows("well:b", 4, true, "HIGH");
    try (Connection other = dataSource.getConnection();
        Statement lock = other.createStatement()) {
      other.setAutoCommit(false);
      lock.execute("select id from outbox where destination like 'well:a%' for update");
      claimsUntilSent(behind, 20);
      assertThat(SENT).hasSize(4); // none of the locked ones
      other.rollback();
    }
  }
}
