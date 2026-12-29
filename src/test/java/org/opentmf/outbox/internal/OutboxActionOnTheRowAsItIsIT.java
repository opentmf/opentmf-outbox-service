package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;
import liquibase.command.CommandScope;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.opentmf.outbox.OutboxEvent;
import org.opentmf.outbox.OutboxMaintenanceService;
import org.opentmf.outbox.OutboxRowNotParkedException;
import org.opentmf.outbox.OutboxTestApplication;
import org.opentmf.outbox.QOutboxEvent;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.domain.PageRequest;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * An action on one row - cancel, cancel only while parked, unpark - judges the row AS IT IS under
 * its lock, whatever the caller's transaction has read of it before. Up to 1.13.0 a transaction
 * that had listed or inspected the row acted on what it had read: Hibernate gives back the row it
 * loaded first, and the lock on the row does not change that. So a row relayed or claimed between
 * the two was "cancelled" without a refusal.
 */
@Testcontainers
class OutboxActionOnTheRowAsItIsIT {

  /** What the caller's transaction does with the row before it acts on it. */
  enum ReadBefore {
    NOTHING,
    LIST,
    INSPECT
  }

  private static final String RELAYED = "relayed_on = now()";
  private static final String CANCELLED = "cancelled_on = now()";
  private static final String CLAIMED =
      "claimed_until = now() + interval '1 minute', sending_since = now()";
  private static final String GIVEN_BACK =
      "parked_on = null, attempts = 0, next_attempt_on = now()";

  @Container
  static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.1-alpine3.22");

  private static ConfigurableApplicationContext context;
  private static OutboxMaintenanceService maintenance;
  private static TransactionTemplate tx;

  @BeforeAll
  static void anApplicationWhoseRelayIsStopped() throws Exception {
    new CommandScope("update")
        .addArgumentValue("url", postgres.getJdbcUrl())
        .addArgumentValue("username", postgres.getUsername())
        .addArgumentValue("password", postgres.getPassword())
        .addArgumentValue("changelogFile", "db/changelog/opentmf-outbox.sql")
        .execute();
    context =
        new SpringApplicationBuilder(OutboxTestApplication.class)
            .web(WebApplicationType.NONE)
            .properties(
                "spring.application.name=outbox-row-as-it-is-it",
                "spring.main.banner-mode=off",
                "spring.datasource.url=" + postgres.getJdbcUrl(),
                "spring.datasource.username=" + postgres.getUsername(),
                "spring.datasource.password=" + postgres.getPassword(),
                "spring.liquibase.enabled=false",
                "spring.jpa.hibernate.ddl-auto=none",
                "opentmf.outbox.metrics-refresh=1h",
                "opentmf.outbox.sweep-interval=1h")
            .run();
    context.getBean(OutboxRelay.class).stop(); // nothing but the test touches a row
    maintenance = context.getBean(OutboxMaintenanceService.class);
    tx = new TransactionTemplate(context.getBean(PlatformTransactionManager.class));
  }

  @AfterAll
  static void close() {
    context.close();
  }

  private static Connection connection() throws SQLException {
    return DriverManager.getConnection(
        postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
  }

  /** The one value a statement answers, as PostgreSQL writes it. */
  private static String answer(String sql) {
    try (Connection connection = connection();
        Statement statement = connection.createStatement();
        ResultSet row = statement.executeQuery(sql)) {
      row.next();
      return row.getString(1);
    } catch (SQLException ex) {
      throw new IllegalStateException(ex);
    }
  }

  /** A row in its backoff after three attempts; {@code columns} with their values are added. */
  private static long row(String columns, String values) {
    return Long.parseLong(
        answer(
            ("insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,"
                    + " lane, created_on, attempts, next_attempt_on%s) values ('order', 'a', 'e',"
                    + " 'topic', '{}', 'CONCURRENT', now(), 3, now() + interval '1 hour'%s)"
                    + " returning id")
                .formatted(columns, values)));
  }

  private static long waitingRow() {
    return row("", "");
  }

  private static long parkedRow() {
    return row(", parked_on", ", now()");
  }

  /** Another pod or administrator changes the row and commits, on a connection of its own. */
  private static void meanwhile(long id, String set) {
    answer("update outbox set " + set + " where id = " + id + " returning id");
  }

  /** Everything an action could change, so that "nothing changed" is one comparison. */
  private static String state(long id) {
    return answer(
        "select concat_ws(' | ', 'relayed ' || relayed_on, 'cancelled ' || cancelled_on, 'parked '"
            + " || parked_on, 'claimed ' || claimed_until, 'attempts ' || attempts, 'next ' ||"
            + " next_attempt_on, 'error ' || last_error) from outbox where id = "
            + id);
  }

  private static boolean cancelled(long id) {
    return "t".equals(answer("select cancelled_on is not null from outbox where id = " + id));
  }

  private static void read(ReadBefore how, long id) {
    switch (how) {
      case NOTHING -> {
        // the action is the first the transaction sees of the row
      }
      case LIST ->
          assertThat(
                  maintenance.list(
                      QOutboxEvent.outboxEvent.id.eq(id), null, PageRequest.of(0, 5)))
              .hasSize(1);
      case INSPECT -> assertThat(maintenance.inspect(id)).isNotNull();
    }
  }

  /**
   * In ONE transaction: the read, then another's change, then the action - which must be refused
   * with {@code reason} and leave the row exactly as the other one left it.
   */
  private static void refused(
      ReadBefore how, long id, String change, LongConsumer action, String reason) {
    AtomicReference<String> asTheOtherLeftIt = new AtomicReference<>();
    assertThatIllegalStateException()
        .isThrownBy(
            () ->
                tx.executeWithoutResult(
                    status -> {
                      read(how, id);
                      meanwhile(id, change);
                      asTheOtherLeftIt.set(state(id));
                      action.accept(id);
                    }))
        .withMessageContaining(reason);
    assertThat(state(id)).isEqualTo(asTheOtherLeftIt.get());
  }

  // ------------------------------------------------------------------------------- the cancel

  @ParameterizedTest
  @EnumSource(ReadBefore.class)
  void aCancel_ofARowRelayedMeanwhile_isRefused(ReadBefore how) {
    long id = waitingRow();
    refused(how, id, RELAYED, maintenance::cancel, "already relayed");
  }

  @ParameterizedTest
  @EnumSource(ReadBefore.class)
  void aCancel_ofARowBeingSent_isRefused(ReadBefore how) {
    long id = waitingRow();
    refused(how, id, CLAIMED, maintenance::cancel, "claimed by a relay");
  }

  @ParameterizedTest
  @EnumSource(ReadBefore.class)
  void aCancel_ofARowCancelledMeanwhile_isRefused(ReadBefore how) {
    long id = waitingRow();
    refused(how, id, CANCELLED, maintenance::cancel, "already cancelled");
  }

  /** What the cancel is offered for: a row that waits, a parked one, one given back since. */
  @ParameterizedTest
  @EnumSource(ReadBefore.class)
  void aCancel_ofARowThatWaits_cancelsIt(ReadBefore how) {
    for (long id : new long[] {waitingRow(), parkedRow()}) {
      tx.executeWithoutResult(
          status -> {
            read(how, id);
            maintenance.cancel(id);
          });
      assertThat(cancelled(id)).isTrue();
    }
    long givenBack = parkedRow();
    tx.executeWithoutResult(
        status -> {
          read(how, givenBack);
          meanwhile(givenBack, GIVEN_BACK);
          maintenance.cancel(givenBack);
        });
    assertThat(cancelled(givenBack)).isTrue();
  }

  /** The second look never costs the caller's transaction what it wrote to the row itself. */
  @Test
  void whatTheTransactionWroteToTheRowItself_isKept() {
    long id = waitingRow();
    tx.executeWithoutResult(
        status -> {
          OutboxEvent own =
              context.getBean(OutboxEventRepository.class).findById(id).orElseThrow();
          own.setLastError("written in this transaction"); // not flushed yet
          maintenance.cancel(id);
          assertThat(own.getCancelledOn()).as("the row the transaction holds").isNotNull();
        });
    assertThat(cancelled(id)).isTrue();
    assertThat(state(id)).contains("error written in this transaction");
  }

  // ------------------------------------------------------------------------------- the unpark

  @ParameterizedTest
  @EnumSource(ReadBefore.class)
  void anUnpark_ofARowRelayedMeanwhile_isRefused(ReadBefore how) {
    long id = parkedRow();
    refused(how, id, GIVEN_BACK + ", " + RELAYED, maintenance::unpark, "already relayed");
  }

  /** Given back by another and claimed at once: a second give-back would make it due mid-send. */
  @ParameterizedTest
  @EnumSource(ReadBefore.class)
  void anUnpark_ofARowBeingSent_isRefused_andItsClaimStays(ReadBefore how) {
    long id = parkedRow();
    refused(how, id, GIVEN_BACK + ", " + CLAIMED, maintenance::unpark, "is not parked");
  }

  @ParameterizedTest
  @EnumSource(ReadBefore.class)
  void anUnpark_ofARowCancelledMeanwhile_isRefused(ReadBefore how) {
    long id = parkedRow();
    refused(how, id, CANCELLED, maintenance::unpark, "is cancelled");
  }

  @ParameterizedTest
  @EnumSource(ReadBefore.class)
  void anUnpark_ofAParkedRow_givesItBack(ReadBefore how) {
    long id = parkedRow();
    tx.executeWithoutResult(
        status -> {
          read(how, id);
          maintenance.unpark(id);
        });
    assertThat(state(id)).doesNotContain("parked").contains("attempts 0");
  }

  // ------------------------------------------------------------- the cancel only while parked

  private static OffsetDateTime parkedOn(long id) {
    return maintenance.inspect(id).parkedOn();
  }

  /** The value as an application reads it, whatever offset it is written with. */
  @Test
  void aRowParkedSinceThatInstant_isCancelled() {
    long id = parkedRow();
    maintenance.cancelParked(id, parkedOn(id));
    assertThat(cancelled(id)).isTrue();
    assertThat(maintenance.inspect(id).parkedOn()).as("kept for audit").isNotNull();

    long other = parkedRow();
    OffsetDateTime elsewhere = parkedOn(other).withOffsetSameInstant(ZoneOffset.ofHours(3));
    maintenance.cancelParked(other, OffsetDateTime.parse(elsewhere.toString()));
    assertThat(cancelled(other)).isTrue();
  }

  @ParameterizedTest
  @EnumSource(ReadBefore.class)
  void aRowGivenBackMeanwhile_isNotCancelled(ReadBefore how) {
    for (String since : new String[] {GIVEN_BACK, GIVEN_BACK + ", " + CLAIMED}) {
      long id = parkedRow();
      OffsetDateTime seen = parkedOn(id);
      assertThatThrownBy(
              () ->
                  tx.executeWithoutResult(
                      status -> {
                        read(how, id);
                        meanwhile(id, since);
                        maintenance.cancelParked(id, seen);
                      }))
          .isInstanceOfSatisfying(
              OutboxRowNotParkedException.class, ex -> assertThat(ex.parkedOn()).isNull())
          .hasMessageContaining("is not parked any more");
      assertThat(cancelled(id)).isFalse();
    }
  }

  /** The caller looked at the first parking; this is another failure, seen by nobody yet. */
  @ParameterizedTest
  @EnumSource(ReadBefore.class)
  void aRowGivenBackAndParkedAgain_isNotCancelled(ReadBefore how) {
    long id = parkedRow();
    OffsetDateTime seen = parkedOn(id);
    assertThatThrownBy(
            () ->
                tx.executeWithoutResult(
                    status -> {
                      read(how, id);
                      meanwhile(id, GIVEN_BACK);
                      meanwhile(id, "parked_on = now() + interval '1 second'");
                      maintenance.cancelParked(id, seen);
                    }))
        .isInstanceOfSatisfying(
            OutboxRowNotParkedException.class,
            ex -> assertThat(ex.parkedOn()).isAfter(seen).isEqualTo(parkedOn(id)));
    assertThat(cancelled(id)).isFalse();
  }

  /** A value that went through a type of milliseconds is another instant: refused, not guessed. */
  @Test
  void anInstantCutToMilliseconds_cancelsNothing() {
    long id = row(", parked_on", ", '2026-03-04 05:06:07.123456+00'");
    OffsetDateTime seen = parkedOn(id);
    OffsetDateTime cut = seen.truncatedTo(ChronoUnit.MILLIS);
    assertThatThrownBy(() -> maintenance.cancelParked(id, cut))
        .isInstanceOf(OutboxRowNotParkedException.class)
        .hasMessageContaining("2026-03-04T05:06:07.123456Z");
    assertThat(cancelled(id)).isFalse();

    maintenance.cancelParked(id, seen);
    assertThat(cancelled(id)).isTrue();
  }

  @Test
  void aRelayedACancelledAndAnUnknownRow_areRefusedAsByTheCancel() {
    long relayed = parkedRow();
    OffsetDateTime seen = parkedOn(relayed);
    meanwhile(relayed, GIVEN_BACK + ", " + RELAYED);
    assertThatIllegalStateException()
        .isThrownBy(() -> maintenance.cancelParked(relayed, seen))
        .withMessage("Outbox row %d is already relayed", relayed)
        .isNotInstanceOf(OutboxRowNotParkedException.class);

    long twice = parkedRow();
    OffsetDateTime parked = parkedOn(twice);
    maintenance.cancelParked(twice, parked);
    assertThatIllegalStateException()
        .isThrownBy(() -> maintenance.cancelParked(twice, parked))
        .withMessage("Outbox row %d is already cancelled", twice)
        .isNotInstanceOf(OutboxRowNotParkedException.class);

    assertThatIllegalArgumentException()
        .isThrownBy(() -> maintenance.cancelParked(-1, parked))
        .withMessage("Outbox row -1 not found");
  }

  /** Without the instant there is no condition: a mistake of the caller, no answer about a row. */
  @Test
  void withoutTheInstant_nothingIsCancelled() {
    long id = parkedRow();
    assertThatNullPointerException()
        .isThrownBy(() -> maintenance.cancelParked(id, null))
        .withMessageContaining("parkedOn");
    assertThat(cancelled(id)).isFalse();
  }

  /** Two administrators at the same moment: the one behind waits, and then sees what happened. */
  @Test
  void behindAGiveBackThatIsNotCommittedYet_itWaits_andCancelsNothing() throws Exception {
    long id = parkedRow();
    OffsetDateTime seen = parkedOn(id);
    CountDownLatch givenBack = new CountDownLatch(1);
    CountDownLatch commit = new CountDownLatch(1);
    CompletableFuture<Void> other =
        CompletableFuture.runAsync(
            () ->
                tx.executeWithoutResult(
                    status -> {
                      maintenance.unpark(id);
                      context.getBean(OutboxEventRepository.class).flush();
                      givenBack.countDown();
                      hold(commit);
                    }));
    assertThat(givenBack.await(20, TimeUnit.SECONDS)).isTrue();
    CompletableFuture<Void> cancel =
        CompletableFuture.runAsync(() -> maintenance.cancelParked(id, seen));
    try {
      await()
          .atMost(Duration.ofSeconds(20))
          .until(
              () ->
                  !"0"
                      .equals(
                          answer(
                              "select count(*) from pg_stat_activity where wait_event_type ="
                                  + " 'Lock'")));
      assertThat(cancel).isNotDone();
    } finally {
      commit.countDown();
    }
    other.get(20, TimeUnit.SECONDS);
    assertThatThrownBy(() -> cancel.get(20, TimeUnit.SECONDS))
        .hasCauseInstanceOf(OutboxRowNotParkedException.class);
    assertThat(cancelled(id)).isFalse();
  }

  private static void hold(CountDownLatch latch) {
    try {
      assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(ex);
    }
  }
}
