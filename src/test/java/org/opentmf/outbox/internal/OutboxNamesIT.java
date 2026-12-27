package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.within;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import liquibase.command.CommandScope;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.opentmf.outbox.OutboxTestApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The waiting rows by the names a service gives them ({@code opentmf.outbox.names}), over a real
 * table and a started application whose relay is not running: what each figure counts, that a kind
 * nobody lists counts under {@code other}, that a failed reading leaves today's gauges alone, and
 * that a name that breaks the rules refuses the start. The index is {@link OutboxOptInIndexesIT}'s.
 */
@Testcontainers
@ExtendWith(OutputCaptureExtension.class)
class OutboxNamesIT {

  @Container
  static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.1-alpine3.22");

  private static final String LIBRARY = "db/changelog/opentmf-outbox.sql";
  private static final String NAMES = "db/changelog/opentmf-outbox-names.sql";
  private static final String BOTH_OPT_INS = "db/test-changelog-names.xml";
  private static final String[] TWO_NAMES = {
    "opentmf.outbox.names.orders[0]=productOrder",
    "opentmf.outbox.names.orders[1]=serviceOrder",
    "opentmf.outbox.names.print[0]=document"
  };
  private static final AtomicInteger DATABASES = new AtomicInteger();

  private String url;

  @BeforeEach
  void aFreshDatabase() throws SQLException {
    String name = "names" + DATABASES.incrementAndGet();
    execute(postgres.getJdbcUrl(), "create database " + name);
    url = postgres.getJdbcUrl().replaceAll("/[^/?]+(\\?|$)", "/" + name + "$1");
  }

  private void liquibase(String changelog) throws Exception {
    new CommandScope("update")
        .addArgumentValue("url", url)
        .addArgumentValue("username", postgres.getUsername())
        .addArgumentValue("password", postgres.getPassword())
        .addArgumentValue("changelogFile", changelog)
        .execute();
  }

  /** The application over the migrated database, its lifecycle beans (relay, refresher) idle. */
  private ConfigurableApplicationContext start(boolean priority, String... names) {
    List<String> properties =
        new ArrayList<>(
            List.of(
                "spring.application.name=outbox-names-it",
                "spring.main.banner-mode=off",
                "spring.datasource.url=" + url,
                "spring.datasource.username=" + postgres.getUsername(),
                "spring.datasource.password=" + postgres.getPassword(),
                "spring.liquibase.enabled=false",
                "spring.jpa.hibernate.ddl-auto=validate",
                "opentmf.outbox.metrics-refresh=1h",
                "opentmf.outbox.sweep-interval=1h",
                "opentmf.outbox.priority.enabled=" + priority));
    properties.addAll(Arrays.asList(names));
    return new SpringApplicationBuilder(OutboxTestApplication.class)
        .web(WebApplicationType.NONE)
        .properties(properties.toArray(String[]::new))
        .initializers(
            context ->
                context
                    .getBeanFactory()
                    .registerSingleton("testRegistry", new SimpleMeterRegistry()))
        .run();
  }

  /** One row; {@code more} are further columns with their values, as SQL. */
  private static String row(String kind, String lane, String columns, String values) {
    return ("insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,"
            + " attempts, lane, created_on, next_attempt_on%s) values ('%s', 'a', 'e', 'nowhere',"
            + " '{}', 0, %s, now() - interval '100 seconds', %s)")
        .formatted(columns, kind, lane == null ? "null" : "'" + lane + "'", values);
  }

  private static String due(String kind, String lane) {
    return row(kind, lane, "", "now() - interval '100 seconds'");
  }

  private static double gauge(ConfigurableApplicationContext context, String meter, String name) {
    return context
        .getBean(MeterRegistry.class)
        .get(meter)
        .tag(OutboxNameMetrics.TAG_NAME, name)
        .gauge()
        .value();
  }

  private static double gauge(
      ConfigurableApplicationContext context, String meter, String name, String priority) {
    return context
        .getBean(MeterRegistry.class)
        .get(meter)
        .tag(OutboxNameMetrics.TAG_NAME, name)
        .tag(OutboxMetrics.TAG_PRIORITY, priority)
        .gauge()
        .value();
  }

  private static double pending(ConfigurableApplicationContext context, String lane) {
    return context
        .getBean(MeterRegistry.class)
        .get(OutboxMetrics.PENDING)
        .tag(OutboxMetrics.TAG_LANE, lane)
        .gauge()
        .value();
  }

  private static void stopRelayAndRefresher(ConfigurableApplicationContext context) {
    context.getBean(OutboxRelay.class).stop();
    context.getBean(OutboxMetrics.class).stop();
  }

  /** Every state a row can be in, on each lane: each open row in one figure, the others in none. */
  private static final String[] ROWS = {
    due("productOrder", "ORDERED"),
    due("productOrder", null), // stamped before 1.3.0
    due("serviceOrder", "CONCURRENT"),
    row(
        "serviceOrder",
        "CONCURRENT",
        ", claimed_until",
        "now() - interval '40 seconds', now() + interval '1 hour'"), // being sent: still due
    row("productOrder", "ORDERED", ", release_at", "now(), now() + interval '1 hour'"),
    row("productOrder", "CONCURRENT", "", "now() + interval '1 hour'"), // backing off
    row(
        "productOrder",
        "ORDERED",
        ", release_at",
        "now() - interval '100 seconds', now() - interval '10 seconds'"), // its hold has passed
    row("productOrder", "ORDERED", ", parked_on", "now(), now()"),
    // parked AND held: it counts as parked, in one figure only
    row(
        "productOrder",
        "ORDERED",
        ", parked_on, release_at",
        "now(), now(), now() + interval '1 hour'"),
    row("productOrder", "ORDERED", ", relayed_on", "now(), now()"),
    row("productOrder", "ORDERED", ", cancelled_on", "now(), now()"),
    due("invoice", "ORDERED"),
    due("PRODUCTORDER", "ORDERED"), // another kind: compared exactly
    row("invoice", "CONCURRENT", ", release_at", "now(), now() + interval '1 hour'")
  };

  @Test
  void eachOpenRow_countsOnce_underItsKindsName_onBothLanes() throws Exception {
    liquibase(LIBRARY);
    liquibase(NAMES);

    try (ConfigurableApplicationContext context = start(false, TWO_NAMES)) {
      stopRelayAndRefresher(context);
      execute(url, ROWS);
      context.getBean(OutboxMetrics.class).refresh();

      assertThat(gauge(context, OutboxNameMetrics.DUE, "orders")).isEqualTo(5);
      assertThat(gauge(context, OutboxNameMetrics.HELD, "orders")).isEqualTo(2);
      assertThat(gauge(context, OutboxNameMetrics.PARKED, "orders")).isEqualTo(2);
      assertThat(gauge(context, OutboxNameMetrics.RELAY_LAG, "orders")).isCloseTo(100, within(30d));
      assertThat(gauge(context, OutboxNameMetrics.DUE, "other")).isEqualTo(2);
      assertThat(gauge(context, OutboxNameMetrics.HELD, "other")).isEqualTo(1);
      assertThat(gauge(context, OutboxNameMetrics.PARKED, "other")).isZero();
      assertThat(gauge(context, OutboxNameMetrics.DUE, "print")).isZero();
      assertThat(gauge(context, OutboxNameMetrics.RELAY_LAG, "print")).isZero();
      // the names together are today's pending of both lanes
      assertThat(pending(context, "ordered") + pending(context, "concurrent")).isEqualTo(12);
      assertThat(context.getBean(MeterRegistry.class).find(OutboxNameMetrics.PRIORITY_DUE).gauges())
          .isEmpty();
    }
  }

  @Test
  void withTheClassesOn_theConcurrentRows_countByNameAndClass() throws Exception {
    liquibase(BOTH_OPT_INS);

    try (ConfigurableApplicationContext context = start(true, TWO_NAMES)) {
      stopRelayAndRefresher(context);
      String past = "now() - interval '100 seconds'";
      execute(
          url,
          row("productOrder", "CONCURRENT", ", priority", past + ", 'HIGH'"),
          row("serviceOrder", "CONCURRENT", ", priority", past + ", 'HIGH'"),
          row("serviceOrder", "CONCURRENT", ", priority", "now() + interval '1 hour', 'LOW'"),
          row("document", "CONCURRENT", ", priority", past + ", 'NORMAL'"),
          row("document", "CONCURRENT", ", priority", past + ", null"),
          row("document", "CONCURRENT", ", priority", past + ", 'SOMETHING-NEW'"),
          row("document", "CONCURRENT", ", priority, parked_on", past + ", 'LOW', now()"),
          row("document", "ORDERED", ", priority", past + ", 'HIGH'")); // read by no class
      context.getBean(OutboxMetrics.class).refresh();

      assertThat(gauge(context, OutboxNameMetrics.PRIORITY_DUE, "orders", "high")).isEqualTo(2);
      assertThat(gauge(context, OutboxNameMetrics.PRIORITY_RELAY_LAG, "orders", "high"))
          .isCloseTo(100, within(30d));
      assertThat(gauge(context, OutboxNameMetrics.PRIORITY_HELD, "orders", "low")).isEqualTo(1);
      assertThat(gauge(context, OutboxNameMetrics.PRIORITY_DUE, "print", "normal")).isEqualTo(3);
      assertThat(gauge(context, OutboxNameMetrics.PRIORITY_PARKED, "print", "low")).isEqualTo(1);
      assertThat(gauge(context, OutboxNameMetrics.PRIORITY_DUE, "print", "high")).isZero();
      assertThat(gauge(context, OutboxNameMetrics.DUE, "print")).isEqualTo(4); // both lanes
    }
  }

  /** The statement by name fails on the database itself: the other gauges do not notice. */
  @Test
  void aReadingThatTheDatabaseRefuses_leavesTodaysGaugesAsTheyAre(CapturedOutput output)
      throws Exception {
    liquibase(LIBRARY);
    liquibase(NAMES);

    try (ConfigurableApplicationContext context = start(false, TWO_NAMES)) {
      stopRelayAndRefresher(context);
      execute(url, due("document", "ORDERED"));
      context.getBean(OutboxMetrics.class).refresh();
      assertThat(gauge(context, OutboxNameMetrics.DUE, "print")).isEqualTo(1);

      // only the reading by name reads this column
      execute(url, "alter table outbox rename column aggregate_type to kind_of_row");
      context.getBean(OutboxMetrics.class).refresh();

      assertThat(gauge(context, OutboxNameMetrics.DUE, "print")).isNaN();
      assertThat(pending(context, "ordered")).isEqualTo(1);
      assertThat(output).contains("Outbox gauges by name not refreshed");
      assertThat(output).doesNotContain("Outbox gauges not refreshed");

      execute(url, "alter table outbox rename column kind_of_row to aggregate_type");
      context.getBean(OutboxMetrics.class).refresh();
      assertThat(gauge(context, OutboxNameMetrics.DUE, "print")).isEqualTo(1);
    }
  }

  @Test
  void withoutNames_theStartNeedsNoIndex_andNoMeterByNameExists() throws Exception {
    liquibase(LIBRARY);

    try (ConfigurableApplicationContext context = start(false)) {
      assertThat(context.getBean(MeterRegistry.class).getMeters())
          .extracting(meter -> meter.getId().getName())
          .noneMatch(name -> name.startsWith("opentmf.outbox.name."));
    }
  }

  @Test
  void aNameThatBreaksTheRules_refusesTheStart_sayingWhich() throws Exception {
    liquibase(LIBRARY);
    liquibase(NAMES);

    Throwable failure =
        catchThrowable(() -> start(false, "opentmf.outbox.names.other[0]=order").close());

    assertThat(failure).hasStackTraceContaining("name 'other' is not usable");
  }

  private static void execute(String url, String... statements) throws SQLException {
    try (Connection connection =
            DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
        Statement statement = connection.createStatement()) {
      for (String each : statements) {
        statement.execute(each);
      }
    }
  }
}
