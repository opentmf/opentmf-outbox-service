package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.net.InetSocketAddress;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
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
 * The parked rows by the names a service gives its receivers and by why they were given up ({@code
 * opentmf.outbox.receivers}), over a real table and a started application: which rows a name
 * counts, that no address ever becomes a label, how the cause is read from what a row keeps, and
 * that a failed reading leaves the other gauges alone.
 */
@Testcontainers
@ExtendWith(OutputCaptureExtension.class)
class OutboxReceiversIT {

  @Container
  static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.1-alpine3.22");

  private static final String METER = "opentmf.outbox.receiver.parked";
  private static final String TERMINAL = "TerminalOutboxException: the receiver says no";
  private static final String FAILED = "ServiceUnavailable: 503 from the receiver";
  private static final String[] RECEIVERS = {
    "opentmf.outbox.receivers.archive[0]=https://archive.example.com",
    "opentmf.outbox.receivers.archive[1]=http://Archive.internal:8080/",
    "opentmf.outbox.receivers.search[0]=https://archive.example.com/search",
    "opentmf.outbox.receivers.events[0]=comm.delivery.v1",
    "opentmf.outbox.receivers.events[1]=comm.outcome.v1",
    "opentmf.outbox.receivers.party[0]=adapter:party"
  };
  private static final AtomicInteger DATABASES = new AtomicInteger();

  private String url;

  @BeforeEach
  void aFreshMigratedDatabase() throws Exception {
    migrated("");
  }

  private void migrated(String locale) throws Exception {
    String name = "receivers" + DATABASES.incrementAndGet();
    url = postgres.getJdbcUrl();
    execute("create database " + name + locale);
    url = postgres.getJdbcUrl().replaceAll("/[^/?]+(\\?|$)", "/" + name + "$1");
    new CommandScope("update")
        .addArgumentValue("url", url)
        .addArgumentValue("username", postgres.getUsername())
        .addArgumentValue("password", postgres.getPassword())
        .addArgumentValue("changelogFile", "db/changelog/opentmf-outbox.sql")
        .execute();
  }

  private ConfigurableApplicationContext start(List<String> more, String... receivers) {
    List<String> properties =
        new ArrayList<>(
            List.of(
                "spring.application.name=outbox-receivers-it",
                "spring.main.banner-mode=off",
                "spring.datasource.url=" + url,
                "spring.datasource.username=" + postgres.getUsername(),
                "spring.datasource.password=" + postgres.getPassword(),
                "spring.liquibase.enabled=false",
                "spring.jpa.hibernate.ddl-auto=validate",
                "opentmf.outbox.metrics-refresh=1h"));
    properties.addAll(more);
    properties.addAll(List.of(receivers));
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

  /** The application with its relay and its refresher stopped, over a table that is still empty. */
  private ConfigurableApplicationContext idle(String... receivers) {
    ConfigurableApplicationContext context =
        start(List.of("opentmf.outbox.sweep-interval=1h"), receivers);
    context.getBean(OutboxRelay.class).stop();
    context.getBean(OutboxMetrics.class).stop();
    return context;
  }

  private void parked(String destination, String lane, String lastError) throws SQLException {
    row(destination, lane, lastError, "parked_on");
  }

  /** One row that stopped with this text; {@code stamps} are the columns set to now. */
  private void row(String destination, String lane, String lastError, String... stamps)
      throws SQLException {
    StringBuilder columns = new StringBuilder();
    StringBuilder values = new StringBuilder();
    for (String stamp : stamps) {
      columns.append(", ").append(stamp);
      values.append(", now()");
    }
    try (Connection connection = connect();
        PreparedStatement insert =
            connection.prepareStatement(
                "insert into outbox (aggregate_type, aggregate_id, event_type, payload, attempts,"
                    + " created_on, next_attempt_on, destination, lane, last_error"
                    + columns
                    + ") values ('t', 'a', 'e', '{}', 1, now(), now(), ?, ?, ?"
                    + values
                    + ")")) {
      insert.setString(1, destination);
      insert.setString(2, lane);
      insert.setString(3, lastError);
      insert.executeUpdate();
    }
  }

  private Connection connect() throws SQLException {
    return DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
  }

  private void execute(String... statements) throws SQLException {
    try (Connection connection = connect();
        Statement statement = connection.createStatement()) {
      for (String each : statements) {
        statement.execute(each);
      }
    }
  }

  private static List<Meter> meters(ConfigurableApplicationContext context) {
    return context.getBean(MeterRegistry.class).getMeters().stream()
        .filter(meter -> meter.getId().getName().equals(METER))
        .toList();
  }

  /** Every series that is not zero, as {@code receiver/cause}. */
  private static Map<String, Double> counted(ConfigurableApplicationContext context) {
    Map<String, Double> counted = new TreeMap<>();
    for (Meter meter : meters(context)) {
      double value = meter.measure().iterator().next().getValue();
      if (value != 0) {
        counted.put(meter.getId().getTag("receiver") + "/" + meter.getId().getTag("cause"), value);
      }
    }
    return counted;
  }

  private static double parkedByLane(ConfigurableApplicationContext context, String lane) {
    return context
        .getBean(MeterRegistry.class)
        .get("opentmf.outbox.parked")
        .tag("lane", lane)
        .gauge()
        .value();
  }

  @Test
  void aParkedRow_countsUnderItsReceiversName_andWhyItWasGivenUp_onBothLanes() throws Exception {
    try (ConfigurableApplicationContext context = idle(RECEIVERS)) {
      parked("comm.delivery.v1", "ORDERED", TERMINAL);
      parked("comm.outcome.v1", null, TERMINAL); // stamped before 1.3.0
      parked("comm.outcome.v1", "CONCURRENT", FAILED);
      parked("adapter:party", "CONCURRENT", FAILED);
      // an address's origin, whatever follows it
      parked("https://archive.example.com/documents/4711", "CONCURRENT", FAILED);
      parked("https://archive.example.com", "CONCURRENT", FAILED);
      parked("https://ARCHIVE.example.com/documents?id=4711", "CONCURRENT", FAILED);
      parked("https://archive.example.com:443/documents", "CONCURRENT", FAILED);
      parked("https://user:secret@archive.example.com/documents", "CONCURRENT", FAILED);
      parked("https://archive.example.com?id=4711", "CONCURRENT", FAILED);
      parked("https://archive.example.com#top", "CONCURRENT", FAILED);
      parked("http://archive.internal:8080/v1/documents", "CONCURRENT", TERMINAL);
      // a whole address on the list goes before its origin
      parked("https://archive.example.com/search", "CONCURRENT", TERMINAL);

      context.getBean(OutboxMetrics.class).refresh();

      assertThat(counted(context))
          .containsExactly(
              Map.entry("archive/gaveUp", 7d),
              Map.entry("archive/refused", 1d),
              Map.entry("events/gaveUp", 1d),
              Map.entry("events/refused", 2d),
              Map.entry("party/gaveUp", 1d),
              Map.entry("search/refused", 1d));
      assertThat(parkedByLane(context, "ordered") + parkedByLane(context, "concurrent"))
          .as("every parked row is in one figure")
          .isEqualTo(13);
    }
  }

  /** By that language's rules the lower case of {@code I} is no {@code i}. */
  @Test
  void aHostInUpperCase_isTheSameReceiver_inATurkishDatabaseToo() throws Exception {
    migrated(" template template0 locale_provider icu icu_locale 'tr'");
    try (ConfigurableApplicationContext context = idle(RECEIVERS)) {
      parked("https://ARCHIVE.EXAMPLE.COM/documents", "CONCURRENT", FAILED);

      context.getBean(OutboxMetrics.class).refresh();

      assertThat(counted(context)).containsExactly(Map.entry("archive/gaveUp", 1d));
    }
  }

  @Test
  void aReceiverNobodyLists_countsUnderOther() throws Exception {
    try (ConfigurableApplicationContext context = idle(RECEIVERS)) {
      parked("comm.delivery.v2", "ORDERED", FAILED);
      parked("Comm.Delivery.V1", "ORDERED", FAILED); // a topic is compared exactly
      parked("adapter:party:7", "CONCURRENT", FAILED);
      parked("http://archive.example.com/documents", "CONCURRENT", FAILED); // another scheme
      parked("https://archive.example.com:8443/documents", "CONCURRENT", FAILED); // another port
      parked("https://archive.example.com.evil.example/x", "CONCURRENT", FAILED);
      parked("https://evil.example/https://archive.example.com", "CONCURRENT", FAILED);
      // an @ behind the host is no user info
      parked("https://evil.example?for=jane@archive.example.com", "CONCURRENT", FAILED);
      parked("https://evil.example#jane@archive.example.com", "CONCURRENT", FAILED);

      context.getBean(OutboxMetrics.class).refresh();

      assertThat(counted(context)).containsExactly(Map.entry("other/gaveUp", 9d));
    }
  }

  @Test
  void aRowThatIsNotParked_isNotCounted() throws Exception {
    try (ConfigurableApplicationContext context = idle(RECEIVERS)) {
      row("comm.delivery.v1", "ORDERED", FAILED); // still tried
      row("comm.delivery.v1", "ORDERED", TERMINAL, "relayed_on"); // given up by a DROP
      row("comm.delivery.v1", "ORDERED", TERMINAL, "parked_on", "cancelled_on");
      row("comm.delivery.v1", "ORDERED", TERMINAL, "parked_on", "relayed_on");

      context.getBean(OutboxMetrics.class).refresh();

      assertThat(meters(context)).isNotEmpty();
      assertThat(counted(context)).isEmpty();
    }
  }

  /** A label is a configured name or {@code other} - whatever a row's address carries. */
  @Test
  void noAddress_andNoPartOfOne_isEverALabel() throws Exception {
    try (ConfigurableApplicationContext context = idle(RECEIVERS)) {
      parked("https://partner.example/hub/customer-4711?token=s3cret#a", "CONCURRENT", FAILED);
      parked("https://archive.example.com/documents/4711?for=jane.doe", "CONCURRENT", TERMINAL);
      parked("https://user:s3cret@partner.example/hub", "CONCURRENT", "jane.doe: s3cret 4711");
      parked("request-4711", "ORDERED", null);

      context.getBean(OutboxMetrics.class).refresh();

      assertThat(counted(context).values().stream().mapToDouble(Double::doubleValue).sum())
          .isEqualTo(4);
      assertThat(meters(context)).hasSize(5 * 3); // four names and other, three causes: no more
      assertThat(meters(context))
          .extracting(meter -> meter.getId().getTag("receiver"))
          .containsOnly("archive", "search", "events", "party", "other");
      assertThat(meters(context))
          .extracting(meter -> meter.getId().getTag("cause"))
          .containsOnly("refused", "gaveUp", "unknown");
      assertThat(meters(context)).allSatisfy(m -> assertThat(m.getId().getTags()).hasSize(2));
    }
  }

  @Test
  void theCause_isReadFromTheFailuresTypeName_andIsUnknownWithoutOne() throws Exception {
    Map<String, List<String>> texts =
        Map.of(
            "refused",
            List.of(
                "TerminalOutboxException: no",
                "TerminalOutboxException",
                "org.opentmf.outbox.TerminalOutboxException",
                "ShopTerminalOutboxException: no",
                "com.shop.Outer$ShopTerminalOutboxException"),
            "gaveUp",
            List.of(
                "KafkaException: Send failed",
                "OutboxLeaseLapsedException: the lease of the send before",
                "java.util.concurrent.TimeoutException",
                "OutboxSendError: java.lang.StackOverflowError",
                "InternalServerError: 500",
                "BadRequest: 400 from the library's own HTTP publisher", // retried like any failure
                "BadGateway: 502",
                "org.springframework.web.client.HttpServerErrorException$GatewayTimeout"),
            "unknown",
            List.of(
                "refused: a word, no type",
                "given up after ten attempts",
                "the receiver sent TerminalOutboxException: no",
                "a..TerminalOutboxException: no",
                "1TerminalOutboxException: no",
                ": no",
                "",
                "x".repeat(4000),
                "X".repeat(190) + "TerminalOutboxException: longer than any type name"));
    try (ConfigurableApplicationContext context = idle(RECEIVERS)) {
      for (List<String> each : texts.values()) {
        for (String text : each) {
          parked("comm.delivery.v1", "ORDERED", text);
        }
      }
      parked("comm.delivery.v1", "ORDERED", null);

      context.getBean(OutboxMetrics.class).refresh();

      assertThat(counted(context))
          .containsExactly(
              Map.entry("events/gaveUp", (double) texts.get("gaveUp").size()),
              Map.entry("events/refused", (double) texts.get("refused").size()),
              Map.entry("events/unknown", texts.get("unknown").size() + 1d));
    }
  }

  /** The relay itself parks both rows: what it stores is what the cause is read from. */
  @Test
  void aRowTheRelayParks_isReportedWithItsCause() throws Exception {
    HttpServer receiver = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    receiver.createContext(
        "/",
        exchange -> {
          exchange.sendResponseHeaders(400, -1);
          exchange.close();
        });
    receiver.start();
    String origin = "http://127.0.0.1:" + receiver.getAddress().getPort();
    String insert =
        "insert into outbox (aggregate_type, aggregate_id, event_type, payload, attempts, lane,"
            + " created_on, next_attempt_on, destination, client_profile) values ('t', 'a', 'e',"
            + " '{}', 0, 'CONCURRENT', now(), now(), '%s', %s)";
    execute(
        insert.formatted(origin + "/answers-400", "null"),
        insert.formatted(origin + "/never-sent", "'a-profile-nobody-knows'"));
    try (ConfigurableApplicationContext context =
        start(
            List.of("opentmf.outbox.sweep-interval=1s", "opentmf.outbox.max-attempts=1"),
            "opentmf.outbox.receivers.local[0]=" + origin)) {
      OutboxMetrics metrics = context.getBean(OutboxMetrics.class);

      await()
          .atMost(Duration.ofSeconds(30))
          .untilAsserted(
              () -> {
                metrics.refresh();
                assertThat(counted(context))
                    .containsExactly(
                        Map.entry("local/gaveUp", 1d), Map.entry("local/refused", 1d));
              });
    } finally {
      receiver.stop(0);
    }
  }

  @Test
  void aReadingThatTheDatabaseRefuses_leavesTheOtherGaugesAsTheyAre(CapturedOutput output)
      throws Exception {
    try (ConfigurableApplicationContext context = idle(RECEIVERS)) {
      parked("comm.delivery.v1", "ORDERED", TERMINAL);
      context.getBean(OutboxMetrics.class).refresh();
      assertThat(counted(context)).containsExactly(Map.entry("events/refused", 1d));

      // only this reading looks at the column
      execute(
          "alter table outbox alter column last_error type bytea"
              + " using convert_to(last_error, 'UTF8')");
      context.getBean(OutboxMetrics.class).refresh();

      assertThat(meters(context))
          .allSatisfy(m -> assertThat(m.measure().iterator().next().getValue()).isNaN());
      assertThat(parkedByLane(context, "ordered")).isEqualTo(1);
      assertThat(output).contains("Outbox gauges by receiver not refreshed");
      assertThat(output).doesNotContain("Outbox gauges not refreshed");

      execute(
          "alter table outbox alter column last_error type text"
              + " using convert_from(last_error, 'UTF8')");
      context.getBean(OutboxMetrics.class).refresh();
      assertThat(counted(context)).containsExactly(Map.entry("events/refused", 1d));
    }
  }

  @Test
  void aListThatBreaksTheRules_refusesTheStart_sayingWhich() {
    Throwable failure =
        catchThrowable(
            () -> start(List.of(), "opentmf.outbox.receivers.other[0]=comm.delivery.v1").close());

    assertThat(failure).hasStackTraceContaining("name 'other' is not usable");
  }
}
