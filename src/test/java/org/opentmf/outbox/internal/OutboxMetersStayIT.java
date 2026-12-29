package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import liquibase.command.CommandScope;
import org.hibernate.resource.jdbc.spi.StatementInspector;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.opentmf.outbox.OutboxTestApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * What an application that upgrades sees of the meters it already has: for one fixed table, every
 * meter with its type, its tags and its value, and how many statements one refresh sends. The
 * expected pictures were taken from version 1.13.0. A meter that joins the family is left out of
 * the comparison by its prefix in {@link #SINCE_1_14}; one that changes a name, a tag or a value
 * is not.
 */
@Testcontainers
class OutboxMetersStayIT {

  @Container
  static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.1-alpine3.22");

  /** The meters added since the pictures were taken. */
  private static final List<String> SINCE_1_14 =
      List.of(
          "opentmf.outbox.failed",
          "opentmf.outbox.wait",
          "opentmf.outbox.send-slots.",
          "opentmf.outbox.name.lane.",
          "opentmf.outbox.receiver.parked");

  /**
   * What a service that switches nothing on sees more than with 1.13.0: read in the pod. Fourteen
   * series where they are exported - a timer is three, its count, its sum and its maximum.
   */
  private static final String JOINED =
      """
      COUNTER opentmf.outbox.failed{lane=concurrent,outcome=dropped} 0
      COUNTER opentmf.outbox.failed{lane=concurrent,outcome=parked} 0
      COUNTER opentmf.outbox.failed{lane=concurrent,outcome=retry} 0
      COUNTER opentmf.outbox.failed{lane=ordered,outcome=dropped} 0
      COUNTER opentmf.outbox.failed{lane=ordered,outcome=parked} 0
      COUNTER opentmf.outbox.failed{lane=ordered,outcome=retry} 0
      GAUGE opentmf.outbox.send-slots.busy{} 0
      GAUGE opentmf.outbox.send-slots.max{} 8
      TIMER opentmf.outbox.wait{lane=concurrent} 0
      TIMER opentmf.outbox.wait{lane=ordered} 0
      """;

  /** Every statement Hibernate sends, while a test listens. */
  public static class Statements implements StatementInspector {

    static final List<String> SENT = new CopyOnWriteArrayList<>();

    @Override
    public String inspect(String sql) {
      SENT.add(sql);
      return sql;
    }
  }

  private static final String BY_LANE =
      """
      GAUGE opentmf.outbox.in-flight{lane=concurrent} 1
      GAUGE opentmf.outbox.in-flight{lane=ordered} 0
      GAUGE opentmf.outbox.metrics-age{} fresh
      GAUGE opentmf.outbox.parked{lane=concurrent} 4
      GAUGE opentmf.outbox.parked{lane=ordered} 2
      GAUGE opentmf.outbox.pending{lane=concurrent} 6
      GAUGE opentmf.outbox.pending{lane=ordered} 5
      GAUGE opentmf.outbox.receivers.limited{} 0
      GAUGE opentmf.outbox.relay-lag{lane=concurrent} about 1000 s
      GAUGE opentmf.outbox.relay-lag{lane=ordered} about 2000 s
      GAUGE opentmf.outbox.relay.running{} 0
      COUNTER opentmf.outbox.pruned{state=cancelled} 0
      COUNTER opentmf.outbox.pruned{state=relayed} 0
      """;

  private static final String BY_NAME =
      """
      GAUGE opentmf.outbox.indexes.missing{feature=names} 0
      GAUGE opentmf.outbox.name.due{name=orders} 3
      GAUGE opentmf.outbox.name.due{name=other} 0
      GAUGE opentmf.outbox.name.held{name=orders} 1
      GAUGE opentmf.outbox.name.held{name=other} 1
      GAUGE opentmf.outbox.name.parked{name=orders} 4
      GAUGE opentmf.outbox.name.parked{name=other} 2
      GAUGE opentmf.outbox.name.relay-lag{name=orders} about 2000 s
      GAUGE opentmf.outbox.name.relay-lag{name=other} about 0 s
      """;

  /** One row, {@code age} seconds old; {@code more} are further columns with their values. */
  private static String row(
      String kind, String destination, String lane, int age, String columns, String values) {
    return ("insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,"
            + " lane, created_on, attempts, next_attempt_on%s) values ('%s', 'a', 'e', '%s', '{}',"
            + " %s, now() - interval '%d seconds', %s)")
        .formatted(columns, kind, destination, lane, age, values);
  }

  private static String parked(String kind, String destination, String lane, String lastError) {
    return row(
        kind,
        destination,
        lane,
        500,
        ", parked_on, last_error",
        "10, now(), now(), '%s'".formatted(lastError));
  }

  private static final String[] ROWS = {
    row("order", "topic", "'ORDERED'", 2000, "", "0, now() - interval '2000 seconds'"),
    row("order", "topic", "null", 1500, "", "0, now() - interval '1500 seconds'"),
    row("order", "topic", "'ORDERED'", 100, ", release_at", "0, now(), now() + interval '1 hour'"),
    row(
        "order",
        "https://hub.example/cb/4711",
        "'CONCURRENT'",
        1000,
        ", claimed_until, sending_since",
        "0, now() + interval '1 hour', now() + interval '1 hour', now()"),
    row("invoice", "topic", "'CONCURRENT'", 900, "", "3, now() + interval '1 hour'"), // backs off
    parked("order", "topic", "'ORDERED'", "KafkaException: Send failed"),
    parked("order", "topic", "null", "TerminalOutboxException: too large"),
    parked("order", "https://hub.example/cb/1", "'CONCURRENT'", "ServiceUnavailable: 503"),
    parked("order", "https://hub.example/cb/2", "'CONCURRENT'", "BadRequest: 400"),
    parked("invoice", "https://hub.example/cb/3", "'CONCURRENT'", "TerminalOutboxException: 410"),
    parked("invoice", "nowhere", "'CONCURRENT'", "given up"),
    row("order", "topic", "'ORDERED'", 3000, ", relayed_on", "0, now(), now()"),
    row("order", "topic", "'ORDERED'", 3000, ", cancelled_on", "0, now(), now()")
  };

  @BeforeAll
  static void oneFixedTable() throws Exception {
    for (String changelog :
        List.of("db/changelog/opentmf-outbox.sql", "db/changelog/opentmf-outbox-names.sql")) {
      new CommandScope("update")
          .addArgumentValue("url", postgres.getJdbcUrl())
          .addArgumentValue("username", postgres.getUsername())
          .addArgumentValue("password", postgres.getPassword())
          .addArgumentValue("changelogFile", changelog)
          .execute();
    }
    try (Connection connection =
            DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        Statement statement = connection.createStatement()) {
      // the relay is stopped before it can send: its rows would change under the picture
      for (String each : ROWS) {
        statement.execute(each);
      }
      statement.execute("alter table outbox rename to outbox_filled");
      statement.execute("create table outbox (like outbox_filled including all)");
    }
  }

  /** The application, its relay stopped over an empty table; then the fixed rows appear. */
  private static ConfigurableApplicationContext started(String... more) {
    List<String> properties =
        new ArrayList<>(
            List.of(
                "spring.application.name=outbox-meters-it",
                "spring.main.banner-mode=off",
                "spring.datasource.url=" + postgres.getJdbcUrl(),
                "spring.datasource.username=" + postgres.getUsername(),
                "spring.datasource.password=" + postgres.getPassword(),
                "spring.liquibase.enabled=false",
                "spring.jpa.hibernate.ddl-auto=none",
                "spring.jpa.properties.hibernate.session_factory.statement_inspector="
                    + Statements.class.getName(),
                "opentmf.outbox.metrics-refresh=1h",
                "opentmf.outbox.sweep-interval=1h"));
    properties.addAll(List.of(more));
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

  private static void swap(String away, String in) throws Exception {
    try (Connection connection =
            DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        Statement statement = connection.createStatement()) {
      statement.execute("alter table outbox rename to " + away);
      statement.execute("alter table " + in + " rename to outbox");
    }
  }

  /** The names of all meters behind the last picture, those that joined since included. */
  private List<String> lastMeters = List.of();

  /** The meters that joined since 1.13.0, as the last picture's application showed them. */
  private String lastJoined = "";

  /** The picture after one refresh over the fixed rows, and the statements that refresh sent. */
  private String picture(List<String> statements, String... properties) throws Exception {
    try (ConfigurableApplicationContext context = started(properties)) {
      context.getBean(OutboxRelay.class).stop();
      context.getBean(OutboxMetrics.class).stop();
      swap("outbox_empty", "outbox_filled");
      try {
        Statements.SENT.clear();
        context.getBean(OutboxMetrics.class).refresh();
        statements.addAll(Statements.SENT);
        List<Meter> meters = context.getBean(MeterRegistry.class).getMeters();
        lastMeters = meters.stream().map(meter -> meter.getId().getName()).toList();
        lastJoined = lines(meters, true);
        return lines(meters, false);
      } finally {
        swap("outbox_filled", "outbox_empty");
      }
    }
  }

  /** The library's meters, a line each: those that joined since 1.13.0, or those before. */
  private static String lines(List<Meter> meters, boolean joined) {
    return meters.stream()
        .filter(meter -> meter.getId().getName().startsWith("opentmf.outbox."))
        .filter(
            meter ->
                SINCE_1_14.stream().anyMatch(meter.getId().getName()::startsWith) == joined)
        .map(OutboxMetersStayIT::line)
        .sorted()
        .collect(Collectors.joining("\n", "", "\n"));
  }

  private static String line(Meter meter) {
    String name = meter.getId().getName();
    String tags =
        meter.getId().getTags().stream()
            .map((Tag tag) -> tag.getKey() + "=" + tag.getValue())
            .collect(Collectors.joining(",", "{", "}"));
    double value =
        StreamSupport.stream(meter.measure().spliterator(), false)
            .findFirst()
            .orElseThrow()
            .getValue();
    String shown;
    if (name.endsWith("metrics-age")) {
      shown = value < 60 ? "fresh" : "old: " + value;
    } else if (name.endsWith("relay-lag")) { // counted to the moment of the reading
      shown = "about " + Math.round(value / 100) * 100 + " s";
    } else {
      shown = value == Math.rint(value) ? String.valueOf((long) value) : String.valueOf(value);
    }
    return meter.getId().getType() + " " + name + tags + " " + shown;
  }

  private static String sorted(String... pictures) {
    return String.join("", pictures).lines().sorted().collect(Collectors.joining("\n", "", "\n"));
  }

  @Test
  void withNothingSwitchedOn_theMetersAndTheStatements_areThoseOf_1_13_0() throws Exception {
    List<String> statements = new ArrayList<>();

    assertThat(picture(statements)).isEqualTo(sorted(BY_LANE));
    assertThat(lastJoined).as("read in the pod, no statement more").isEqualTo(sorted(JOINED));

    assertThat(statements)
        .as("one refresh's statements, none of them a reading by receiver")
        .hasSize(4)
        .noneMatch(sql -> sql.contains("last_error"));
    assertThat(lastMeters)
        .noneMatch(name -> name.startsWith("opentmf.outbox.receiver."))
        .noneMatch(name -> name.startsWith("opentmf.outbox.name."));
  }

  @Test
  void withReceivers_theMetersOf_1_13_0_stayAsTheyAre_andOneStatementJoins() throws Exception {
    List<String> statements = new ArrayList<>();

    assertThat(picture(statements, "opentmf.outbox.receivers.hub[0]=https://hub.example"))
        .isEqualTo(sorted(BY_LANE));

    assertThat(statements).as("one refresh's statements").hasSize(5);
    assertThat(statements).filteredOn(sql -> sql.contains("last_error")).hasSize(1);
    assertThat(lastMeters).contains("opentmf.outbox.receiver.parked");
  }

  @Test
  void withNames_theMetersAndTheStatements_areThoseOf_1_13_0() throws Exception {
    List<String> statements = new ArrayList<>();

    assertThat(picture(statements, "opentmf.outbox.names.orders[0]=order"))
        .isEqualTo(sorted(BY_LANE, BY_NAME));

    // the four by lane, the look at the indexes, the count by name
    assertThat(statements).as("one refresh's statements").hasSize(6);
  }
}
