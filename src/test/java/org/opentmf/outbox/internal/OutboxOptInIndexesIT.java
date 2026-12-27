package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import liquibase.Liquibase;
import liquibase.command.CommandScope;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import liquibase.resource.DirectoryResourceAccessor;
import liquibase.resource.ResourceAccessor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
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
 * The opt-in indexes - the four of the priority classes, the one of the count by name - as a
 * started service meets them: missing, invalid, built while it runs, dropped again, of another
 * shape. None of it ever refuses a start: the feature waits, says so with one WARN and a gauge,
 * and goes over by itself. A service that switches neither on is never looked at.
 */
@Testcontainers
@ExtendWith(OutputCaptureExtension.class)
class OutboxOptInIndexesIT {

  @Container
  static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.1-alpine3.22");

  private static final String LIBRARY = "db/changelog/opentmf-outbox.sql";
  private static final String PRIORITY = "db/changelog/opentmf-outbox-priority.sql";
  private static final String NAMES = "db/changelog/opentmf-outbox-names.sql";
  private static final String CLASSES_ON = "opentmf.outbox.priority.enabled=true";
  private static final String A_NAME = "opentmf.outbox.names.print[0]=document";
  private static final String MISSING = "opentmf.outbox.indexes.missing";
  private static final String FEATURE = "feature";
  private static final String[] CLASS_INDEXES = {
    "ix_outbox_priority_keyed",
    "ix_outbox_priority_unkeyed",
    "ix_outbox_priority_since",
    "ix_outbox_priority_parked"
  };
  private static final AtomicInteger DATABASES = new AtomicInteger();

  private String url;

  /** A fresh database with the library's own changelog, and no opt-in index. */
  @BeforeEach
  void aDatabaseWithoutTheOptIns() throws Exception {
    String name = "optin" + DATABASES.incrementAndGet();
    execute(postgres.getJdbcUrl(), "create database " + name);
    url = postgres.getJdbcUrl().replaceAll("/[^/?]+(\\?|$)", "/" + name + "$1");
    liquibase(LIBRARY);
  }

  private void liquibase(String changelog) throws Exception {
    new CommandScope("update")
        .addArgumentValue("url", url)
        .addArgumentValue("username", postgres.getUsername())
        .addArgumentValue("password", postgres.getPassword())
        .addArgumentValue("changelogFile", changelog)
        .execute();
  }

  /** The application, its gauges refreshed once by its start and then only by the test. */
  private ConfigurableApplicationContext start(String... more) {
    String[] base = {
      "spring.application.name=outbox-opt-in-it",
      "spring.main.banner-mode=off",
      "spring.datasource.url=" + url,
      "spring.datasource.username=" + postgres.getUsername(),
      "spring.datasource.password=" + postgres.getPassword(),
      "spring.liquibase.enabled=false",
      "spring.jpa.hibernate.ddl-auto=validate",
      "opentmf.outbox.metrics-refresh=1h",
      "opentmf.outbox.sweep-interval=1h"
    };
    String[] properties = Arrays.copyOf(base, base.length + more.length);
    System.arraycopy(more, 0, properties, base.length, more.length);
    ConfigurableApplicationContext context =
        new SpringApplicationBuilder(OutboxTestApplication.class)
            .web(WebApplicationType.NONE)
            .properties(properties)
            .initializers(
                each ->
                    each.getBeanFactory()
                        .registerSingleton("testRegistry", new SimpleMeterRegistry()))
            .run();
    context.getBean(OutboxRelay.class).stop();
    context.getBean(OutboxMetrics.class).stop(); // the start's refresh has ended
    context.getBean(OutboxMetrics.class).refresh();
    return context;
  }

  private static void refresh(ConfigurableApplicationContext context) {
    context.getBean(OutboxMetrics.class).refresh();
  }

  private static double gauge(
      ConfigurableApplicationContext context, String meter, String tag, String value) {
    return context.getBean(MeterRegistry.class).get(meter).tag(tag, value).gauge().value();
  }

  private static double missing(ConfigurableApplicationContext context, String feature) {
    return gauge(context, MISSING, FEATURE, feature);
  }

  private static double pendingNormal(ConfigurableApplicationContext context) {
    return gauge(context, OutboxMetrics.PRIORITY_PENDING, OutboxMetrics.TAG_PRIORITY, "normal");
  }

  private static double dueOther(ConfigurableApplicationContext context) {
    return gauge(context, OutboxNameMetrics.DUE, OutboxNameMetrics.TAG_NAME, "other");
  }

  private static double pendingOrdered(ConfigurableApplicationContext context) {
    return gauge(context, OutboxMetrics.PENDING, OutboxMetrics.TAG_LANE, "ordered");
  }

  private static List<String> lines(CapturedOutput output, String level, String text) {
    return output
        .toString()
        .lines()
        .filter(line -> line.contains(" " + level + " ") && line.contains(text))
        .toList();
  }

  @Test
  void theClassesOn_withoutTheirIndexes_startAndWait_thenGoOver_andBackWhenOneIsDropped(
      CapturedOutput output) throws Exception {
    try (ConfigurableApplicationContext context = start(CLASSES_ON)) {
      assertThat(missing(context, "priority")).isEqualTo(4);
      assertThat(pendingNormal(context)).as("not known, never a misleading zero").isNaN();
      assertThat(pendingOrdered(context)).as("the gauges by lane are read").isZero();
      refresh(context);
      assertThat(lines(output, "WARN", "opentmf.outbox.priority.enabled is true"))
          .as("one line, not one a look")
          .singleElement()
          .asString()
          .contains(String.join(", ", CLASS_INDEXES))
          .contains("invalid: []")
          .contains(PRIORITY);

      liquibase(PRIORITY); // built by whom ever, while the service runs
      refresh(context);

      assertThat(missing(context, "priority")).isZero();
      assertThat(pendingNormal(context)).isZero();
      assertThat(lines(output, "INFO", "opentmf.outbox.priority.enabled")).hasSize(1);

      execute(url, "drop index ix_outbox_priority_since");
      refresh(context);

      assertThat(missing(context, "priority")).isEqualTo(1);
      assertThat(pendingNormal(context)).isNaN();
      assertThat(lines(output, "WARN", "missing: [ix_outbox_priority_since]")).hasSize(1);
    }
  }

  @Test
  void aNameGiven_withoutTheIndex_startsAndWaits_thenGoesOver_andBack(CapturedOutput output)
      throws Exception {
    try (ConfigurableApplicationContext context = start(A_NAME)) {
      assertThat(missing(context, "names")).isEqualTo(1);
      assertThat(dueOther(context)).isNaN();
      assertThat(pendingOrdered(context)).isZero();
      assertThat(lines(output, "WARN", "opentmf.outbox.names is set"))
          .singleElement()
          .asString()
          .contains("missing: [ix_outbox_names], invalid: []")
          .contains(NAMES);
      assertThat(output).doesNotContain("Outbox gauges by name not refreshed"); // never asked

      liquibase(NAMES);
      refresh(context);
      assertThat(missing(context, "names")).isZero();
      assertThat(dueOther(context)).isZero();

      execute(url, "drop index ix_outbox_names");
      refresh(context);
      assertThat(missing(context, "names")).isEqualTo(1);
      assertThat(dueOther(context)).isNaN();
    }
  }

  /** What a failed CREATE INDEX CONCURRENTLY leaves behind: there, never read, and named so. */
  @Test
  void anInvalidIndex_isNamedInvalid_andBuiltAgainByTheRunningService(CapturedOutput output)
      throws Exception {
    liquibase(PRIORITY);
    liquibase(NAMES);
    execute(url, invalid("ix_outbox_priority_parked"), invalid("ix_outbox_names"));

    try (ConfigurableApplicationContext context = start(CLASSES_ON, A_NAME)) {
      assertThat(missing(context, "priority")).isEqualTo(1);
      assertThat(missing(context, "names")).isEqualTo(1);
      assertThat(lines(output, "WARN", "missing: [], invalid: [ix_outbox_priority_parked]"))
          .hasSize(1);
      assertThat(lines(output, "WARN", "missing: [], invalid: [ix_outbox_names]")).hasSize(1);

      // the recipe of README: drop the invalid one, then the changelog's own statements
      execute(url, statementsOf(NAMES, "ix_outbox_names"));
      execute(url, statementsOf(PRIORITY, "ix_outbox_priority_parked"));
      refresh(context);

      assertThat(missing(context, "priority")).isZero();
      assertThat(missing(context, "names")).isZero();
    }
  }

  @Test
  void neitherSwitchedOn_nothingIsLookedAt_andNoGaugeTells(CapturedOutput output) {
    try (ConfigurableApplicationContext context = start()) {
      assertThat(context.getBean(MeterRegistry.class).getMeters())
          .extracting(meter -> meter.getId().getName())
          .noneMatch(
              name ->
                  name.startsWith("opentmf.outbox.name.")
                      || name.startsWith("opentmf.outbox.priority.")
                      || name.equals(MISSING));
      assertThat(output).doesNotContain("ix_outbox_priority", "ix_outbox_names");
    }
  }

  @Test
  void theChangelogsOwnIndexes_areReadFromTheStart_withoutAWarning(CapturedOutput output)
      throws Exception {
    liquibase(PRIORITY);
    liquibase(NAMES);

    try (ConfigurableApplicationContext context = start(CLASSES_ON, A_NAME)) {
      assertThat(missing(context, "priority")).isZero();
      assertThat(missing(context, "names")).isZero();
      assertThat(pendingNormal(context)).isZero();
      assertThat(dueOther(context)).isZero();
    }
    assertThat(output).doesNotContain("differs from the library", "missing: [");
  }

  /**
   * An index of the right name with another definition - built by hand and mistyped: ONE line names
   * it, what was found and what the changelog builds. The classes run, since no order and no row
   * depends on it; the count by name waits, since it would read the whole table. The likely mistake
   * is the order of the columns in the coalesce: the planner proves nothing from another one, and
   * the index is never read.
   */
  @Test
  void anIndexOfAnotherShape_isNamedInOneWarning(CapturedOutput output) throws Exception {
    liquibase(PRIORITY);
    liquibase(NAMES);
    execute(
        url,
        "drop index ix_outbox_priority_keyed",
        "create index ix_outbox_priority_keyed on outbox ((case priority when 'HIGH' then 1 when"
            + " 'LOW' then 3 else 2 end), ordering_key, id) include (priority) where lane ="
            + " 'CONCURRENT' and ordering_key is not null and coalesce(relayed_on, cancelled_on,"
            + " parked_on) is null",
        "drop index ix_outbox_names",
        "create index ix_outbox_names on outbox (aggregate_type)"
            + " where relayed_on is null and cancelled_on is null");

    try (ConfigurableApplicationContext context = start(CLASSES_ON, A_NAME)) {
      refresh(context);
      assertThat(missing(context, "priority")).isZero();
      assertThat(pendingNormal(context)).isZero();
      assertThat(missing(context, "names")).isEqualTo(1);
      assertThat(dueOther(context)).isNaN();
    }

    assertThat(lines(output, "WARN", "invalid: [], of another shape: [ix_outbox_names]"))
        .hasSize(1);
    assertThat(lines(output, "WARN", "differs from the library's")).hasSize(2);
    assertThat(lines(output, "WARN", "Outbox index ix_outbox_priority_keyed differs"))
        .singleElement()
        .asString()
        .contains("COALESCE(relayed_on, cancelled_on, parked_on)")
        .contains("coalesce(parked_on, cancelled_on, relayed_on) is null")
        .contains(PRIORITY);
    assertThat(lines(output, "WARN", "Outbox index ix_outbox_names differs"))
        .singleElement()
        .asString()
        .contains(NAMES);
  }

  /** Built by the service itself while it runs: the changelog included later leaves it as it is. */
  @Test
  void theNamesIndexBuiltBefore_isKeptByItsChangelog_andAnInvalidOneBuiltAgain() throws Exception {
    execute(url, statementsOf(NAMES, "ix_outbox_names"));
    String built = text("select cast(cast('ix_outbox_names' as regclass) as oid)");

    liquibase(NAMES);

    assertThat(text("select cast(cast('ix_outbox_names' as regclass) as oid)")).isEqualTo(built);
    assertThat(text("select exectype from databasechangelog where id like 'names-001%'"))
        .isEqualTo("MARK_RAN");

    execute(
        url,
        "delete from databasechangelog where id like 'names-001%'",
        invalid("ix_outbox_names"));
    liquibase(NAMES);

    assertThat(text("select cast(cast('ix_outbox_names' as regclass) as oid)"))
        .isNotEqualTo(built);
    assertThat(
            text(
                "select indisvalid from pg_index"
                    + " where indexrelid = cast('ix_outbox_names' as regclass)"))
        .isEqualTo("t");
  }

  /**
   * A database that ran the changelog of the classes in its earlier text - one sentence of its
   * comment said otherwise, so its checksum is another one - goes on, and builds nothing again.
   */
  @Test
  void theEarlierTextOfTheClassesChangelog_isAccepted(@TempDir Path directory) throws Exception {
    String now;
    try (var in = getClass().getClassLoader().getResourceAsStream(PRIORITY)) {
      now = new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
    String earlier =
        now.replaceFirst("--validCheckSum .*\n", "")
            .replace(
                "the relay claims without the classes while\n-- one is missing or invalid.",
                "the start is refused while one is missing\n-- or invalid.");
    Path file = directory.resolve(PRIORITY);
    Files.createDirectories(file.getParent());
    Files.writeString(file, earlier);
    String checksum = "select md5sum from databasechangelog where id like 'priority-001%'";

    try (var resources = new DirectoryResourceAccessor(directory)) {
      update(resources);
    }
    assertThat(text(checksum)).isEqualTo("9:e035439579463133b93adc1251f5a4ec");
    String built = text("select cast(cast('ix_outbox_priority_keyed' as regclass) as oid)");
    try (var resources = new ClassLoaderResourceAccessor()) {
      update(resources);
    }

    assertThat(text("select cast(cast('ix_outbox_priority_keyed' as regclass) as oid)"))
        .isEqualTo(built);
  }

  private void update(ResourceAccessor resources) throws Exception {
    try (Connection connection =
        DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword())) {
      new Liquibase(PRIORITY, resources, new JdbcConnection(connection)).update("");
    }
  }

  private static String invalid(String index) {
    return "update pg_index set indisvalid = false where indexrelid = cast('"
        + index
        + "' as regclass)";
  }

  /** The changelog's statements about one index, as a person runs them: drop, create, comment. */
  private String[] statementsOf(String changelog, String index) throws Exception {
    try (var in = getClass().getClassLoader().getResourceAsStream(changelog)) {
      String[] statements =
          Arrays.stream(
                  new String(in.readAllBytes(), StandardCharsets.UTF_8)
                      .replaceAll("(?m)^--.*$", "")
                      .split(";\\s*\\n"))
              .map(String::strip)
              .filter(each -> each.contains(index))
              .toArray(String[]::new);
      assertThat(statements).as("the index's drop, build and comment").hasSize(3);
      return statements;
    }
  }

  private String text(String query) throws SQLException {
    try (Connection connection =
            DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
        Statement statement = connection.createStatement();
        ResultSet rows = statement.executeQuery(query)) {
      rows.next();
      return rows.getString(1);
    }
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
