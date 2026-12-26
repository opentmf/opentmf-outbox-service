package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.sun.net.httpserver.HttpServer;
import com.zaxxer.hikari.HikariDataSource;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import liquibase.Scope;
import liquibase.command.CommandScope;
import liquibase.resource.DirectoryResourceAccessor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.opentmf.outbox.OutboxHeaders;
import org.opentmf.outbox.OutboxMaintenanceService;
import org.opentmf.outbox.OutboxRowView;
import org.opentmf.outbox.OutboxTestApplication;
import org.slf4j.LoggerFactory;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

/**
 * The start-time schema check (OUTBOX-IDEMPOTENCY-KEY-REPEATS-AFTER-RESTORE-1, changeset 009), each
 * case over a database the RELEASED 1.11.0 changelog migrated - recorded under the path a consumer
 * includes it by, as a 1.11.0 consumer's database is. A deployment that runs the library's
 * changelog OUT OF BAND and starts this version on that schema is refused at start with one error
 * naming the changeset and its statement - whether Hibernate validates the schema or not. A
 * consumer that includes the changelog by reference upgrades with nothing to do: Liquibase applies
 * 009 at that start, before the check runs.
 */
@Testcontainers
class OutboxSchemaCheckIT {

  @Container
  static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.1-alpine3.22");

  private static final String LIBRARY_CHANGELOG = "db/changelog/opentmf-outbox.sql";
  private static final String RELEASED_1_11_0 = "db/changelog-1.11.0/opentmf-outbox.sql";
  private static final String RELEASED_1_12_0 = "db/changelog-1.12.0/opentmf-outbox.sql";
  private static final AtomicInteger DATABASES = new AtomicInteger();

  private String url;

  /** A fresh database at the 1.11.0 schema: changesets 001-008, no key_token, no priority. */
  @BeforeEach
  void a1110Database() throws Exception {
    url = aDatabaseAt(RELEASED_1_11_0);
  }

  /** A fresh database the released changelog {@code released} migrated; its JDBC URL. */
  private String aDatabaseAt(String released) throws Exception {
    String name = "schema" + DATABASES.incrementAndGet();
    sql(postgres.getJdbcUrl(), "create database " + name);
    String database = postgres.getJdbcUrl().replaceAll("/[^/?]+(\\?|$)", "/" + name + "$1");
    Path root = Files.createTempDirectory("outbox-released");
    Path file = root.resolve(LIBRARY_CHANGELOG);
    Files.createDirectories(file.getParent());
    try (var in = getClass().getClassLoader().getResourceAsStream(released)) {
      Files.copy(in, file);
    }
    CommandScope update =
        new CommandScope("update")
            .addArgumentValue("url", database)
            .addArgumentValue("username", postgres.getUsername())
            .addArgumentValue("password", postgres.getPassword())
            .addArgumentValue("changelogFile", LIBRARY_CHANGELOG);
    Scope.child(Scope.Attr.resourceAccessor, new DirectoryResourceAccessor(root), update::execute);
    return database;
  }

  private ConfigurableApplicationContext start(boolean liquibase, String ddlAuto) {
    return start(liquibase, ddlAuto, "classpath:db/test-changelog.xml", false);
  }

  private ConfigurableApplicationContext start(
      boolean liquibase, String ddlAuto, String changelog, boolean priorityClasses) {
    return new SpringApplicationBuilder(OutboxTestApplication.class)
        .web(WebApplicationType.NONE)
        .properties(
            "spring.application.name=outbox-schema-check-it",
            "spring.main.banner-mode=off",
            "spring.datasource.url=" + url,
            "spring.datasource.username=" + postgres.getUsername(),
            "spring.datasource.password=" + postgres.getPassword(),
            "spring.liquibase.change-log=" + changelog,
            "spring.liquibase.enabled=" + liquibase,
            "spring.jpa.hibernate.ddl-auto=" + ddlAuto,
            "opentmf.outbox.priority.enabled=" + priorityClasses,
            "opentmf.outbox.sweep-interval=1s")
        .run();
  }

  private static void sql(String url, String... statements) throws SQLException {
    try (Connection connection =
            DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
        Statement statement = connection.createStatement()) {
      for (String each : statements) {
        statement.execute(each);
      }
    }
  }

  /** The start fails, and the library's error - naming 009 and its statement - is the cause. */
  private void assertRefusedNaming009(boolean liquibase, String ddlAuto) {
    Throwable failure = catchThrowable(() -> start(liquibase, ddlAuto).close());
    assertThat(failure).as("the start is refused").isNotNull();
    Throwable cause = failure;
    while (cause != null && !(cause instanceof IllegalStateException)) {
      cause = cause.getCause();
    }
    assertThat(cause)
        .as("the library's error is in the cause chain")
        .isNotNull()
        .hasMessageContaining("The outbox table has no column key_token")
        .hasMessageContaining("opentmf-outbox changeset " + OutboxSchemaCheck.CHANGESET)
        .hasMessageContaining(OutboxSchemaCheck.STATEMENT)
        // 1.13.0: the other missing changeset is named in the same error, not at the next start
        .hasMessageContaining("Missing as well: column priority")
        .hasMessageContaining(OutboxSchemaCheck.PRIORITY_CHANGESET)
        .hasMessageContaining(OutboxSchemaCheck.PRIORITY_STATEMENT);
  }

  /**
   * A database at the 1.12.0 schema (changesets 001-010), its changelog run out of band: this
   * version is refused at start naming 011 and its statement - and 011 alone.
   */
  @Test
  void a1120Database_theChangelogRunOutOfBand_refusesTheStart_naming011() throws Exception {
    url = aDatabaseAt(RELEASED_1_12_0);

    Throwable failure = catchThrowable(() -> start(false, "validate").close());

    assertThat(failure).as("the start is refused").isNotNull();
    Throwable cause = failure;
    while (cause != null && !(cause instanceof IllegalStateException)) {
      cause = cause.getCause();
    }
    assertThat(cause)
        .as("the library's error is in the cause chain")
        .isNotNull()
        .hasMessageContaining("The outbox table has no column priority")
        .hasMessageContaining("opentmf-outbox changeset " + OutboxSchemaCheck.PRIORITY_CHANGESET)
        .hasMessageContaining(OutboxSchemaCheck.PRIORITY_STATEMENT)
        .hasMessageNotContaining("key_token");
  }

  /** A 1.12.0 service that includes the changelog by reference changes nothing but the version. */
  @Test
  void a1120Database_theChangelogIncludedByReference_startsWithNothingToDo() throws Exception {
    url = aDatabaseAt(RELEASED_1_12_0);

    try (ConfigurableApplicationContext context = start(true, "validate")) {
      assertThat(context.isRunning()).isTrue();
    }
    sql(url, "select priority from outbox limit 0");
  }

  @Test
  void theChangelogRunOutOfBand_withoutSchemaValidation_refusesTheStart_naming009() {
    assertRefusedNaming009(false, "none");
  }

  /** The check runs before the EntityManagerFactory: its error, not Hibernate's, is the one. */
  @Test
  void theChangelogRunOutOfBand_withSchemaValidation_refusesTheStart_naming009() {
    assertRefusedNaming009(false, "validate");
  }

  /**
   * The changelog included by reference - a 1.11.0 consumer that changes nothing but the version:
   * Liquibase applies 009 at this start, then the check passes, and a row booked under 1.11.0 (no
   * token) is relayed under exactly the key 1.11.0 gave it.
   */
  @Test
  void theChangelogIncludedByReference_upgradesWithNothingToDo_andRelaysAn1110Row()
      throws Exception {
    List<String> received = new CopyOnWriteArrayList<>();
    HttpServer receiver = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    receiver.createContext(
        "/consumer",
        exchange -> {
          received.add(exchange.getRequestHeaders().getFirst(OutboxHeaders.IDEMPOTENCY_KEY));
          exchange.getRequestBody().readAllBytes();
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });
    receiver.start();
    try {
      sql(
          url,
          "insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,"
              + " created_on, attempts, next_attempt_on) values ('a', 'b', 'e', 'http://127.0.0.1:"
              + receiver.getAddress().getPort()
              + "/consumer', '{}', now(), 0, now())");
      try (ConfigurableApplicationContext context = start(true, "validate")) {
        assertThat(context.isRunning()).isTrue();
        await()
            .atMost(Duration.ofSeconds(30))
            .untilAsserted(
                () -> assertThat(received).containsExactly("outbox-schema-check-it:outbox:1"));
      }
      sql(url, "select key_token from outbox limit 0");
    } finally {
      receiver.stop(0);
    }
  }

  /**
   * A row a 1.12.0 service wrote - it never had the column - read by this version after the
   * upgrade: the ops view serves it with {@code priority} PRESENT AND NULL, as the OpenAPI
   * fragment declares the property (nullable, not required), and the relay treats it as NORMAL.
   */
  @Test
  void aRowWrittenBy1120_isServedWithANullPriority_afterTheUpgrade() throws Exception {
    url = aDatabaseAt(RELEASED_1_12_0);
    sql(
        url,
        "insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,"
            + " created_on, attempts, next_attempt_on, release_at) values ('a', 'b', 'e',"
            + " 'topic-of-1.12.0', '{}', now(), 0, now(), now() + interval '1 hour')");

    try (ConfigurableApplicationContext context = start(true, "validate")) {
      OutboxRowView view = context.getBean(OutboxMaintenanceService.class).inspect(1L);

      assertThat(view.priority()).isNull();
      assertThat(JsonMapper.builder().build().writeValueAsString(view))
          .contains("\"destination\":\"topic-of-1.12.0\"")
          .endsWith(",\"priority\":null}");
    }
  }

  /** The statements the error names are the ones a deployment applies; then the start goes on. */
  @Test
  void theNamedStatementApplied_theStartGoesOn() throws SQLException {
    sql(url, OutboxSchemaCheck.STATEMENT, OutboxSchemaCheck.PRIORITY_STATEMENT);
    try (ConfigurableApplicationContext context = start(false, "validate")) {
      assertThat(context.isRunning()).isTrue();
    }
  }

  // ------------------------------------------------ the indexes of the priority classes (1.13.0)

  private static final String WITH_THE_CLASS_INDEXES = "classpath:db/test-changelog-priority.xml";

  private static Throwable libraryError(Throwable failure) {
    Throwable cause = failure;
    while (cause != null && !(cause instanceof IllegalStateException)) {
      cause = cause.getCause();
    }
    return cause;
  }

  /** The classes switched on without their indexes: refused, naming the four and the changelog. */
  @Test
  void theClassesOn_withoutTheirIndexes_refusesTheStart_namingEachIndexAndTheChangelog() {
    Throwable failure =
        catchThrowable(
            () -> start(true, "validate", "classpath:db/test-changelog.xml", true).close());

    assertThat(failure).as("the start is refused").isNotNull();
    assertThat(libraryError(failure))
        .as("the library's error is in the cause chain")
        .isNotNull()
        .hasMessageContaining("opentmf.outbox.priority.enabled is true")
        .hasMessageContaining(
            "missing: [ix_outbox_priority_keyed, ix_outbox_priority_unkeyed,"
                + " ix_outbox_priority_since, ix_outbox_priority_parked]")
        .hasMessageContaining("invalid: []")
        .hasMessageContaining(OutboxSchemaCheck.PRIORITY_CHANGELOG);
  }

  /** The same database with the classes off starts: a service that uses no class needs none. */
  @Test
  void theClassesOff_withoutTheirIndexes_starts() {
    try (ConfigurableApplicationContext context = start(true, "validate")) {
      assertThat(context.isRunning()).isTrue();
    }
  }

  /** The changelog of the class indexes included: the start goes on, with the four indexes. */
  @Test
  void theClassesOn_withTheirChangelogIncluded_starts() throws SQLException {
    try (ConfigurableApplicationContext context =
        start(true, "validate", WITH_THE_CLASS_INDEXES, true)) {
      assertThat(context.isRunning()).isTrue();
    }
    for (String index : OutboxSchemaCheck.PRIORITY_INDEXES) {
      sql(url, "select cast('" + index + "' as regclass)");
    }
  }

  /**
   * An index whose concurrent build failed is there but INVALID, and the planner never reads it:
   * the start is refused naming it as invalid, not as missing - and no other.
   */
  @Test
  void theClassesOn_oneIndexInvalid_refusesTheStart_namingItInvalid() throws SQLException {
    start(true, "validate", WITH_THE_CLASS_INDEXES, false).close();
    sql(
        url, // what a failed CREATE INDEX CONCURRENTLY leaves behind
        "update pg_index set indisvalid = false"
            + " where indexrelid = cast('ix_outbox_priority_since' as regclass)");

    Throwable failure =
        catchThrowable(() -> start(false, "validate", WITH_THE_CLASS_INDEXES, true).close());

    assertThat(failure).as("the start is refused").isNotNull();
    assertThat(libraryError(failure))
        .as("the library's error is in the cause chain")
        .isNotNull()
        .hasMessageContaining("missing: []")
        .hasMessageContaining("invalid: [ix_outbox_priority_since]")
        .hasMessageContaining(OutboxSchemaCheck.PRIORITY_CHANGELOG);
  }

  /**
   * The changeset is its own cure for an invalid index: run again (as a deployment does after it
   * marked the changeset to run again) it drops the index and builds it, and the start goes on.
   */
  @Test
  void anInvalidIndex_isDroppedAndBuiltAgain_byTheChangesetsOwnStatements() throws Exception {
    start(true, "validate", WITH_THE_CLASS_INDEXES, false).close();
    sql(
        url,
        "update pg_index set indisvalid = false"
            + " where indexrelid = cast('ix_outbox_priority_since' as regclass)");
    String changelog;
    try (var in =
        getClass().getClassLoader().getResourceAsStream(OutboxSchemaCheck.PRIORITY_CHANGELOG)) {
      changelog = new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
    List<String> statements =
        Arrays.stream(changelog.split(";\\s*\\n"))
            .map(each -> each.replaceAll("(?m)^--.*$", "").strip())
            .filter(each -> each.contains("ix_outbox_priority_since"))
            .toList();
    assertThat(statements).as("the index's drop, build and comment").hasSize(3);

    sql(url, statements.toArray(String[]::new));

    try (ConfigurableApplicationContext context =
        start(false, "validate", WITH_THE_CLASS_INDEXES, true)) {
      assertThat(context.isRunning()).isTrue();
    }
  }

  /**
   * An index of the right name with another definition - a service that built it by hand and
   * mistyped: the start goes on, since no order and no row depends on it, and ONE line names that
   * index, what it is and what the changelog builds.
   */
  @Test
  void theClassesOn_anIndexOfAnotherDefinition_starts_andNamesItInOneWarning() throws Exception {
    start(true, "validate", WITH_THE_CLASS_INDEXES, false).close();
    sql(
        url,
        "drop index ix_outbox_priority_unkeyed",
        "create index ix_outbox_priority_unkeyed on outbox (id) where ordering_key is null");

    List<String> warnings = warningsOfAStartWithTheClasses();

    assertThat(warnings).hasSize(1);
    assertThat(warnings.get(0))
        .contains("ix_outbox_priority_unkeyed")
        .contains("(id) WHERE (ordering_key IS NULL)")
        .contains(OutboxSchemaCheck.PRIORITY_CHANGELOG)
        .doesNotContain("ix_outbox_priority_keyed", "ix_outbox_priority_since");
  }

  /**
   * The likely mistake of a hand: the claim index of changeset 008 says "open" with the same three
   * columns in another order. The planner then proves nothing from the class claim's text, and the
   * index is never read: the start names it.
   */
  @Test
  void theClassesOn_anIndexThatSaysOpenInAnotherOrder_isNamedInOneWarning() throws Exception {
    start(true, "validate", WITH_THE_CLASS_INDEXES, false).close();
    sql(
        url,
        "drop index ix_outbox_priority_keyed",
        "create index ix_outbox_priority_keyed on outbox ((case priority when 'HIGH' then 1 when"
            + " 'LOW' then 3 else 2 end), ordering_key, id) include (priority) where lane ="
            + " 'CONCURRENT' and ordering_key is not null and coalesce(relayed_on, cancelled_on,"
            + " parked_on) is null");

    List<String> warnings = warningsOfAStartWithTheClasses();

    assertThat(warnings).hasSize(1);
    assertThat(warnings.get(0))
        .contains("ix_outbox_priority_keyed differs from the library's")
        .contains("COALESCE(relayed_on, cancelled_on, parked_on)")
        .contains("coalesce(parked_on, cancelled_on, relayed_on) is null");
  }

  /** The indexes the changelog builds are the ones the check expects: no word about them. */
  @Test
  void theClassesOn_theChangelogsOwnIndexes_startWithoutAWarning() {
    start(true, "validate", WITH_THE_CLASS_INDEXES, false).close();

    assertThat(warningsOfAStartWithTheClasses()).isEmpty();
  }

  private List<String> warningsOfAStartWithTheClasses() {
    Logger logger = (Logger) LoggerFactory.getLogger(OutboxSchemaCheck.class);
    ListAppender<ILoggingEvent> lines = new ListAppender<>();
    lines.start();
    try (HikariDataSource dataSource = new HikariDataSource()) {
      dataSource.setJdbcUrl(url);
      dataSource.setUsername(postgres.getUsername());
      dataSource.setPassword(postgres.getPassword());
      dataSource.setMaximumPoolSize(1);
      logger.addAppender(lines);
      OutboxSchemaCheck.check(dataSource, true);
    } finally {
      logger.detachAppender(lines);
    }
    return lines.list.stream()
        .filter(line -> line.getLevel() == Level.WARN)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }
}
