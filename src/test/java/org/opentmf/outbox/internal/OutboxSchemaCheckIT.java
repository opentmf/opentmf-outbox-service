package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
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
}
