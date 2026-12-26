package org.opentmf.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import liquibase.Scope;
import liquibase.command.CommandScope;
import liquibase.resource.DirectoryResourceAccessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The library changelog against every table shape a consumer can bring (H.5): a fresh schema
 * installs; a pre-library 1.0.0-shaped table and a 681-shaped one (NOT NULL release_at, extra
 * columns) are ONBOARDED - 001/002 MARK_RAN, 003 adds the missing columns; and a database
 * migrated by the RELEASED 1.1.0 changelog upgrades with its recorded checksums intact (the
 * 1.2.0 preconditions live outside the SQL bodies). Plain Liquibase + JDBC: the scenario is
 * the changelog itself, not the Spring wiring.
 */
@Testcontainers
class OutboxOnboardingIT {

  @Container
  static final PostgreSQLContainer postgres =
      new PostgreSQLContainer("postgres:18.1-alpine3.22");

  private static final String LIBRARY_CHANGELOG = "db/changelog/opentmf-outbox.sql";
  private static final String PRIORITY_CHANGELOG = "db/changelog/opentmf-outbox-priority.sql";
  private static final String BOTH_CHANGELOGS = "db/test-changelog-priority.xml";
  private static final String AGGREGATE_INDEX_ID =
      "select cast(cast('ix_outbox_aggregate' as regclass) as oid)";
  private static final List<String> PRIORITY_INDEXES =
      List.of(
          "ix_outbox_priority_keyed",
          "ix_outbox_priority_unkeyed",
          "ix_outbox_priority_since",
          "ix_outbox_priority_parked");
  private static final String RELEASED_1_1_0_CHANGELOG = "db/changelog-1.1.0/opentmf-outbox.sql";
  private static final String RELEASED_1_2_1_CHANGELOG = "db/changelog-1.2.1/opentmf-outbox.sql";
  private static final String RELEASED_1_3_0_CHANGELOG = "db/changelog-1.3.0/opentmf-outbox.sql";
  private static final String RELEASED_1_11_0_CHANGELOG =
      "db/changelog-1.11.0/opentmf-outbox.sql";
  private static final String RELEASED_1_12_0_CHANGELOG =
      "db/changelog-1.12.0/opentmf-outbox.sql";
  private static final List<String> LIBRARY_COLUMNS =
      List.of(
          "client_profile",
          "release_at",
          "cancelled_on",
          "parked_on",
          "reference",
          "relayed_on",
          "claimed_until",
          "lane",
          "ordering_key",
          "sending_since",
          "key_token",
          "priority");

  private static String urlFor(String database) {
    return postgres.getJdbcUrl().replaceAll("/[^/?]+(\\?|$)", "/" + database + "$1");
  }

  private static String freshDatabase(String name) throws SQLException {
    try (Connection admin =
            DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        Statement st = admin.createStatement()) {
      st.execute("create database " + name);
    }
    return urlFor(name);
  }

  private static void liquibaseUpdate(String url, String changelog) throws Exception {
    liquibaseUpdate(url, changelog, null);
  }

  /** {@code searchPath} null = the classpath; else a directory whose files shadow it. */
  private static void liquibaseUpdate(String url, String changelog, Path searchPath)
      throws Exception {
    CommandScope update =
        new CommandScope("update")
            .addArgumentValue("url", url)
            .addArgumentValue("username", postgres.getUsername())
            .addArgumentValue("password", postgres.getPassword())
            .addArgumentValue("changelogFile", changelog);
    if (searchPath == null) {
      update.execute();
      return;
    }
    // the ONLY resource root: the classpath (and its 1.2.0 file) is out of reach here
    Scope.child(
        Scope.Attr.resourceAccessor,
        new DirectoryResourceAccessor(searchPath),
        update::execute);
  }

  /**
   * The RELEASED 1.1.0 changelog under the SAME path a consumer includes it by - so the rows it
   * records carry the identity ({@code db/changelog/opentmf-outbox.sql}) the 1.2.0 file must
   * be recognised against.
   */
  private static Path releasedChangelogRoot(String released) throws Exception {
    Path root = Files.createTempDirectory("outbox-released");
    Path file = root.resolve(LIBRARY_CHANGELOG);
    Files.createDirectories(file.getParent());
    try (var in = OutboxOnboardingIT.class.getClassLoader().getResourceAsStream(released)) {
      Files.copy(in, file);
    }
    return root;
  }

  private static void execute(String url, String... sql) throws SQLException {
    try (Connection c =
            DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
        Statement st = c.createStatement()) {
      for (String s : sql) {
        st.execute(s);
      }
    }
  }

  /** {@code id -> exectype} from DATABASECHANGELOG, in execution order. */
  private static Map<String, String> changelogRows(String url) throws SQLException {
    Map<String, String> rows = new LinkedHashMap<>();
    try (Connection c =
            DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
        Statement st = c.createStatement();
        ResultSet rs =
            st.executeQuery(
                "select id, exectype from databasechangelog where author = 'opentmf-outbox'"
                    + " order by orderexecuted")) {
      while (rs.next()) {
        rows.put(rs.getString(1), rs.getString(2));
      }
    }
    return rows;
  }

  /** Every library DATABASECHANGELOG row as {@code id|filename|md5sum|exectype}. */
  private static List<String> rawRows(String url) throws SQLException {
    List<String> rows = new java.util.ArrayList<>();
    try (Connection c =
            DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
        Statement st = c.createStatement();
        ResultSet rs =
            st.executeQuery(
                "select id, filename, md5sum, exectype from databasechangelog where author ="
                    + " 'opentmf-outbox' order by orderexecuted")) {
      while (rs.next()) {
        rows.add(
            rs.getString(1) + "|" + rs.getString(2) + "|" + rs.getString(3) + "|"
                + rs.getString(4));
      }
    }
    return rows;
  }

  private static Map<String, Boolean> columnNullability(String url) throws SQLException {
    Map<String, Boolean> nullable = new LinkedHashMap<>();
    try (Connection c =
            DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
        Statement st = c.createStatement();
        ResultSet rs =
            st.executeQuery(
                "select column_name, is_nullable from information_schema.columns where"
                    + " table_name = 'outbox'")) {
      while (rs.next()) {
        nullable.put(rs.getString(1), "YES".equals(rs.getString(2)));
      }
    }
    return nullable;
  }

  private static String pendingIndexPredicate(String url) throws SQLException {
    return indexDefinition(url, "ix_outbox_pending");
  }

  /** Indexes PostgreSQL marks INVALID - a failed concurrent build leaves one behind. */
  private static long invalidIndexes(String url) throws SQLException {
    try (Connection c =
            DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
        Statement st = c.createStatement();
        ResultSet rs =
            st.executeQuery(
                "select count(*) from pg_index i join pg_class c on c.oid = i.indrelid"
                    + " where c.relname = 'outbox' and not i.indisvalid")) {
      rs.next();
      return rs.getLong(1);
    }
  }

  private static String indexDefinition(String url, String index) throws SQLException {
    try (Connection c =
            DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
        Statement st = c.createStatement();
        ResultSet rs =
            st.executeQuery(
                "select indexdef from pg_indexes where indexname = '" + index + "'")) {
      return rs.next() ? rs.getString(1) : null;
    }
  }

  @Test
  void aFreshSchema_installsEveryChangeset() throws Exception {
    String url = freshDatabase("fresh");

    liquibaseUpdate(url, LIBRARY_CHANGELOG);

    assertThat(changelogRows(url))
        .containsExactly(
            Map.entry("001-outbox", "EXECUTED"),
            Map.entry("002-outbox-hold-and-cancel", "EXECUTED"),
            Map.entry("003-outbox-policy-reference-onboarding", "EXECUTED"),
            Map.entry("004-outbox-claim-lease", "EXECUTED"),
            Map.entry("005-outbox-gauge-and-prune-indexes", "EXECUTED"),
            Map.entry("006-outbox-lane-gauge-indexes", "EXECUTED"),
            Map.entry("007-outbox-sending-since", "EXECUTED"),
            Map.entry("008-outbox-claim-plan-fences", "EXECUTED"),
            Map.entry("009-outbox-key-token", "EXECUTED"),
            Map.entry("010-outbox-aggregate-lookup", "EXECUTED"),
            Map.entry("011-outbox-priority", "EXECUTED"));
    assertThat(columnNullability(url)).containsKeys(LIBRARY_COLUMNS.toArray(String[]::new));
    assertThat(pendingIndexPredicate(url))
        .contains("relayed_on IS NULL")
        .contains("cancelled_on IS NULL")
        .contains("parked_on IS NULL");
  }

  @Test
  void aPreLibrary100ShapedTable_isOnboarded_001MarkedRan_theRestAddsColumns() throws Exception {
    String url = freshDatabase("shape100");
    // the 1.0.0 shape as a hand-written module left it - no client_profile even
    execute(
        url,
        """
        create table outbox (
          id bigint generated always as identity primary key,
          aggregate_type varchar(64) not null, aggregate_id varchar(128) not null,
          event_type varchar(100) not null, destination varchar(200) not null,
          payload text not null, headers text,
          created_on timestamp with time zone not null,
          attempts smallint not null default 0,
          next_attempt_on timestamp with time zone not null,
          relayed_on timestamp with time zone, last_error text)\
        """,
        "create index ix_outbox_pending on outbox (next_attempt_on) where relayed_on is null",
        "insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,"
            + " created_on, next_attempt_on) values ('t', 'a', 'e', 'topic', '{}', now(), now())");

    liquibaseUpdate(url, LIBRARY_CHANGELOG);

    assertThat(changelogRows(url))
        .containsExactly(
            Map.entry("001-outbox", "MARK_RAN"),
            Map.entry("002-outbox-hold-and-cancel", "EXECUTED"),
            Map.entry("003-outbox-policy-reference-onboarding", "EXECUTED"),
            Map.entry("004-outbox-claim-lease", "EXECUTED"),
            Map.entry("005-outbox-gauge-and-prune-indexes", "EXECUTED"),
            Map.entry("006-outbox-lane-gauge-indexes", "EXECUTED"),
            Map.entry("007-outbox-sending-since", "EXECUTED"),
            Map.entry("008-outbox-claim-plan-fences", "EXECUTED"),
            Map.entry("009-outbox-key-token", "EXECUTED"),
            Map.entry("010-outbox-aggregate-lookup", "EXECUTED"),
            Map.entry("011-outbox-priority", "EXECUTED"));
    assertThat(columnNullability(url)).containsKeys(LIBRARY_COLUMNS.toArray(String[]::new));
    assertThat(pendingIndexPredicate(url)).contains("parked_on IS NULL");
    assertThat(indexDefinition(url, "ix_outbox_claimed_until")).isNotNull(); // 1.2.0-F + 004
    assertThat(indexDefinition(url, "ix_outbox_ordered_claim")).isNotNull();
    assertThat(indexDefinition(url, "ix_outbox_concurrent_keyed")).isNotNull();
    assertThat(indexDefinition(url, "ix_outbox_concurrent_unkeyed")).isNotNull();
  }

  @Test
  void a681ShapedTable_isOnboarded_001And002MarkedRan_theConsumerDeltaStaysTheConsumers()
      throws Exception {
    String url = freshDatabase("shape681");
    execute(
        url,
        """
        create table outbox (
          id bigint generated always as identity primary key,
          aggregate_type varchar(64) not null, aggregate_id varchar(128) not null,
          event_type varchar(100) not null, destination varchar(200) not null,
          payload text not null, headers text,
          created_on timestamp with time zone not null,
          attempts smallint not null default 0,
          next_attempt_on timestamp with time zone not null,
          release_at timestamp with time zone not null default now(),
          relayed_on timestamp with time zone, cancelled_on timestamp with time zone,
          last_error text, kind varchar(32), subscription_id varchar(64))\
        """);

    liquibaseUpdate(url, LIBRARY_CHANGELOG);

    assertThat(changelogRows(url))
        .containsExactly(
            Map.entry("001-outbox", "MARK_RAN"),
            Map.entry("002-outbox-hold-and-cancel", "MARK_RAN"),
            Map.entry("003-outbox-policy-reference-onboarding", "EXECUTED"),
            Map.entry("004-outbox-claim-lease", "EXECUTED"),
            Map.entry("005-outbox-gauge-and-prune-indexes", "EXECUTED"),
            Map.entry("006-outbox-lane-gauge-indexes", "EXECUTED"),
            Map.entry("007-outbox-sending-since", "EXECUTED"),
            Map.entry("008-outbox-claim-plan-fences", "EXECUTED"),
            Map.entry("009-outbox-key-token", "EXECUTED"),
            Map.entry("010-outbox-aggregate-lookup", "EXECUTED"),
            Map.entry("011-outbox-priority", "EXECUTED"));
    Map<String, Boolean> nullability = columnNullability(url);
    assertThat(nullability)
        .containsKeys(LIBRARY_COLUMNS.toArray(String[]::new))
        .containsKeys("kind", "subscription_id"); // the library drops nothing
    // the library does NOT touch the consumer's NOT NULL: dropping it is the consumer's delta
    assertThat(nullability.get("release_at")).isFalse();
    execute(
        url,
        "alter table outbox alter column release_at drop not null",
        "alter table outbox alter column release_at drop default");
    assertThat(columnNullability(url).get("release_at")).isTrue();
  }

  @Test
  void aDatabaseMigratedByTheReleased110Changelog_upgradesWithItsChecksumsIntact()
      throws Exception {
    String url = freshDatabase("from110");
    // exactly what a 1.1.0 consumer recorded: the released file, under the included path
    liquibaseUpdate(url, LIBRARY_CHANGELOG, releasedChangelogRoot(RELEASED_1_1_0_CHANGELOG));
    List<String> recordedBy110 = rawRows(url);
    assertThat(recordedBy110).hasSize(2);

    // the 1.2.0 changelog: a checksum change on 001/002 would fail validation right here
    liquibaseUpdate(url, LIBRARY_CHANGELOG);

    // the two recorded rows are UNTOUCHED (same filename identity, same checksum, still
    // EXECUTED - not re-run, not re-inserted under another path) and 003 + 004 were added
    List<String> after = rawRows(url);
    assertThat(after).hasSize(11).startsWith(recordedBy110.toArray(String[]::new));
    assertThat(after.get(2))
        .startsWith("003-outbox-policy-reference-onboarding|")
        .endsWith("|EXECUTED");
    assertThat(columnNullability(url)).containsKeys("parked_on", "reference", "claimed_until");
    // and a second run is a no-op (003/004 are idempotent and recorded)
    liquibaseUpdate(url, LIBRARY_CHANGELOG);
    assertThat(changelogRows(url)).hasSize(11);
  }

  /**
   * 1.4.0 over a database the RELEASED 1.3.0 changelog migrated: 001-005 keep their recorded
   * checksums (006 is appended, nothing above it edited) and 006 builds the per-lane gauge
   * indexes CONCURRENTLY and VALID, and drops 005's lane-less open-since index; a second run is a
   * no-op.
   */
  @Test
  void aDatabaseMigratedByTheReleased130Changelog_gainsTheLaneGaugeIndexes_withItsChecksumsIntact()
      throws Exception {
    String url = freshDatabase("from130");
    liquibaseUpdate(url, LIBRARY_CHANGELOG, releasedChangelogRoot(RELEASED_1_3_0_CHANGELOG));
    List<String> recordedBy130 = rawRows(url);
    assertThat(recordedBy130).hasSize(5);
    assertThat(indexDefinition(url, "ix_outbox_open_since")).isNotNull();

    liquibaseUpdate(url, LIBRARY_CHANGELOG);

    List<String> after = rawRows(url);
    assertThat(after).hasSize(11).startsWith(recordedBy130.toArray(String[]::new));
    assertThat(after.get(5)).startsWith("006-outbox-lane-gauge-indexes|").endsWith("|EXECUTED");
    assertThat(after.get(6)).startsWith("007-outbox-sending-since|").endsWith("|EXECUTED");
    assertThat(after.get(7)).startsWith("008-outbox-claim-plan-fences|").endsWith("|EXECUTED");
    assertThat(after.get(8)).startsWith("009-outbox-key-token|").endsWith("|EXECUTED");
    assertThat(after.get(9)).startsWith("010-outbox-aggregate-lookup|").endsWith("|EXECUTED");
    assertThat(indexDefinition(url, "ix_outbox_parked_lane"))
        .contains("(lane)")
        .contains("parked_on IS NOT NULL");
    assertThat(indexDefinition(url, "ix_outbox_open_since_ordered"))
        .contains("GREATEST(created_on, COALESCE(release_at, created_on))")
        .contains("lane IS NULL")
        .contains("relayed_on IS NULL")
        .contains("cancelled_on IS NULL");
    assertThat(indexDefinition(url, "ix_outbox_open_since_concurrent"))
        .contains("GREATEST(created_on, COALESCE(release_at, created_on))")
        .contains("'CONCURRENT'")
        .contains("relayed_on IS NULL")
        .contains("cancelled_on IS NULL");
    assertThat(indexDefinition(url, "ix_outbox_open_since")).isNull(); // replaced
    assertThat(invalidIndexes(url)).isZero();
    liquibaseUpdate(url, LIBRARY_CHANGELOG);
    assertThat(changelogRows(url)).hasSize(11);
  }

  /**
   * 1.12.0 over a database the RELEASED 1.11.0 changelog migrated (changeset 009,
   * OUTBOX-IDEMPOTENCY-KEY-REPEATS-AFTER-RESTORE-1): 001-008 keep their recorded checksums and 009
   * adds the nullable key_token with no default - a row booked before keeps a null token, so its
   * key is the 1.11.0 one; 010 (OUTBOX-THE-LOOKUP-BY-AGGREGATE-HAS-A-PLAN-ON-A-LOADED-TABLE-1)
   * builds ix_outbox_aggregate CONCURRENTLY, full and VALID, over the rows already there; a second
   * run is a no-op.
   */
  @Test
  void aDatabaseMigratedByTheReleased1110Changelog_gainsTheKeyToken_withItsChecksumsIntact()
      throws Exception {
    String url = freshDatabase("from1110");
    liquibaseUpdate(url, LIBRARY_CHANGELOG, releasedChangelogRoot(RELEASED_1_11_0_CHANGELOG));
    List<String> recordedBy1110 = rawRows(url);
    assertThat(recordedBy1110).hasSize(8);
    execute(
        url,
        "insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,"
            + " created_on, attempts, next_attempt_on) values ('a', 'b', 'c', 'd', '{}', now(), 0,"
            + " now())");

    liquibaseUpdate(url, LIBRARY_CHANGELOG);

    List<String> after = rawRows(url);
    assertThat(after).hasSize(11).startsWith(recordedBy1110.toArray(String[]::new));
    assertThat(after.get(8)).startsWith("009-outbox-key-token|").endsWith("|EXECUTED");
    assertThat(after.get(9)).startsWith("010-outbox-aggregate-lookup|").endsWith("|EXECUTED");
    assertThat(indexDefinition(url, "ix_outbox_aggregate"))
        .contains("(aggregate_type, aggregate_id, id)")
        .doesNotContain("WHERE");
    assertThat(invalidIndexes(url)).isZero();
    assertThat(columnNullability(url)).containsEntry("key_token", true);
    try (Connection c =
            DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
        Statement st = c.createStatement();
        ResultSet rs =
            st.executeQuery(
                "select count(*) filter (where key_token is null), count(*),"
                    + " (select column_default from information_schema.columns where table_name ="
                    + " 'outbox' and column_name = 'key_token') from outbox")) {
      rs.next();
      assertThat(rs.getLong(1)).as("a row booked before 009 keeps a null token").isEqualTo(1);
      assertThat(rs.getLong(2)).isEqualTo(1);
      assertThat(rs.getString(3)).as("no database default").isNull();
    }
    liquibaseUpdate(url, LIBRARY_CHANGELOG);
    assertThat(changelogRows(url)).hasSize(11);
  }

  /**
   * 1.13.0 over a database the RELEASED 1.12.0 changelog migrated: 001-010 keep their recorded
   * checksums and 011 adds the nullable priority with no default - a row booked before keeps a
   * null priority, which is served as NORMAL - and no index; a second run is a no-op.
   */
  @Test
  void aDatabaseMigratedByTheReleased1120Changelog_gainsThePriority_withItsChecksumsIntact()
      throws Exception {
    String url = freshDatabase("from1120");
    liquibaseUpdate(url, LIBRARY_CHANGELOG, releasedChangelogRoot(RELEASED_1_12_0_CHANGELOG));
    List<String> recordedBy1120 = rawRows(url);
    assertThat(recordedBy1120).hasSize(10);
    execute(
        url,
        "insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,"
            + " created_on, attempts, next_attempt_on) values ('a', 'b', 'c', 'd', '{}', now(), 0,"
            + " now())");
    long indexesBefore = indexCount(url);
    long aggregateIndex = number(url, AGGREGATE_INDEX_ID);

    liquibaseUpdate(url, LIBRARY_CHANGELOG);

    List<String> after = rawRows(url);
    assertThat(after).hasSize(11).startsWith(recordedBy1120.toArray(String[]::new));
    assertThat(after.get(10)).startsWith("011-outbox-priority|").endsWith("|EXECUTED");
    assertThat(columnNullability(url)).containsEntry("priority", true);
    assertThat(indexCount(url)).as("011 builds no index").isEqualTo(indexesBefore);
    assertThat(number(url, AGGREGATE_INDEX_ID)).as("010's stays").isEqualTo(aggregateIndex);
    try (Connection c =
            DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
        Statement st = c.createStatement();
        ResultSet rs =
            st.executeQuery(
                "select count(*) filter (where priority is null), count(*),"
                    + " (select column_default from information_schema.columns where table_name ="
                    + " 'outbox' and column_name = 'priority') from outbox")) {
      rs.next();
      assertThat(rs.getLong(1)).as("a row booked before 011 keeps a null priority").isEqualTo(1);
      assertThat(rs.getLong(2)).isEqualTo(1);
      assertThat(rs.getString(3)).as("no database default").isNull();
    }
    liquibaseUpdate(url, LIBRARY_CHANGELOG);
    assertThat(changelogRows(url)).hasSize(11);
  }

  /**
   * 011 needs the table's exclusive lock, and while it waits for it every writer waits behind it.
   * Behind a transaction that stays open it gives the wait up inside its limit and leaves nothing:
   * no column, no record, Liquibase's own lock free. The next run applies it.
   */
  @Test
  void aTableLockedByAnotherTransaction_011GivesUpInsideItsLimit_andTheNextRunAppliesIt()
      throws Exception {
    String url = freshDatabase("locked011");
    liquibaseUpdate(url, LIBRARY_CHANGELOG, releasedChangelogRoot(RELEASED_1_12_0_CHANGELOG));

    try (Connection reader =
            DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
        Statement st = reader.createStatement()) {
      reader.setAutoCommit(false);
      st.execute("select count(*) from outbox"); // the table's weakest lock, until the commit
      CompletableFuture<Throwable> update =
          CompletableFuture.supplyAsync(
              () -> catchThrowable(() -> liquibaseUpdate(url, LIBRARY_CHANGELOG)));
      long begun = System.nanoTime();
      Throwable failure;
      try {
        failure = update.get(20, TimeUnit.SECONDS);
      } finally {
        reader.rollback(); // an update that waits on is let go, whatever the verdict
      }
      assertThat(failure).as("the update gives up").isNotNull();
      assertThat(failure).hasStackTraceContaining("lock timeout");
      assertThat(Duration.ofNanos(System.nanoTime() - begun)).isLessThan(Duration.ofSeconds(15));
    }
    assertThat(changelogRows(url)).hasSize(10).doesNotContainKey("011-outbox-priority");
    assertThat(columnNullability(url)).doesNotContainKey("priority");
    assertThat(number(url, "select count(*) from databasechangeloglock where locked")).isZero();

    liquibaseUpdate(url, LIBRARY_CHANGELOG);

    assertThat(changelogRows(url)).containsEntry("011-outbox-priority", "EXECUTED");
    assertThat(columnNullability(url)).containsEntry("priority", true);
  }

  /**
   * A 1.11.0 service with a large table that builds 010's index itself, while it runs: 010 is
   * marked ran at the upgrade and the index stays - it is not dropped and built again at a start.
   */
  @Test
  void theAggregateIndexBuiltBefore_010IsMarkedRan_andTheIndexStays() throws Exception {
    String url = freshDatabase("prebuilt010");
    liquibaseUpdate(url, LIBRARY_CHANGELOG, releasedChangelogRoot(RELEASED_1_11_0_CHANGELOG));
    execute(
        url,
        "create index concurrently ix_outbox_aggregate on outbox"
            + " (aggregate_type, aggregate_id, id)");
    long built = number(url, AGGREGATE_INDEX_ID);

    liquibaseUpdate(url, LIBRARY_CHANGELOG);

    assertThat(number(url, AGGREGATE_INDEX_ID)).as("the same index").isEqualTo(built);
    assertThat(changelogRows(url))
        .containsEntry("010-outbox-aggregate-lookup", "MARK_RAN")
        .containsEntry("011-outbox-priority", "EXECUTED");
  }

  /**
   * An index of 010's name that does not serve the lookup is not its index - other columns, the id
   * only included and so not in order, or a part of the rows: 010 builds its own.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "(aggregate_id, aggregate_type, id)",
        "(aggregate_type, aggregate_id) include (id)",
        "(aggregate_type, aggregate_id, lower(event_type)) include (id)",
        "(aggregate_type, aggregate_id, id) where relayed_on is null"
      })
  void anotherIndexOfTheAggregateIndexsName_010BuildsItsOwn(String columns) throws Exception {
    String url = freshDatabase("other010x" + Integer.toHexString(columns.hashCode()));
    liquibaseUpdate(url, LIBRARY_CHANGELOG, releasedChangelogRoot(RELEASED_1_11_0_CHANGELOG));
    execute(url, "create index ix_outbox_aggregate on outbox " + columns);

    liquibaseUpdate(url, LIBRARY_CHANGELOG);

    assertThat(indexDefinition(url, "ix_outbox_aggregate"))
        .endsWith("(aggregate_type, aggregate_id, id)");
    assertThat(changelogRows(url)).containsEntry("010-outbox-aggregate-lookup", "EXECUTED");
  }

  /** 010's own index, INVALID - a concurrent build that failed: 010 drops it and builds it. */
  @Test
  void theAggregateIndexInvalid_010BuildsItAgain() throws Exception {
    String url = freshDatabase("invalid010");
    liquibaseUpdate(url, LIBRARY_CHANGELOG, releasedChangelogRoot(RELEASED_1_11_0_CHANGELOG));
    execute(
        url,
        "create index ix_outbox_aggregate on outbox (aggregate_type, aggregate_id, id)",
        "update pg_index set indisvalid = false"
            + " where indexrelid = cast('ix_outbox_aggregate' as regclass)");
    long built = number(url, AGGREGATE_INDEX_ID);

    liquibaseUpdate(url, LIBRARY_CHANGELOG);

    assertThat(number(url, AGGREGATE_INDEX_ID)).isNotEqualTo(built);
    assertThat(invalidIndexes(url)).isZero();
    assertThat(changelogRows(url)).containsEntry("010-outbox-aggregate-lookup", "EXECUTED");
  }

  /**
   * The indexes of the priority classes built by the service itself, with the file's statements
   * while it runs: the file included later is marked ran, and the four indexes stay as they are.
   */
  @Test
  void theClassIndexesBuiltBefore_theirChangelogIncludedLater_isMarkedRan_andRebuildsNone()
      throws Exception {
    String url = freshDatabase("prebuilt");
    liquibaseUpdate(url, LIBRARY_CHANGELOG);
    execute(url, statementsOf(PRIORITY_CHANGELOG));
    Map<String, Long> built = indexIds(url);
    assertThat(built).containsOnlyKeys(PRIORITY_INDEXES);

    liquibaseUpdate(url, BOTH_CHANGELOGS);

    assertThat(indexIds(url)).as("the same indexes, not built again").isEqualTo(built);
    assertThat(changelogRows(url))
        .containsEntry("priority-001-claim-and-gauge-indexes", "MARK_RAN");
  }

  /** One of the four INVALID - its concurrent build failed: the file builds the four again. */
  @Test
  void aClassIndexBuiltBeforeIsInvalid_theirChangelogIncludedLater_buildsThemAgain()
      throws Exception {
    String url = freshDatabase("prebuiltinvalid");
    liquibaseUpdate(url, LIBRARY_CHANGELOG);
    execute(url, statementsOf(PRIORITY_CHANGELOG));
    execute(
        url,
        "update pg_index set indisvalid = false"
            + " where indexrelid = cast('ix_outbox_priority_since' as regclass)");
    Map<String, Long> built = indexIds(url);

    liquibaseUpdate(url, BOTH_CHANGELOGS);

    assertThat(indexIds(url)).containsOnlyKeys(PRIORITY_INDEXES);
    assertThat(indexIds(url).values()).doesNotContainAnyElementsOf(built.values());
    assertThat(invalidIndexes(url)).isZero();
    assertThat(changelogRows(url))
        .containsEntry("priority-001-claim-and-gauge-indexes", "EXECUTED");
  }

  /** The statements of a changelog as a person runs them by hand: its comments left out. */
  private static String[] statementsOf(String changelog) throws Exception {
    try (var in = OutboxOnboardingIT.class.getClassLoader().getResourceAsStream(changelog)) {
      return Arrays.stream(
              new String(in.readAllBytes(), StandardCharsets.UTF_8)
                  .replaceAll("(?m)^--.*$", "")
                  .split(";\\s*\\n"))
          .map(String::strip)
          .filter(each -> !each.isEmpty())
          .toArray(String[]::new);
    }
  }

  /** {@code index -> oid} of the class indexes: an index built again has another oid. */
  private static Map<String, Long> indexIds(String url) throws SQLException {
    Map<String, Long> ids = new LinkedHashMap<>();
    try (Connection c =
            DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
        Statement st = c.createStatement();
        ResultSet rs =
            st.executeQuery(
                "select relname, oid from pg_class where relkind = 'i'"
                    + " and relname like 'ix\\_outbox\\_priority\\_%'")) {
      while (rs.next()) {
        ids.put(rs.getString(1), rs.getLong(2));
      }
    }
    return ids;
  }

  private static long number(String url, String query) throws SQLException {
    try (Connection c =
            DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
        Statement st = c.createStatement();
        ResultSet rs = st.executeQuery(query)) {
      rs.next();
      return rs.getLong(1);
    }
  }

  private long indexCount(String url) throws Exception {
    try (Connection c =
            DriverManager.getConnection(url, postgres.getUsername(), postgres.getPassword());
        Statement st = c.createStatement();
        ResultSet rs =
            st.executeQuery("select count(*) from pg_indexes where tablename = 'outbox'")) {
      rs.next();
      return rs.getLong(1);
    }
  }

  /**
   * 1.3.0 over a database the RELEASED 1.2.1 changelog migrated: 001-003 keep their recorded
   * checksums (004 is appended, nothing above it edited) and 004 adds the lease column and its
   * partial index; a second run is a no-op.
   */
  @Test
  void aDatabaseMigratedByTheReleased121Changelog_gainsTheLease_withItsChecksumsIntact()
      throws Exception {
    String url = freshDatabase("from121");
    liquibaseUpdate(url, LIBRARY_CHANGELOG, releasedChangelogRoot(RELEASED_1_2_1_CHANGELOG));
    List<String> recordedBy121 = rawRows(url);
    assertThat(recordedBy121).hasSize(3);
    assertThat(columnNullability(url)).doesNotContainKey("claimed_until");

    liquibaseUpdate(url, LIBRARY_CHANGELOG);

    List<String> after = rawRows(url);
    assertThat(after).hasSize(11).startsWith(recordedBy121.toArray(String[]::new));
    assertThat(after.get(3)).startsWith("004-outbox-claim-lease|").endsWith("|EXECUTED");
    assertThat(after.get(4))
        .startsWith("005-outbox-gauge-and-prune-indexes|")
        .endsWith("|EXECUTED");
    // the gauge and prune indexes, built CONCURRENTLY and VALID (005's open-since index is
    // replaced by 006's per-lane pair)
    assertThat(indexDefinition(url, "ix_outbox_open_since")).isNull();
    assertThat(indexDefinition(url, "ix_outbox_parked")).contains("parked_on IS NOT NULL");
    assertThat(indexDefinition(url, "ix_outbox_relayed_on")).contains("(relayed_on)");
    assertThat(indexDefinition(url, "ix_outbox_cancelled_on")).contains("(cancelled_on)");
    assertThat(invalidIndexes(url)).isZero();
    assertThat(columnNullability(url))
        .containsEntry("claimed_until", true)
        .containsEntry("lane", true)
        .containsEntry("ordering_key", true);
    assertThat(indexDefinition(url, "ix_outbox_claimed_until"))
        .contains("claimed_until IS NOT NULL")
        .contains("relayed_on IS NULL");
    assertThat(indexDefinition(url, "ix_outbox_ordered_claim")).contains("lane IS NULL");
    assertThat(indexDefinition(url, "ix_outbox_concurrent_keyed"))
        .contains("(ordering_key, id)")
        .contains("'CONCURRENT'")
        .contains("ordering_key IS NOT NULL");
    assertThat(indexDefinition(url, "ix_outbox_concurrent_unkeyed"))
        .contains("(id)")
        .contains("ordering_key IS NULL");
    // 008 (1.9.0): "open" as one expression on the claim's own indexes; ix_outbox_pending kept
    assertThat(indexDefinition(url, "ix_outbox_concurrent_keyed"))
        .contains("COALESCE(relayed_on, cancelled_on, parked_on) IS NULL");
    assertThat(indexDefinition(url, "ix_outbox_concurrent_unkeyed"))
        .contains("COALESCE(relayed_on, cancelled_on, parked_on) IS NULL");
    assertThat(pendingIndexPredicate(url)).contains("parked_on IS NULL");
    // a live lease holds its key even on a cancelled row: the lease index ignores the cancel
    assertThat(indexDefinition(url, "ix_outbox_claimed_until")).doesNotContain("cancelled_on");
    assertThat(invalidIndexes(url)).isZero(); // the concurrent builds all completed
    liquibaseUpdate(url, LIBRARY_CHANGELOG);
    assertThat(changelogRows(url)).hasSize(11);
  }
}
