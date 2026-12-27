package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import liquibase.command.CommandScope;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer.OrderAnnotation;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * The plans of the statements BY PRIORITY CLASS (1.13.0), measured on a table with a million
 * relayed rows and the opt-in indexes of {@code db/changelog/opentmf-outbox-priority.sql} - as
 * {@link OutboxClaimPlanIT} measures the statements without classes, and by the same device: each
 * statement PREPAREd and run under {@code force_custom_plan} AND {@code force_generic_plan}, on
 * fresh statistics, on statistics taken while nothing was open, and on a table never analysed.
 *
 * <p>Two things are pinned. The class claim and the class gauges read ONLY the indexes meant for
 * them, never the table, and one claim reads a bounded number of buffers whatever the backlogs:
 * a flood of one class, keys that hold rows of two classes, a key of 100,000 rows, a class whose
 * keys are all backing off. And every statement of the relay WITHOUT classes keeps its plan with
 * the class indexes present: none of them ever reads one.
 *
 * <p>The opt-in index of the count BY NAME is there throughout, as in a service that uses both:
 * the two statements by name read it alone, and no other statement of the library ever reads it.
 */
@Testcontainers
@TestMethodOrder(OrderAnnotation.class)
class OutboxPriorityPlanIT {

  @Container
  static final PostgreSQLContainer postgres =
      new PostgreSQLContainer("postgres:18.1-alpine3.22");

  private static final Pattern NAMED = Pattern.compile("(?<![:\\w]):([a-zA-Z]\\w*)");

  private static final Map<String, String> TYPES =
      Map.ofEntries(
          Map.entry("now", "timestamptz"),
          Map.entry("afterKeys", "varchar"),
          Map.entry("afterIds", "varchar"),
          Map.entry("reserved", "varchar"),
          Map.entry("skipping", "boolean"),
          Map.entry("after", "varchar"),
          Map.entry("until", "varchar"),
          Map.entry("above", "bigint"),
          Map.entry("upTo", "bigint"),
          Map.entry("limit", "int"),
          Map.entry("ids", "varchar"),
          Map.entry("heads", "varchar"),
          Map.entry("kindA", "varchar"),
          Map.entry("kindB", "varchar"));

  private static final List<String> PLAN_MODES = List.of("force_custom_plan", "force_generic_plan");

  /** The only indexes the class claim may read, and the one table access: the rows it locks. */
  private static final Set<String> CLAIM_INDEXES =
      Set.of(
          "ix_outbox_priority_keyed",
          "ix_outbox_priority_unkeyed",
          "ix_outbox_concurrent_keyed",
          "ix_outbox_claimed_until",
          "outbox_pkey");

  private static final String PRIORITY_INDEX = "ix_outbox_priority_";

  /** The opt-in index of the count by name ({@code db/changelog/opentmf-outbox-names.sql}). */
  private static final String NAMES_INDEX = "ix_outbox_names";

  /** One claim of eight rows: a handful of index descents per key walked, in three classes. */
  private static final long BUFFER_BOUND = 900;

  /** One claim of a hundred rows with every class in flood: a hundred heads read per class. */
  private static final long FULL_BATCH_BUFFER_BOUND = 7_500;

  /** A walk stopped by its step bound: about eleven buffers a key stepped over. */
  private static final long BUFFERS_PER_STEP = 16;

  /**
   * The planner's estimate of a class statement's cost stays FAR below 100,000 - the default
   * {@code jit_above_cost} - whatever the table's size: above it PostgreSQL compiles the
   * statement on EVERY execution, a cached generic plan included (measured on a 5,000,000-row
   * table: 150-240 ms a claim). The estimate that grew with the table was the read of the keys in
   * flight: against a value the planner cannot see it took a third of the open rows to be under
   * a lease. Measured here and at 5,000,000 rows: 6,000 to 22,000.
   */
  private static final double COST_BOUND = 50_000;

  /** The keys in flight are read for a handful of rows, never for a share of the open rows. */
  private static final long IN_FLIGHT_ROWS_ESTIMATE_BOUND = 1_000;

  private static void assertNeverCompiled(String what, JsonNode explained, List<JsonNode> all) {
    assertThat(explained.has("JIT")).as(what + ": compiled by the JIT").isFalse();
    assertThat(explained.get("Plan").get("Total Cost").asDouble())
        .as(what + ": the planner's estimated cost")
        .isLessThan(COST_BOUND);
    for (JsonNode node : all) { // a plan that does not read the leases at all has none to bound
      if ("ix_outbox_claimed_until".equals(node.path("Index Name").asString(null))) {
        assertThat(node.get("Plan Rows").asLong())
            .as(what + ": the estimate of the rows under a lease")
            .isLessThanOrEqualTo(IN_FLIGHT_ROWS_ESTIMATE_BOUND);
      }
    }
  }

  /** The keys a class's walk reads at most, for a claim of {@code limit} rows. */
  private static int steps(int limit) {
    return Math.max(
        OutboxPriorityClaimSql.STEP_FLOOR, limit * OutboxPriorityClaimSql.STEPS_PER_ROW);
  }

  @BeforeAll
  static void schemaAndRelayedHistory() throws Exception {
    for (String changelog :
        List.of(
            "db/changelog/opentmf-outbox.sql",
            "db/changelog/opentmf-outbox-priority.sql",
            "db/changelog/opentmf-outbox-names.sql")) {
      new CommandScope("update")
          .addArgumentValue("url", postgres.getJdbcUrl())
          .addArgumentValue("username", postgres.getUsername())
          .addArgumentValue("password", postgres.getPassword())
          .addArgumentValue("changelogFile", changelog)
          .execute();
    }
    execute(
        """
        insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
          created_on, attempts, next_attempt_on, relayed_on, lane, ordering_key, priority)
        select 't', 'a', 'e', 'https://hub/' || (g % 50), '{}', now() - interval '1 day', 0,
          now() - interval '1 day', now() - interval '1 day',
          case when g % 3 = 0 then 'ORDERED' else 'CONCURRENT' end,
          case when g % 3 = 1 then 'https://hub/' || (g % 50) end,
          (array['HIGH', 'LOW', null, 'SOMETHING-NEW'])[1 + g % 4]
        from generate_series(1, 1000000) g""");
  }

  private static Connection connect() throws SQLException {
    return DriverManager.getConnection(
        postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
  }

  private static void execute(String... sql) throws SQLException {
    executeWithoutAnalyze(sql);
    executeWithoutAnalyze("vacuum analyze outbox");
  }

  private static void executeWithoutAnalyze(String... sql) throws SQLException {
    try (Connection c = connect();
        Statement st = c.createStatement()) {
      for (String s : sql) {
        st.execute(s);
      }
    }
  }

  /** CONCURRENT rows of one class: {@code rowsPerKey} due rows for each of {@code keys} keys. */
  private static String rows(String prefix, int keys, int rowsPerKey, String priority) {
    return """
        insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
          created_on, attempts, next_attempt_on, lane, ordering_key, priority)
        select 'case', 'a', 'e', 'hub', '{}', now(), 0, now() - interval '1 second',
          'CONCURRENT', '%1$s' || lpad(k::text, 7, '0'), %4$s
        from generate_series(1, %3$d) r, generate_series(1, %2$d) k
        order by r, k"""
        .formatted(prefix, keys, rowsPerKey, priority == null ? "null" : "'" + priority + "'");
  }

  private static final String CLEAN = "delete from outbox where relayed_on is null";

  /**
   * EXPLAIN (ANALYZE, BUFFERS) of one statement, PREPAREd with its named parameters as {@code
   * $n}, executed with the given argument expressions under the given plan mode, rolled back.
   */
  private static JsonNode explain(String statement, String planMode, Map<String, String> args)
      throws Exception {
    List<String> names = new ArrayList<>();
    Matcher named = NAMED.matcher(statement);
    StringBuilder sql = new StringBuilder();
    while (named.find()) {
      String name = named.group(1);
      if (!names.contains(name)) {
        names.add(name);
      }
      named.appendReplacement(sql, "\\$" + (names.indexOf(name) + 1));
    }
    named.appendTail(sql);
    String types = String.join(", ", names.stream().map(TYPES::get).toList());
    String values = String.join(", ", names.stream().map(args::get).toList());
    try (Connection c = connect();
        Statement st = c.createStatement()) {
      c.setAutoCommit(false);
      try {
        st.execute("set plan_cache_mode = " + planMode); // the measuring device, this session only
        st.execute("prepare stmt" + (names.isEmpty() ? "" : " (" + types + ")") + " as " + sql);
        try (ResultSet rs =
            st.executeQuery(
                "explain (analyze, buffers, format json) execute stmt"
                    + (names.isEmpty() ? "" : " (" + values + ")"))) {
          rs.next();
          return new ObjectMapper().readTree(rs.getString(1)).get(0);
        }
      } finally {
        c.rollback();
      }
    }
  }

  private static List<JsonNode> nodes(JsonNode node, List<JsonNode> into) {
    into.add(node);
    JsonNode children = node.get("Plans");
    if (children != null) {
      children.forEach(child -> nodes(child, into));
    }
    return into;
  }

  private static Set<String> indexes(List<JsonNode> all) {
    Set<String> names = new TreeSet<>();
    for (JsonNode node : all) {
      String index = node.path("Index Name").asString(null);
      if (index != null) {
        names.add(index);
      }
    }
    return names;
  }

  private static void assertNoTableScan(String what, List<JsonNode> all) {
    assertThat(all)
        .as(what)
        .noneMatch(
            n ->
                n.get("Node Type").asString().contains("Seq Scan")
                    && "outbox".equals(n.path("Relation Name").asString(null)));
  }

  private static String quoted(String text) {
    return "'" + text + "'";
  }

  /** The claim's parameters as SQL; the id cursors all alike. */
  private static Map<String, String> args(
      List<String> cursors, long afterId, int limit, List<Integer> reserved, boolean skipping) {
    return Map.of(
        "now", "now()",
        "afterKeys", quoted(OutboxRelayWorker.keysLiteral(cursors)),
        "afterIds", quoted("{%1$d,%1$d,%1$d}".formatted(afterId)),
        "limit", String.valueOf(limit),
        "reserved", quoted("{%d,%d,%d}".formatted(reserved.toArray())),
        "skipping", String.valueOf(skipping));
  }

  /**
   * One class claim under both plan modes: only its own indexes, the table only for the rows it
   * locks, at most {@code bufferBound} buffers. Returns the rows it locked, per mode.
   */
  private static List<Long> claim(
      String what,
      String afterHigh,
      String afterNormal,
      String afterLow,
      int limit,
      int reservedNormal,
      int reservedLow,
      long bufferBound)
      throws Exception {
    return claim(
        what,
        args(
            List.of(afterHigh, afterNormal, afterLow),
            0,
            limit,
            List.of(0, reservedNormal, reservedLow),
            false),
        limit,
        bufferBound);
  }

  private static List<Long> claim(
      String what, Map<String, String> args, int limit, long bufferBound) throws Exception {
    List<Long> locked = new ArrayList<>();
    for (String mode : PLAN_MODES) {
      JsonNode explained = explain(OutboxPriorityClaimSql.CLAIM, mode, args);
      JsonNode plan = explained.get("Plan");
      List<JsonNode> all = nodes(plan, new ArrayList<>());
      assertNoTableScan(what + " " + mode, all);
      assertNeverCompiled(what + " " + mode, explained, all);
      assertThat(indexes(all)).as(what + " " + mode + ": indexes read").isSubsetOf(CLAIM_INDEXES);
      assertThat(all)
          .filteredOn(n -> "outbox_pkey".equals(n.path("Index Name").asString(null)))
          .allSatisfy(n -> assertThat(n.get("Actual Loops").asLong()).isLessThanOrEqualTo(limit));
      long buffers =
          plan.get("Shared Hit Blocks").asLong() + plan.get("Shared Read Blocks").asLong();
      long rows =
          all.stream()
              .filter(n -> "LockRows".equals(n.get("Node Type").asString()))
              .mapToLong(n -> n.get("Actual Rows").asLong())
              .sum();
      System.out.printf(
          "PLAN-FIGURES: class claim | %s | limit %d | %s | %d rows %d buffers %.2f ms"
              + " | estimated cost %.0f%n",
          what,
          limit,
          mode,
          rows,
          buffers,
          explained.get("Execution Time").asDouble(),
          plan.get("Total Cost").asDouble());
      assertThat(buffers).as(what + " " + mode + ": buffers read").isLessThanOrEqualTo(bufferBound);
      locked.add(rows);
    }
    return locked;
  }

  @Test
  @Order(1)
  void idle_aMillionRelayedRows_nothingToClaim() throws Exception {
    assertThat(claim("idle", "", "", "", 8, 1, 1, 40)).containsOnly(0L);
    assertThat(claim("idle, from cursors", "k", "k", "k", 100, 20, 10, 40)).containsOnly(0L);
  }

  /** A flood of the lowest class never costs the urgent row: 100,000 LOW keys, one HIGH key. */
  @Test
  @Order(2)
  void aFloodOfOneClass_theOtherClassesAreFoundAtOnce() throws Exception {
    execute(
        rows("low:", 100_000, 1, "LOW"), rows("nrm:", 100, 1, null), rows("zzz:", 1, 1, "HIGH"));
    try {
      assertThat(claim("LOW flood", "", "", "", 8, 1, 1, BUFFER_BOUND)).containsOnly(8L);
      assertThat(claim("LOW flood, cursors", "m", "nrm:0000050", "low:0050000", 8, 1, 1, 900))
          .containsOnly(8L);
      assertThat(claim("LOW flood, full batch", "", "", "", 100, 20, 10, FULL_BATCH_BUFFER_BOUND))
          .containsOnly(100L);
    } finally {
      execute(CLEAN);
    }
  }

  /** Every class in flood, from any cursor: a full batch reads a hundred heads per class. */
  @Test
  @Order(3)
  void everyClassInFlood_aFullBatch_fromAnyCursor() throws Exception {
    execute(
        rows("a:", 10_000, 10, "HIGH"),
        rows("b:", 10_000, 10, null),
        rows("c:", 10_000, 10, "LOW"));
    try {
      for (String cursor : List.of("", "0005000", "0009999")) {
        assertThat(
                claim(
                    "three floods from " + cursor,
                    cursor.isEmpty() ? "" : "a:" + cursor,
                    cursor.isEmpty() ? "" : "b:" + cursor,
                    cursor.isEmpty() ? "" : "c:" + cursor,
                    100,
                    20,
                    10,
                    FULL_BATCH_BUFFER_BOUND))
            .containsOnly(100L);
        assertThat(claim("three floods, eight rows", "", "", "", 8, 1, 1, BUFFER_BOUND))
            .containsOnly(8L);
      }
    } finally {
      execute(CLEAN);
    }
  }

  /**
   * Keys that hold rows of two classes are the urgent class's: the LOW walk steps over them, and
   * its step bound keeps that to a bounded number of probes a claim - 20,000 such keys here.
   */
  @Test
  @Order(4)
  void keysOfTwoClasses_areSteppedOverByTheLowerClass_withinItsStepBound() throws Exception {
    execute(
        rows("mix:", 20_000, 1, "LOW"), rows("mix:", 20_000, 1, "HIGH"), rows("zz:", 1, 3, "LOW"));
    try {
      long bound = BUFFER_BOUND + BUFFERS_PER_STEP * steps(8);
      assertThat(claim("keys of two classes", "", "", "", 8, 1, 1, bound)).containsOnly(8L);
      // past the keys of two classes the LOW walk finds the one key that is only LOW's
      assertThat(claim("keys of two classes, LOW past them", "", "", "mix:9999999", 8, 1, 1, bound))
          .containsOnly(8L);
    } finally {
      execute(CLEAN);
    }
  }

  /** A key of 100,000 rows with an urgent row far down: one probe finds it, one its head. */
  @Test
  @Order(5)
  void aKeyOfAHundredThousandRows_isNeverReadThrough() throws Exception {
    execute(
        rows("long:", 1, 100_000, "LOW"),
        """
        insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
          created_on, attempts, next_attempt_on, lane, ordering_key, priority)
        values ('case', 'a', 'e', 'hub', '{}', now(), 0, now() - interval '1 second',
          'CONCURRENT', 'long:0000001', 'HIGH')""");
    try {
      // the key's head is its oldest row, a LOW one: the HIGH row behind it brings it along
      assertThat(claim("a long key with an urgent row", "", "", "", 8, 1, 1, 200))
          .containsOnly(1L);
      executeWithoutAnalyze(
          """
          update outbox set claimed_until = now() + interval '1 minute'
          where id = (select min(id) from outbox where ordering_key = 'long:0000001')""");
      assertThat(claim("a long key, in flight", "", "", "", 8, 1, 1, 200)).containsOnly(0L);
    } finally {
      execute(CLEAN);
    }
  }

  /** A class whose keys are all backing off costs a claim its step bound, never the backlog. */
  @Test
  @Order(6)
  void aClassWhoseKeysAllBackOff_costsItsStepBound() throws Exception {
    execute(
        rows("back:", 50_000, 1, "LOW"),
        "update outbox set next_attempt_on = now() + interval '1 hour' where relayed_on is null",
        rows("high:", 100, 1, "HIGH"));
    try {
      long bound = BUFFER_BOUND + BUFFERS_PER_STEP * steps(8);
      assertThat(claim("a class backing off", "", "", "", 8, 1, 1, bound)).containsOnly(8L);
    } finally {
      execute(CLEAN);
    }
  }

  /** Rows without a key, by class: each class's own index, in id order. */
  @Test
  @Order(7)
  void rowsWithoutAKey_areReadByClass() throws Exception {
    execute(
        """
        insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
          created_on, attempts, next_attempt_on, lane, ordering_key, priority)
        select 'case', 'a', 'e', 'hub', '{}', now(), 0, now() - interval '1 second',
          'CONCURRENT', null, (array['LOW', 'LOW', 'LOW', 'LOW', null, 'HIGH'])[1 + g % 6]
        from generate_series(1, 120000) g""");
    try {
      assertThat(claim("no key", "", "", "", 8, 1, 1, 200)).containsOnly(8L);
      assertThat(claim("no key, full batch", "", "", "", 100, 20, 10, 1_200)).containsOnly(100L);
    } finally {
      execute(CLEAN);
    }
  }

  /**
   * The skip window of a pod that leaves rows, from the middle of 120,000 rows without a key and
   * of 10,000 keys: a third of it for each class, read on from the cursors.
   */
  @Test
  @Order(8)
  void aSkipWindow_isReadOnFromItsCursors() throws Exception {
    execute(
        """
        insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
          created_on, attempts, next_attempt_on, lane, ordering_key, priority)
        select 'case', 'a', 'e', 'hub', '{}', now(), 0, now() - interval '1 second',
          'CONCURRENT', case when g % 12 = 0 then 'k' || lpad(g::text, 7, '0') end,
          (array['LOW', null, 'HIGH'])[1 + g % 3]
        from generate_series(1, 120000) g""");
    try {
      long middle;
      try (Connection c = connect();
          Statement st = c.createStatement();
          ResultSet rs =
              st.executeQuery("select max(id) - 60000 from outbox where relayed_on is null")) {
        rs.next();
        middle = rs.getLong(1);
      }
      Map<String, String> args =
          args(
              List.of("k0060000", "k0060000", "k0060000"), middle, 80, List.of(0, 26, 26), true);
      assertThat(claim("skip window", args, 80, 4_500)).containsOnly(80L);
    } finally {
      execute(CLEAN);
    }
  }

  // ------------------------------------------------------------------- gauges

  private static final Map<String, String> GAUGES =
      Map.of(
          "pending by class", OutboxPriorityGaugeSql.OPEN_NOT_PARKED,
          "parked by class", OutboxPriorityGaugeSql.PARKED,
          "relay-lag by class", OutboxPriorityGaugeSql.OPEN_SINCE,
          "in-flight by class", OutboxPriorityGaugeSql.IN_FLIGHT);

  private static final Map<String, Set<String>> GAUGE_INDEXES =
      Map.of(
          "pending by class", Set.of("ix_outbox_priority_keyed", "ix_outbox_priority_unkeyed"),
          "parked by class", Set.of("ix_outbox_priority_parked"),
          "relay-lag by class", Set.of("ix_outbox_priority_since"),
          "in-flight by class", Set.of("ix_outbox_claimed_until"));

  private static void assertGauges(String state, long bufferBound) throws Exception {
    for (Map.Entry<String, String> gauge : GAUGES.entrySet()) {
      for (String mode : PLAN_MODES) {
        JsonNode explained = explain(gauge.getValue(), mode, Map.of("now", "now()"));
        JsonNode plan = explained.get("Plan");
        List<JsonNode> all = nodes(plan, new ArrayList<>());
        String what = state + ": " + gauge.getKey() + " " + mode;
        assertNoTableScan(what, all);
        assertNeverCompiled(what, explained, all);
        assertThat(indexes(all)).as(what).isEqualTo(GAUGE_INDEXES.get(gauge.getKey()));
        long buffers =
            plan.get("Shared Hit Blocks").asLong() + plan.get("Shared Read Blocks").asLong();
        System.out.printf(
            "PLAN-FIGURES: %s | %s | %s | %d buffers %.2f ms%n",
            gauge.getKey(), state, mode, buffers, explained.get("Execution Time").asDouble());
        assertThat(buffers).as(what + ": buffers read").isLessThanOrEqualTo(bufferBound);
      }
    }
  }

  @Test
  @Order(10)
  void theGaugesByClass_idle_neverReadTheRelayedRows() throws Exception {
    assertGauges("idle", 30);
  }

  @Test
  @Order(11)
  void theGaugesByClass_withABacklog_readOnlyTheirOwnIndexes() throws Exception {
    execute(BACKLOG);
    try {
      assertGauges("a backlog of 122,000 rows", 1_500);
    } finally {
      execute(CLEAN, "delete from outbox where aggregate_type = 'stale'");
    }
  }

  // ------------------------------------------- the count by name

  private static final Map<String, String> NAME_GAUGES =
      Map.of(
          "by name", OutboxNameGaugeSql.BY_KIND,
          "by name and class", OutboxNameGaugeSql.BY_KIND_AND_CLASS);

  /** Both statements by name, under both plan modes: their own index and nothing else. */
  private static void assertNameGauges(String state, long bufferBound) throws Exception {
    assertNameGauges(state, bufferBound, true);
  }

  /**
   * @param indexAlone false for a table never analysed: its unknown size makes the planner take the
   *     same one index and then the open rows it names, not the index alone
   */
  private static void assertNameGauges(String state, long bufferBound, boolean indexAlone)
      throws Exception {
    for (Map.Entry<String, String> gauge : NAME_GAUGES.entrySet()) {
      for (String mode : PLAN_MODES) {
        JsonNode explained =
            explain(
                gauge.getValue().replace(":kinds", ":kindA, :kindB"),
                mode,
                Map.of("now", "now()", "kindA", "'stale'", "kindB", "'nothing'"));
        JsonNode plan = explained.get("Plan");
        List<JsonNode> all = nodes(plan, new ArrayList<>());
        String what = state + ": " + gauge.getKey() + " " + mode;
        assertNoTableScan(what, all);
        assertThat(indexes(all)).as(what).containsExactly(NAMES_INDEX);
        if (indexAlone) {
          assertThat(all).as(what).noneMatch(n -> n.get("Node Type").asString().contains("Heap"));
        }
        long buffers =
            plan.get("Shared Hit Blocks").asLong() + plan.get("Shared Read Blocks").asLong();
        System.out.printf(
            "PLAN-FIGURES: %s | %s | %s | %d buffers %.2f ms%n",
            gauge.getKey(), state, mode, buffers, explained.get("Execution Time").asDouble());
        assertThat(buffers).as(what + ": buffers read").isLessThanOrEqualTo(bufferBound);
      }
    }
  }

  @Test
  @Order(12)
  void theCountByName_idle_neverReadsTheRelayedRows() throws Exception {
    assertNameGauges("idle", 30);
  }

  // ------------------------------------------- the statements without classes

  /** The production backlog of {@link OutboxClaimPlanIT}, its rows in three classes and none. */
  private static final String[] BACKLOG = {
    """
    insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
      created_on, attempts, next_attempt_on, lane, ordering_key, priority)
    select 'stale', 'a', 'e', 'hub:k' || (g % 10000), '{}', now(), 0,
      now() - interval '1 second', 'CONCURRENT', 'hub:k' || (g % 10000),
      (array['HIGH', 'LOW', null])[1 + (g % 10000) % 3]
    from generate_series(1, 100000) g""",
    """
    insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
      created_on, attempts, next_attempt_on, lane, ordering_key, priority)
    select 'stale', 'a', 'e', 'topic', '{}', now(), 0, now() - interval '1 second',
      case when g % 2 = 0 then 'ORDERED' else 'CONCURRENT' end, null,
      (array['HIGH', 'LOW', null])[1 + g % 3]
    from generate_series(1, 20000) g""",
    """
    insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
      created_on, attempts, next_attempt_on, parked_on, lane, ordering_key, priority)
    select 'stale', 'a', 'e', 'hub:p', '{}', now(), 5, now(), now(),
      case when g % 2 = 0 then 'CONCURRENT' else 'ORDERED' end, null,
      (array['HIGH', 'LOW', null])[1 + g % 3]
    from generate_series(1, 2000) g"""
  };

  /** Every statement the relay runs WITHOUT the classes: none may read a class index. */
  private static void assertTheStatementsWithoutClassesNeverReadAClassIndex(String state)
      throws Exception {
    String ids;
    try (Connection c = connect();
        Statement st = c.createStatement();
        ResultSet rs =
            st.executeQuery(
                "select '{' || string_agg(id::text, ',') || '}' from (select id from outbox"
                    + " where relayed_on is null and lane = 'CONCURRENT' and ordering_key is not"
                    + " null order by id limit 100) h")) {
      rs.next();
      ids = quoted(rs.getString(1));
    }
    Map<String, String> statements =
        Map.ofEntries(
            Map.entry("first pass", OutboxClaimSql.CONCURRENT),
            Map.entry("skipping, keyed", OutboxSkippingClaimSql.KEYED),
            Map.entry("skipping, no key", OutboxSkippingClaimSql.UNKEYED),
            Map.entry("head keys", OutboxClaimSql.CONCURRENT_HEADS),
            Map.entry("wrap pass", OutboxClaimSql.CONCURRENT_WRAP),
            Map.entry("ordered claim", OutboxClaimSql.ORDERED),
            Map.entry("re-check", OutboxClaimSql.RECHECK),
            Map.entry("key runs", OutboxClaimSql.TAIL),
            Map.entry("key runs lock", OutboxClaimSql.TAIL_LOCK),
            Map.entry("pending", OutboxGaugeSql.OPEN_NOT_PARKED),
            Map.entry("parked", OutboxGaugeSql.PARKED),
            Map.entry("relay-lag", OutboxGaugeSql.OPEN_SINCE),
            Map.entry("in-flight", OutboxGaugeSql.IN_FLIGHT));
    Map<String, String> args =
        Map.of(
            "now", "now()",
            "after", "'hub:k5000'",
            "until", "'hub:k5'",
            "above", "0",
            "upTo", "9223372036854775807",
            "limit", "100",
            "ids", ids,
            "heads", ids);
    for (Map.Entry<String, String> statement : statements.entrySet()) {
      for (String mode : PLAN_MODES) {
        List<JsonNode> all =
            nodes(explain(statement.getValue(), mode, args).get("Plan"), new ArrayList<>());
        assertThat(indexes(all))
            .as("%s: %s under %s reads no opt-in index", state, statement.getKey(), mode)
            .noneMatch(index -> index.startsWith(PRIORITY_INDEX) || index.equals(NAMES_INDEX));
      }
    }
  }

  private static void assertEveryClassStatementBounded(String state) throws Exception {
    assertThat(claim(state, "", "", "", 100, 20, 10, FULL_BATCH_BUFFER_BOUND)).containsOnly(100L);
    assertThat(claim(state + ", cursors", "hub:k5000", "hub:k5", "hub:k7", 100, 20, 10, 7_500))
        .containsOnly(100L);
    assertThat(claim(state + ", eight rows", "hub:k5000", "hub:k5", "hub:k7", 8, 1, 1, 900))
        .containsOnly(8L);
  }

  @Test
  @Order(20)
  void everyStatement_keepsItsPlan_onFreshStatistics() throws Exception {
    execute(BACKLOG);
    try {
      assertEveryClassStatementBounded("fresh statistics");
      assertTheStatementsWithoutClassesNeverReadAClassIndex("fresh statistics");
      assertNameGauges("fresh statistics", 5_000);
    } finally {
      execute("delete from outbox where aggregate_type = 'stale'");
    }
  }

  /** The statistics say the open set is empty (analysed at rest), then a backlog piles up. */
  @Test
  @Order(21)
  void everyStatement_keepsItsPlan_onStatisticsTakenWhileTheOpenSetWasEmpty() throws Exception {
    execute(CLEAN, "alter table outbox set (autovacuum_enabled = false)");
    executeWithoutAnalyze(BACKLOG);
    try {
      assertEveryClassStatementBounded("analysed empty, then a backlog");
      assertTheStatementsWithoutClassesNeverReadAClassIndex("analysed empty, then a backlog");
      assertNameGauges("analysed empty, then a backlog", 300_000);
    } finally {
      execute(
          "delete from outbox where aggregate_type = 'stale'",
          "alter table outbox reset (autovacuum_enabled)");
    }
  }

  /** A table never analysed that takes a backlog: no column statistics, its size unknown. */
  @Test
  @Order(22)
  void everyStatement_keepsItsPlan_onATableNeverAnalysed() throws Exception {
    executeWithoutAnalyze("alter table outbox set (autovacuum_enabled = false)", CLEAN);
    executeWithoutAnalyze(BACKLOG);
    executeWithoutAnalyze(
        """
        delete from pg_statistic where starelid in (select 'outbox'::regclass union all
          select indexrelid from pg_index where indrelid = 'outbox'::regclass)""",
        "update pg_class set reltuples = -1, relpages = 0, relallvisible = 0"
            + " where oid = 'outbox'::regclass",
        """
        update pg_class set reltuples = 0, relpages = 1
        where oid in (select indexrelid from pg_index where indrelid = 'outbox'::regclass)""");
    try {
      assertEveryClassStatementBounded("never analysed");
      assertTheStatementsWithoutClassesNeverReadAClassIndex("never analysed");
      assertNameGauges("never analysed", 300_000, false);
    } finally {
      execute(
          "delete from outbox where aggregate_type = 'stale'",
          "alter table outbox reset (autovacuum_enabled)");
    }
  }

  /**
   * PostgreSQL's plan cache settles on the GENERIC plan: no parameter of the claim is visible to
   * the planner, so a custom plan costs the same and is given up after five executions - the
   * claim is then no longer planned at all. Were a parameter to become visible, every claim would
   * be planned again (about 3 ms each).
   */
  @Test
  @Order(30)
  void thePlanCache_settlesOnTheGenericPlan() throws Exception {
    execute(BACKLOG);
    List<String> names = new ArrayList<>();
    Matcher named = NAMED.matcher(OutboxPriorityClaimSql.CLAIM);
    StringBuilder sql = new StringBuilder();
    while (named.find()) {
      if (!names.contains(named.group(1))) {
        names.add(named.group(1));
      }
      named.appendReplacement(sql, "\\$" + (names.indexOf(named.group(1)) + 1));
    }
    named.appendTail(sql);
    try (Connection c = connect();
        Statement st = c.createStatement()) {
      c.setAutoCommit(false);
      st.execute(
          "prepare stmt ("
              + String.join(", ", names.stream().map(TYPES::get).toList())
              + ") as "
              + sql);
      for (int run = 1; run <= 8; run++) {
        Map<String, String> args =
            args(
                List.of("hub:k" + run * 1000, "hub:k" + run * 7, ""),
                run,
                run * 12,
                List.of(0, run * 2, run),
                run % 2 == 0);
        st.execute(
            "execute stmt (" + String.join(", ", names.stream().map(args::get).toList()) + ")");
      }
      try (ResultSet rs =
          st.executeQuery(
              "select generic_plans, custom_plans from pg_prepared_statements"
                  + " where name = 'stmt'")) {
        rs.next();
        assertThat(rs.getLong(2)).as("custom plans before the cache settles").isEqualTo(5);
        assertThat(rs.getLong(1)).as("generic plans afterwards").isEqualTo(3);
      }
      c.rollback();
    } finally {
      execute("delete from outbox where aggregate_type = 'stale'");
    }
  }
}
