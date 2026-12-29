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
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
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
 * The CONCURRENT claim's COST, pinned on the real planner: {@code EXPLAIN (ANALYZE, BUFFERS)} of
 * {@link OutboxClaimSql#CONCURRENT} and {@link OutboxClaimSql#CONCURRENT_WRAP} (and the short
 * pass's {@link OutboxClaimSql#CONCURRENT_HEADS}) - the very texts
 * the repository runs, PREPAREd - over a table carrying 1,000,000 relayed rows, every case under
 * BOTH a custom and a generic plan ({@code plan_cache_mode} set on this test's own connection as a
 * measuring device - the library never sets it). In every case the claim must not read the
 * relayed part of the table (no sequential scan, no primary-key walk beyond the rows it claims),
 * its key skip-scan must filter no rows (the key range is an index condition, never a filter),
 * and it must touch a small, FIXED number of buffers - whatever the size of the table, of the
 * lane's backlog or of one key's backlog, in flight or not, above or below the cursor.
 */
@Testcontainers
@TestMethodOrder(OrderAnnotation.class)
class OutboxClaimPlanIT {

  @Container
  static final PostgreSQLContainer postgres =
      new PostgreSQLContainer("postgres:18.1-alpine3.22");

  /** The claim's row limit in most cases (1.5.x took as many rows as free slots, default 8). */
  private static final int LIMIT = 8;

  /** Measured 2-131 at 5M relayed rows; the 1.3.0 first cut read 508,427. */
  private static final long BUFFER_BOUND = 400;

  /**
   * A FULL claim since 1.6.0: up to {@code batch-size} (default 100) rows, ahead of the slots -
   * the lane's hand-off queue.
   */
  private static final int FULL_BATCH = 100;

  /** The bound of a full batch's claim: the same shape, more heads - linear in the rows taken. */
  private static final long FULL_BATCH_BUFFER_BOUND = 2_500;

  private static final Pattern NAMED = Pattern.compile("(?<!:):(\\w+)");

  /** The parameter types of the claim statements, by name. */
  private static final Map<String, String> TYPES =
      Map.ofEntries(
          Map.entry("now", "timestamptz"),
          Map.entry("after", "varchar"),
          Map.entry("until", "varchar"),
          Map.entry("above", "bigint"),
          Map.entry("upTo", "bigint"),
          Map.entry("limit", "int"),
          Map.entry("cutoff", "timestamptz"),
          Map.entry("destination", "varchar"),
          Map.entry("parkedFrom", "timestamptz"),
          Map.entry("parkedTo", "timestamptz"),
          Map.entry("reference", "varchar"),
          Map.entry("addressA", "varchar"),
          Map.entry("addressB", "varchar"),
          Map.entry("namespace", "int"),
          Map.entry("keys", "varchar"),
          Map.entry("ids", "varchar"),
          Map.entry("heads", "varchar"),
          Map.entry("id", "bigint"),
          Map.entry("stamp", "timestamptz"),
          Map.entry("relayedOn", "timestamptz"),
          Map.entry("stamps", "varchar"),
          Map.entry("renewed", "varchar"),
          Map.entry("since", "varchar"));

  private static final List<String> PLAN_MODES = List.of("force_custom_plan", "force_generic_plan");

  @BeforeAll
  static void schemaAndRelayedHistory() throws Exception {
    new CommandScope("update")
        .addArgumentValue("url", postgres.getJdbcUrl())
        .addArgumentValue("username", postgres.getUsername())
        .addArgumentValue("password", postgres.getPassword())
        .addArgumentValue("changelogFile", "db/changelog/opentmf-outbox.sql")
        .execute();
    execute(
        """
        insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
          created_on, attempts, next_attempt_on, relayed_on, lane, ordering_key)
        select 't', 'a', 'e', 'https://hub/' || (g % 50), '{}', now() - interval '1 day', 0,
          now() - interval '1 day', now() - interval '1 day',
          case when g % 3 = 0 then 'CONCURRENT' else 'ORDERED' end,
          case when g % 3 = 0 then 'https://hub/' || (g % 50) end
        from generate_series(1, 1000000) g""");
  }

  private static Connection connect() throws SQLException {
    return DriverManager.getConnection(
        postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
  }

  private static void execute(String... sql) throws SQLException {
    try (Connection c = connect();
        Statement st = c.createStatement()) {
      for (String s : sql) {
        st.execute(s);
      }
      st.execute("vacuum analyze outbox");
    }
  }

  /**
   * EXPLAIN (ANALYZE, BUFFERS) of one claim statement, PREPAREd with its named parameters as
   * {@code $n}, executed with the given argument expressions under the given plan mode, rolled
   * back (ANALYZE runs the FOR UPDATE).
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
        st.execute("prepare claim" + (names.isEmpty() ? "" : " (" + types + ")") + " as " + sql);
        try (ResultSet rs =
            st.executeQuery(
                "explain (analyze, buffers, format json) execute claim"
                    + (names.isEmpty() ? "" : " (" + values + ")"))) {
          rs.next();
          return new ObjectMapper().readTree(rs.getString(1)).get(0);
        }
      } finally {
        c.rollback();
      }
    }
  }

  private static JsonNode explainClaim(String planMode, String after) throws Exception {
    return explainClaim(planMode, after, LIMIT);
  }

  private static JsonNode explainClaim(String planMode, String after, int limit)
      throws Exception {
    return explain(
        OutboxClaimSql.CONCURRENT,
        planMode,
        Map.of("now", "now()", "after", "'" + after + "'", "limit", String.valueOf(limit)));
  }

  private static JsonNode explainWrap(String planMode, String until) throws Exception {
    return explainWrap(planMode, until, LIMIT);
  }

  private static JsonNode explainWrap(String planMode, String until, int limit)
      throws Exception {
    return explain(
        OutboxClaimSql.CONCURRENT_WRAP,
        planMode,
        Map.of("now", "now()", "until", "'" + until + "'", "limit", String.valueOf(limit)));
  }

  /**
   * The keys of a short first pass's heads ({@link OutboxClaimSql#CONCURRENT_HEADS}, the D3
   * fairness fix) under both plan modes: the claim's own key walk and heads, so the claim's shape
   * - no scan, the key range an index condition, the primary key only for the heads it returns, a
   * bounded buffer count. Returns the heads found, per mode.
   */
  private static List<Long> headKeysUnderBothModes(String after, int limit, long bufferBound)
      throws Exception {
    List<Long> found = new ArrayList<>();
    for (String mode : PLAN_MODES) {
      JsonNode explained =
          explain(
              OutboxClaimSql.CONCURRENT_HEADS,
              mode,
              Map.of("now", "now()", "after", "'" + after + "'", "limit", String.valueOf(limit)));
      JsonNode plan = explained.get("Plan");
      List<JsonNode> all = nodes(plan, new ArrayList<>());
      assertThat(all)
          .as("%s: rows filtered on the key skip-scan of the head keys", mode)
          .filteredOn(
              n -> "ix_outbox_concurrent_keyed".equals(n.path("Index Name").asString(null)))
          .allSatisfy(
              n ->
                  assertThat(n.path("Rows Removed by Filter").asLong(0))
                      .isLessThanOrEqualTo(limit));
      assertThat(all)
          .as("%s: no sequential scan of outbox for the head keys", mode)
          .noneMatch(
              n ->
                  n.get("Node Type").asString().equals("Seq Scan")
                      && "outbox".equals(n.path("Relation Name").asString(null)));
      assertThat(all)
          .as("%s: the primary key only for the heads found", mode)
          .filteredOn(n -> "outbox_pkey".equals(n.path("Index Name").asString(null)))
          .allSatisfy(n -> assertThat(n.get("Actual Loops").asLong()).isLessThanOrEqualTo(limit));
      long buffers =
          plan.get("Shared Hit Blocks").asLong() + plan.get("Shared Read Blocks").asLong();
      System.out.printf(
          "PLAN-FIGURES: head keys of %d | %s %d buffers %.2f ms%n",
          limit, mode, buffers, explained.get("Execution Time").asDouble());
      assertThat(buffers)
          .as("%s: buffers read by the head keys", mode)
          .isLessThanOrEqualTo(bufferBound);
      found.add(plan.get("Actual Rows").asLong());
    }
    return found;
  }

  /** The claim of both statements' cases under both plan modes: rows claimed, per mode. */
  private static List<Long> claimedUnderBothModes(Callable<String, JsonNode> claim)
      throws Exception {
    return claimedUnderBothModes(claim, LIMIT, BUFFER_BOUND);
  }

  private static List<Long> claimedUnderBothModes(
      Callable<String, JsonNode> claim, int limit, long bufferBound) throws Exception {
    List<Long> claimed = new ArrayList<>();
    for (String mode : PLAN_MODES) {
      claimed.add(assertBoundedClaim(mode, claim.call(mode), limit, bufferBound));
    }
    return claimed;
  }

  /** A claim under one plan mode. */
  @FunctionalInterface
  interface Callable<A, R> {
    R call(A argument) throws Exception;
  }

  /** Every node of one statement's plan under both modes, for the record (the PR's evidence). */
  private static void printNodes(String what, String statement, Map<String, String> args)
      throws Exception {
    for (String mode : PLAN_MODES) {
      JsonNode plan = explain(statement, mode, args).get("Plan");
      for (JsonNode n : nodes(plan, new ArrayList<>())) {
        System.out.printf(
            "PLAN-NODES: %s, %s: %s%s rows %d x %d loops, %d buffers%n",
            what,
            mode.substring(6, 13),
            n.get("Node Type").asString(),
            n.has("Index Name")
                ? " on " + n.get("Index Name").asString()
                : n.has("Relation Name") ? " on " + n.get("Relation Name").asString() : "",
            n.get("Actual Rows").asLong(),
            n.get("Actual Loops").asLong(),
            n.path("Shared Hit Blocks").asLong() + n.path("Shared Read Blocks").asLong());
      }
      System.out.printf(
          "PLAN-NODES: %s, %s: total %d buffers (bound %d)%n",
          what,
          mode.substring(6, 13),
          plan.get("Shared Hit Blocks").asLong() + plan.get("Shared Read Blocks").asLong(),
          FULL_BATCH_BUFFER_BOUND);
    }
  }

  /** Every plan node, depth first. */
  private static List<JsonNode> nodes(JsonNode node, List<JsonNode> into) {
    into.add(node);
    JsonNode children = node.get("Plans");
    if (children != null) {
      children.forEach(child -> nodes(child, into));
    }
    return into;
  }

  /**
   * The shape every case must keep: no sequential scan of the table, the primary key used only
   * to fetch the rows claimed, and a fixed, small buffer count. Returns the claimed row count.
   */
  private static long assertBoundedClaim(
      String planMode, JsonNode explained, int limit, long bufferBound) {
    JsonNode plan = explained.get("Plan");
    List<JsonNode> all = nodes(plan, new ArrayList<>());
    // the key range is an INDEX CONDITION under either plan mode, never a filter over a backlog
    assertThat(all)
        .as("%s: rows filtered on the key skip-scan", planMode)
        .filteredOn(n -> "ix_outbox_concurrent_keyed".equals(n.path("Index Name").asString(null)))
        .allSatisfy(
            n ->
                assertThat(n.path("Rows Removed by Filter").asLong(0))
                    .isLessThanOrEqualTo(limit));
    assertThat(all)
        .noneMatch(
            n ->
                n.get("Node Type").asString().equals("Seq Scan")
                    && "outbox".equals(n.path("Relation Name").asString(null)));
    assertThat(all)
        .filteredOn(n -> "outbox_pkey".equals(n.path("Index Name").asString(null)))
        .allSatisfy(
            n -> {
              assertThat(n.get("Actual Loops").asLong()).isLessThanOrEqualTo(limit);
              // the locked row is re-checked against the WHOLE eligibility predicate
              assertThat(n.path("Filter").asString(""))
                  .contains("next_attempt_on <=")
                  .contains("release_at <=")
                  .contains("claimed_until <=")
                  .contains("COALESCE(relayed_on, cancelled_on, parked_on) IS NULL");
            });
    long buffers = plan.get("Shared Hit Blocks").asLong() + plan.get("Shared Read Blocks").asLong();
    System.out.printf(
        "PLAN-FIGURES: claim of %d | %s %d buffers %.2f ms%n",
        limit, planMode, buffers, explained.get("Execution Time").asDouble());
    assertThat(buffers)
        .as("%s: buffers read by one claim", planMode)
        .isLessThanOrEqualTo(bufferBound);
    return plan.get("Actual Rows").asLong();
  }

  @Test
  @Order(1)
  void idle_aMillionRelayedRows_noneClaimable() throws Exception {
    assertThat(claimedUnderBothModes(mode -> explainClaim(mode, ""))).containsOnly(0L);
  }

  @Test
  @Order(2)
  void aHundredThousandRowsOfOneKey_whoseFirstRowIsInFlight() throws Exception {
    execute(
        """
        insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
          created_on, attempts, next_attempt_on, lane, ordering_key)
        select 't', 'a', 'e', 'hub:1', '{}', now(), 0, now() - interval '1 second',
          'CONCURRENT', 'hub:1'
        from generate_series(1, 100000)""",
        """
        update outbox set claimed_until = now() + interval '2 minutes',
          next_attempt_on = now() + interval '2 minutes'
        where id = (select min(id) from outbox where ordering_key = 'hub:1'
          and relayed_on is null)""");

    assertThat(claimedUnderBothModes(mode -> explainClaim(mode, ""))).containsOnly(0L); // busy
  }

  @Test
  @Order(4)
  void theSameBacklog_withItsKeyNotInFlight_claimsExactlyItsHead() throws Exception {
    execute(
        """
        update outbox set claimed_until = null, next_attempt_on = now() - interval '1 second'
        where ordering_key = 'hub:1' and relayed_on is null and claimed_until is not null""");

    assertThat(claimedUnderBothModes(mode -> explainClaim(mode, ""))).containsOnly(1L);
  }

  /**
   * The wrap pass with a large backlog ABOVE the cursor: keys up to "hub:0" while 100,000 rows
   * of "hub:1" are pending - the bound is an index condition, so not one of them is read.
   */
  @Test
  @Order(5)
  void theWrapPass_neverReadsTheBacklogAboveTheCursor() throws Exception {
    assertThat(claimedUnderBothModes(mode -> explainWrap(mode, "hub:0"))).containsOnly(0L);
  }

  @Test
  @Order(6)
  void tenThousandKeysOfTenRows_fromAnyCursor() throws Exception {
    execute(
        "delete from outbox where relayed_on is null",
        """
        insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
          created_on, attempts, next_attempt_on, lane, ordering_key)
        select 't', 'a', 'e', 'hub:k' || (g % 10000), '{}', now(), 0,
          now() - interval '1 second', 'CONCURRENT', 'hub:k' || (g % 10000)
        from generate_series(1, 100000) g""");

    assertThat(claimedUnderBothModes(mode -> explainClaim(mode, ""))).containsOnly(8L);
    assertThat(claimedUnderBothModes(mode -> explainClaim(mode, "hub:k5000"))).containsOnly(8L);
    // the wrap: keys up to the cursor (string order - "hub:k1000" would bound it to five keys)
    assertThat(claimedUnderBothModes(mode -> explainWrap(mode, "hub:k5"))).containsOnly(8L);
  }

  /**
   * 1.6.0 claims ahead of the slots - a FULL batch of {@value #FULL_BATCH} heads on the same data:
   * the same shape (key range an index condition, the primary key only for the rows claimed, no
   * scan), the buffers linear in the rows taken.
   */
  @Test
  @Order(6)
  void tenThousandKeysOfTenRows_aFullBatch_fromAnyCursor() throws Exception {
    assertThat(
            claimedUnderBothModes(
                mode -> explainClaim(mode, "", FULL_BATCH), FULL_BATCH, FULL_BATCH_BUFFER_BOUND))
        .containsOnly((long) FULL_BATCH);
    assertThat(
            claimedUnderBothModes(
                mode -> explainClaim(mode, "hub:k5000", FULL_BATCH),
                FULL_BATCH,
                FULL_BATCH_BUFFER_BOUND))
        .containsOnly((long) FULL_BATCH);
    assertThat(
            claimedUnderBothModes(
                mode -> explainWrap(mode, "hub:k5", FULL_BATCH),
                FULL_BATCH,
                FULL_BATCH_BUFFER_BOUND))
        .containsOnly((long) FULL_BATCH);
    // a short first pass's head keys: the same walk, the same bound
    assertThat(headKeysUnderBothModes("", FULL_BATCH, FULL_BATCH_BUFFER_BOUND))
        .containsOnly((long) FULL_BATCH);
    assertThat(headKeysUnderBothModes("hub:k5000", FULL_BATCH, FULL_BATCH_BUFFER_BOUND))
        .containsOnly((long) FULL_BATCH);
  }

  // ------------------------------------------------------------ gauges and prune (F-1, F-2)

  /**
   * One statement under both plan modes: no sequential scan of {@code outbox}, and every index
   * it reads is one of {@code allowed}. Returns the generic run's buffers and time, for the record.
   */
  private static String assertIndexedOnly(
      String what, String statement, Map<String, String> args, List<String> allowed)
      throws Exception {
    StringBuilder figures = new StringBuilder(what);
    for (String mode : PLAN_MODES) {
      JsonNode explained = explain(statement, mode, args);
      List<JsonNode> all = nodes(explained.get("Plan"), new ArrayList<>());
      assertThat(all)
          .as("%s, %s: no sequential scan of outbox", what, mode)
          .noneMatch(
              n ->
                  n.get("Node Type").asString().equals("Seq Scan")
                      && "outbox".equals(n.path("Relation Name").asString(null)));
      assertThat(all)
          .as("%s, %s: indexes read", what, mode)
          .filteredOn(n -> n.has("Index Name"))
          .extracting(n -> n.get("Index Name").asString())
          .isNotEmpty()
          .allMatch(allowed::contains);
      JsonNode plan = explained.get("Plan");
      figures.append(
          " | %s %d buffers %.2f ms"
              .formatted(
                  mode.substring(6, 13),
                  plan.get("Shared Hit Blocks").asLong()
                      + plan.get("Shared Read Blocks").asLong(),
                  explained.get("Execution Time").asDouble()));
    }
    System.out.println("PLAN-FIGURES: " + figures); // the PR's evidence
    return figures.toString();
  }

  /**
   * Each gauge statement - both lanes in one (1.4.0) - reads exactly ITS partial indexes over the
   * open rows, EVERY one of them (each lane by its own index, never by a scan of the other's),
   * and no other.
   */
  private static void assertGaugesIndexedOnly(String state) throws Exception {
    Map<String, String> now = Map.of("now", "now()");
    assertIndexedByExactly(
        state + " open-not-parked",
        OutboxGaugeSql.OPEN_NOT_PARKED,
        now,
        List.of(
            "ix_outbox_ordered_claim", "ix_outbox_concurrent_keyed", "ix_outbox_concurrent_unkeyed"));
    assertIndexedByExactly(
        state + " parked", OutboxGaugeSql.PARKED, now, List.of("ix_outbox_parked_lane"));
    assertIndexedByExactly(
        state + " open-since",
        OutboxGaugeSql.OPEN_SINCE,
        now,
        List.of("ix_outbox_open_since_ordered", "ix_outbox_open_since_concurrent"));
    assertIndexedByExactly(
        state + " in-flight", OutboxGaugeSql.IN_FLIGHT, now, List.of("ix_outbox_claimed_until"));
  }

  /** {@link #assertIndexedOnly}, and every one of {@code indexes} is read, under both modes. */
  private static void assertIndexedByExactly(
      String what, String statement, Map<String, String> args, List<String> indexes)
      throws Exception {
    assertIndexedOnly(what, statement, args, indexes);
    for (String mode : PLAN_MODES) {
      assertThat(nodes(explain(statement, mode, args).get("Plan"), new ArrayList<>()))
          .as("%s, %s: indexes read", what, mode)
          .filteredOn(n -> n.has("Index Name"))
          .extracting(n -> n.get("Index Name").asString())
          .containsAll(indexes);
    }
  }

  /** Every partial index over OPEN rows - none holds a relayed row. */
  private static final List<String> OPEN_ROW_INDEXES =
      List.of(
          "ix_outbox_pending",
          "ix_outbox_ordered_claim",
          "ix_outbox_concurrent_keyed",
          "ix_outbox_concurrent_unkeyed",
          "ix_outbox_parked_lane",
          "ix_outbox_open_since_ordered",
          "ix_outbox_open_since_concurrent",
          "ix_outbox_claimed_until");

  /** An idle gauge reads 1-3 buffers; the relayed history is 14,286 heap pages. */
  private static final long IDLE_BUFFER_BOUND = 16;

  /**
   * The gauges over a million relayed rows and nothing open: none reads the relayed history - only
   * partial indexes over open rows, no sequential scan, a handful of buffers.
   *
   * <p>Not the exact per-lane indexes, which the 100k-pending case pins where they hold rows: idle,
   * every open-row index is EMPTY and the planner's pick between two of them is a TIE. Measured
   * (1.8.0): the keyed count costs 0.12..4.14 through {@code ix_outbox_concurrent_keyed} and
   * through {@code ix_outbox_pending} alike - inside the planner's fuzz - and the heap's
   * all-visible fraction after VACUUM, which depends on what snapshots happened to be open, tips it
   * (pg_class.relallvisible = 0 reproduces the pick of {@code ix_outbox_pending} exactly). A gate
   * run on a busy machine read that index once; both are empty, both read nothing relayed.
   */
  @Test
  @Order(0)
  void theGauges_idle_neverReadTheRelayedRows() throws Exception {
    Map<String, String> now = Map.of("now", "now()");
    Map<String, String> gauges =
        Map.of(
            "open-not-parked", OutboxGaugeSql.OPEN_NOT_PARKED,
            "parked", OutboxGaugeSql.PARKED,
            "open-since", OutboxGaugeSql.OPEN_SINCE,
            "in-flight", OutboxGaugeSql.IN_FLIGHT);
    for (Map.Entry<String, String> gauge : gauges.entrySet()) {
      String what = "idle " + gauge.getKey();
      assertIndexedOnly(what, gauge.getValue(), now, OPEN_ROW_INDEXES);
      for (String mode : PLAN_MODES) {
        JsonNode plan = explain(gauge.getValue(), mode, now).get("Plan");
        assertThat(plan.get("Shared Hit Blocks").asLong() + plan.get("Shared Read Blocks").asLong())
            .as("%s, %s: buffers", what, mode)
            .isLessThanOrEqualTo(IDLE_BUFFER_BOUND);
      }
    }
  }

  /** The count of the parked rows by receiver, with two addresses configured (1.14.0). */
  private static final String PARKED_BY_RECEIVER =
      OutboxReceiverGaugeSql.PARKED.replace(":addresses", ":addressA, :addressB");

  private static final Map<String, String> TWO_ADDRESSES =
      Map.of("addressA", "'https://hub'", "addressB", "'topic'");

  /**
   * The count by receiver reads the parked rows themselves - no index holds their text - but finds
   * them through a partial index over the parked rows, under both plan modes: never a relayed one.
   */
  private static void assertParkedByReceiver(String state, long bufferBound) throws Exception {
    List<String> parkedRows = List.of("ix_outbox_parked", "ix_outbox_parked_lane");
    assertIndexedOnly(state + " by receiver", PARKED_BY_RECEIVER, TWO_ADDRESSES, parkedRows);
    for (String mode : PLAN_MODES) {
      JsonNode explained = explain(PARKED_BY_RECEIVER, mode, TWO_ADDRESSES);
      JsonNode plan = explained.get("Plan");
      long buffers =
          plan.get("Shared Hit Blocks").asLong() + plan.get("Shared Read Blocks").asLong();
      System.out.printf(
          "PLAN-FIGURES: parked by receiver | %s | %s | %d buffers %.2f ms%n",
          state, mode, buffers, explained.get("Execution Time").asDouble());
      assertThat(buffers)
          .as("%s by receiver, %s: buffers", state, mode)
          .isLessThanOrEqualTo(bufferBound);
    }
  }

  @Test
  @Order(0)
  void theCountByReceiver_idle_neverReadsTheRelayedRows() throws Exception {
    assertParkedByReceiver("idle", IDLE_BUFFER_BOUND);
  }

  @Test
  @Order(3)
  void theCountByReceiver_with20kParkedRows_readsOnlyThose() throws Exception {
    execute(
        """
        insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
          created_on, attempts, next_attempt_on, parked_on, lane, last_error)
        select 'gauge', 'a', 'e', 'https://hub/' || g, '{}', now(), 5, now(), now(),
          case when g % 2 = 0 then 'CONCURRENT' else 'ORDERED' end,
          case when g % 2 = 0 then 'TerminalOutboxException' else 'BadGateway' end || ': no'
        from generate_series(1, 20000) g""");
    try {
      // a parked row at most, and its index: the relayed history is 14,286 pages
      assertParkedByReceiver("20,000 parked", 1_000);
    } finally {
      execute("delete from outbox where aggregate_type = 'gauge'");
    }
  }

  /**
   * The gauges with a 100,000-row PENDING backlog (one key, its head in flight): still no
   * sequential scan; their cost grows with the open rows only - the figures are printed.
   */
  @Test
  @Order(3)
  void theGauges_withA100kPendingBacklog_readOnlyTheOpenRows() throws Exception {
    // the data of the case before: 100,000 pending rows of one key, its head in flight - plus,
    // for this case only, open rows on BOTH lanes (1.4.0): 50,000 ORDERED pending (half of them
    // lane-less, as written before 1.3.0) and 10,000 parked rows per lane
    execute(
        """
        insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
          created_on, attempts, next_attempt_on, parked_on, lane, ordering_key)
        select 'gauge', 'a', 'e', 'topic', '{}', now(), 0, now() + interval '1 hour', null,
          case when g % 2 = 0 then 'ORDERED' end, null
        from generate_series(1, 50000) g""",
        """
        insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
          created_on, attempts, next_attempt_on, parked_on, lane, ordering_key)
        select 'gauge', 'a', 'e', 'hub:p', '{}', now(), 5, now(), now(),
          case when g % 2 = 0 then 'CONCURRENT' else 'ORDERED' end, null
        from generate_series(1, 20000) g""");
    try {
      assertGaugesIndexedOnly("100k-pending");
      // 1.9.0: the ORDERED claim reads its own index under both plan modes (a literal lane test)
      assertIndexedOnly(
          "ORDERED claim, 50,000 ORDERED rows pending",
          OutboxClaimSql.ORDERED,
          Map.of("now", "now() + interval '2 hours'", "limit", String.valueOf(FULL_BATCH)),
          List.of("ix_outbox_ordered_claim"));
    } finally {
      execute("delete from outbox where aggregate_type = 'gauge'");
    }
  }

  /**
   * The prune's batch delete over a million relayed rows - all of them expired for this
   * statement (cutoff now): the oldest batch is found through {@code ix_outbox_relayed_on} and
   * deleted by primary key, never a sequential scan; the cancelled leg likewise.
   */
  @Test
  @Order(10)
  void thePruneBatch_findsItsRowsByIndex_andDeletesByPrimaryKey() throws Exception {
    Map<String, String> args = Map.of("cutoff", "now()", "limit", "5000");
    assertIndexedOnly(
        "prune relayed batch",
        OutboxPruneSql.RELAYED,
        args,
        List.of("ix_outbox_relayed_on", "outbox_pkey"));
    assertIndexedOnly(
        "prune cancelled batch",
        OutboxPruneSql.CANCELLED,
        args,
        List.of("ix_outbox_cancelled_on", "outbox_pkey"));
  }

  /**
   * The unpark by filter over a million relayed rows: the parked rows of one destination within a
   * range are found through {@code ix_outbox_parked} and updated by primary key - never a
   * sequential scan; the narrower by-reference statement likewise.
   */
  @Test
  @Order(11)
  void theUnparkBatch_findsItsRowsByIndex_andUpdatesByPrimaryKey() throws Exception {
    execute(
        """
        insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
          created_on, attempts, next_attempt_on, parked_on, reference, lane)
        select 't', 'a', 'e', 'hub:' || (g % 3), '{}', now(), 10, now(),
          now() - interval '1 hour', 'sub-' || (g % 7), 'CONCURRENT'
        from generate_series(1, 3000) g""");
    Map<String, String> args =
        Map.of(
            "now", "now()",
            "destination", "'hub:1'",
            "parkedFrom", "now() - interval '2 hours'",
            "parkedTo", "now()",
            "limit", "500",
            "reference", "'sub-3'");
    assertIndexedOnly(
        "unpark batch",
        OutboxUnparkSql.BY_DESTINATION,
        args,
        List.of("ix_outbox_parked", "outbox_pkey"));
    assertIndexedOnly(
        "unpark batch by reference",
        OutboxUnparkSql.BY_REFERENCE,
        args,
        List.of("ix_outbox_parked", "outbox_pkey"));
  }

  // ------------------------------------------------------------ the cross-pod key lock

  /**
   * The cross-pod guard's two extra statements, on the 10,000-key data with one key's head in
   * flight: the RE-CHECK of a full claim's candidates reads the primary key and the two key-side
   * indexes - never a sequential scan - under both plan modes; the KEY LOCKS of a full batch's
   * keys (one statement, 1.6.0) unnest an array and read no table. Their cost per claim is
   * printed.
   */
  @Test
  @Order(7)
  void theCrossPodGuard_readsByIndexOnly_andCostsLittle() throws Exception {
    execute(
        """
        update outbox set claimed_until = now() + interval '2 minutes',
          next_attempt_on = now() + interval '2 minutes'
        where id = (select min(id) from outbox where ordering_key = 'hub:k1'
          and relayed_on is null)""");
    String ids;
    try (Connection c = connect();
        Statement st = c.createStatement();
        ResultSet rs =
            st.executeQuery(
                "select '{' || string_agg(id::text, ',') || '}' from (select min(id) id"
                    + " from outbox where relayed_on is null and lane = 'CONCURRENT'"
                    + " group by ordering_key order by ordering_key limit 8) h")) {
      rs.next();
      ids = rs.getString(1);
    }
    assertIndexedOnly(
        "cross-pod re-check of 8 candidates",
        OutboxClaimSql.RECHECK,
        Map.of("now", "now()", "ids", "'" + ids + "'"),
        List.of("outbox_pkey", "ix_outbox_claimed_until", "ix_outbox_concurrent_keyed"));
    String keys =
        IntStream.range(0, FULL_BATCH)
            .mapToObj(k -> "\"hub:k" + k + "\"")
            .collect(Collectors.joining(",", "{", "}"));
    for (String mode : PLAN_MODES) {
      JsonNode lock =
          explain(
              OutboxClaimSql.KEY_LOCKS,
              mode,
              Map.of(
                  "namespace", String.valueOf(OutboxClaimSql.KEY_LOCK_NAMESPACE),
                  "keys", "'" + keys + "'"));
      JsonNode plan = lock.get("Plan");
      assertThat(nodes(plan, new ArrayList<>()))
          .noneMatch(n -> "outbox".equals(n.path("Relation Name").asString(null)));
      assertThat(plan.get("Actual Rows").asLong()).isEqualTo(FULL_BATCH); // every key, once
      System.out.println(
          "PLAN-FIGURES: key locks of %d keys | %s %d buffers %.3f ms"
              .formatted(
                  FULL_BATCH,
                  mode,
                  plan.get("Shared Hit Blocks").asLong() + plan.get("Shared Read Blocks").asLong(),
                  lock.get("Execution Time").asDouble()));
    }
  }

  /**
   * The two set-based writes of 1.6.0, under both plan modes: the STAMP of a full batch's leases
   * and the one-statement RELAYED booking reach their rows by primary key alone - never a scan,
   * never another index; so do the send heartbeat's renewal and the give-back of a stranded queue
   * (1.9.0), each over a full batch of unnested ids.
   */
  @Test
  @Order(8)
  void theStampAndTheRelayedBooking_writeByPrimaryKeyOnly() throws Exception {
    String ids;
    String oneId;
    String stamps;
    try (Connection c = connect();
        Statement st = c.createStatement();
        ResultSet rs =
            st.executeQuery(
                "select '{' || string_agg(id::text, ',') || '}', min(id),"
                    + " '{' || string_agg('\"2100-01-01T00:00:00.000000Z\"', ',') || '}'"
                    + " from (select min(id) id"
                    + " from outbox where relayed_on is null and lane = 'CONCURRENT'"
                    + " group by ordering_key order by ordering_key limit "
                    + FULL_BATCH
                    + ") h")) {
      rs.next();
      ids = rs.getString(1);
      oneId = rs.getString(2);
      stamps = rs.getString(3);
    }
    execute(
        "update outbox set claimed_until = timestamptz '2100-01-01 00:00:00+00' where id = "
            + oneId);
    assertIndexedOnly(
        "stamp of a full batch",
        OutboxClaimSql.STAMP,
        Map.of("stamp", "now() + interval '15 seconds'", "ids", "'" + ids + "'"),
        List.of("outbox_pkey"));
    assertIndexedOnly(
        "relayed booking",
        OutboxClaimSql.BOOK_RELAYED,
        Map.of(
            "id", oneId,
            "stamp", "timestamptz '2100-01-01 00:00:00+00'",
            "relayedOn", "now()"),
        List.of("outbox_pkey"));
    // 1.9.0: the send heartbeat and the give-back - a full batch of rows, by primary key alone
    assertIndexedOnly(
        "send heartbeat of a full batch",
        OutboxClaimSql.RENEW_SENDING,
        Map.of(
            "ids", "'" + ids + "'",
            "stamps", "'" + stamps + "'",
            "renewed", "'" + stamps + "'",
            "since", "'" + stamps + "'"),
        List.of("outbox_pkey"));
    assertIndexedOnly(
        "give-back of a full batch",
        OutboxClaimSql.RELEASE,
        Map.of("ids", "'" + ids + "'", "stamps", "'" + stamps + "'", "now", "now()"),
        List.of("outbox_pkey"));
  }

  // ------------------------------------------------------------ stale statistics (1.9.0, F-9)

  /** Runs SQL WITHOUT the analyse {@link #execute} ends with: the statistics stay as they were. */
  private static void executeWithoutAnalyze(String... sql) throws SQLException {
    try (Connection c = connect();
        Statement st = c.createStatement()) {
      for (String s : sql) {
        st.execute(s);
      }
    }
  }

  /** The production backlog: 10,000 keys of ten CONCURRENT rows, ORDERED rows, parked rows. */
  private static final String[] BACKLOG = {
    """
    insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
      created_on, attempts, next_attempt_on, lane, ordering_key)
    select 'stale', 'a', 'e', 'hub:k' || (g % 10000), '{}', now(), 0,
      now() - interval '1 second', 'CONCURRENT', 'hub:k' || (g % 10000)
    from generate_series(1, 100000) g""",
    """
    insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
      created_on, attempts, next_attempt_on, lane, ordering_key)
    select 'stale', 'a', 'e', 'topic', '{}', now(), 0, now() - interval '1 second',
      case when g % 2 = 0 then 'ORDERED' end, null
    from generate_series(1, 20000) g""",
    """
    insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
      created_on, attempts, next_attempt_on, lane, ordering_key)
    select 'stale', 'a', 'e', 'free', '{}', now(), 0, now() - interval '1 second',
      'CONCURRENT', null
    from generate_series(1, 5000) g""",
    """
    insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,
      created_on, attempts, next_attempt_on, parked_on, lane, ordering_key)
    select 'stale', 'a', 'e', 'hub:p', '{}', now(), 5, now(), now(),
      case when g % 2 = 0 then 'CONCURRENT' else 'ORDERED' end, null
    from generate_series(1, 2000) g"""
  };

  /** An id with half of the open CONCURRENT rows without a key above it. */
  private static String unkeyedInTheMiddle() throws SQLException {
    try (Connection c = connect();
        Statement st = c.createStatement();
        ResultSet rs =
            st.executeQuery(
                "select (min(id) + max(id)) / 2 from outbox where relayed_on is null"
                    + " and lane = 'CONCURRENT' and ordering_key is null and parked_on is null")) {
      rs.next();
      return rs.getString(1);
    }
  }

  /**
   * Every statement the relay and the gauges run, on the statistics as they are: the claims take
   * a full batch the bounded way (the key range an index condition, the primary key only for the
   * rows claimed), the gauges read their own indexes, the writes reach their rows by primary key.
   */
  private static void assertEveryStatementBounded(String state) throws Exception {
    assertThat(
            claimedUnderBothModes(
                mode -> explainClaim(mode, "", FULL_BATCH), FULL_BATCH, FULL_BATCH_BUFFER_BOUND))
        .as(state + ": first pass")
        .containsOnly((long) FULL_BATCH);
    assertThat(
            claimedUnderBothModes(
                mode -> explainClaim(mode, "hub:k5000", FULL_BATCH),
                FULL_BATCH,
                FULL_BATCH_BUFFER_BOUND))
        .as(state + ": first pass from a cursor")
        .containsOnly((long) FULL_BATCH);
    assertThat(
            claimedUnderBothModes(
                mode -> explainWrap(mode, "hub:k5", FULL_BATCH),
                FULL_BATCH,
                FULL_BATCH_BUFFER_BOUND))
        .as(state + ": wrap pass")
        .containsOnly((long) FULL_BATCH);
    assertThat(headKeysUnderBothModes("hub:k5000", FULL_BATCH, FULL_BATCH_BUFFER_BOUND))
        .as(state + ": a short first pass's head keys")
        .containsOnly((long) FULL_BATCH);
    // the claim of a pod that leaves rows (1.13.0): the keyed part alone, and the rows without a
    // key as a range of their own index, from any id on
    assertThat(
            claimedUnderBothModes(
                mode ->
                    explain(
                        OutboxSkippingClaimSql.KEYED,
                        mode,
                        Map.of(
                            "now", "now()",
                            "after", "'hub:k5000'",
                            "limit", String.valueOf(FULL_BATCH))),
                FULL_BATCH,
                FULL_BATCH_BUFFER_BOUND))
        .as(state + ": leaving rows, the keyed part")
        .containsOnly((long) FULL_BATCH);
    Map<String, String> unkeyed =
        Map.of(
            "now", "now()",
            "above", unkeyedInTheMiddle(),
            "upTo", "9223372036854775807",
            "limit", String.valueOf(FULL_BATCH));
    assertIndexedOnly(
        state + " leaving rows, no key",
        OutboxSkippingClaimSql.UNKEYED,
        unkeyed,
        List.of("ix_outbox_concurrent_unkeyed"));
    for (String mode : PLAN_MODES) {
      JsonNode plan = explain(OutboxSkippingClaimSql.UNKEYED, mode, unkeyed).get("Plan");
      assertThat(plan.get("Actual Rows").asLong()).isEqualTo(FULL_BATCH);
      assertThat(plan.get("Shared Hit Blocks").asLong() + plan.get("Shared Read Blocks").asLong())
          .as("%s leaving rows, no key, %s: buffers", state, mode)
          .isLessThanOrEqualTo(FULL_BATCH_BUFFER_BOUND);
    }
    // the ORDERED claim: its own index under both plan modes (its lane test a literal, 1.9.0)
    assertIndexedOnly(
        state + " ORDERED claim",
        OutboxClaimSql.ORDERED,
        Map.of("now", "now()", "limit", String.valueOf(FULL_BATCH)),
        List.of("ix_outbox_ordered_claim"));
    // the gauges read open rows only - which open-row index is a planner's tie on these estimates
    Map<String, String> now = Map.of("now", "now()");
    List<String> openRows = new ArrayList<>(OPEN_ROW_INDEXES);
    openRows.add("ix_outbox_parked"); // parked rows only, too
    assertIndexedOnly(state + " open-not-parked", OutboxGaugeSql.OPEN_NOT_PARKED, now, openRows);
    assertIndexedOnly(state + " parked", OutboxGaugeSql.PARKED, now, openRows);
    assertIndexedOnly(state + " open-since", OutboxGaugeSql.OPEN_SINCE, now, openRows);
    assertIndexedOnly(state + " in-flight", OutboxGaugeSql.IN_FLIGHT, now, openRows);
    assertIndexedOnly(state + " by receiver", PARKED_BY_RECEIVER, TWO_ADDRESSES, openRows);
    // the cross-pod re-check, the bookkeeping by primary key, the bulk operations
    String heads;
    String stamps;
    try (Connection c = connect();
        Statement st = c.createStatement();
        ResultSet rs =
            st.executeQuery(
                "select '{' || string_agg(id::text, ',') || '}',"
                    + " '{' || string_agg('\"2100-01-01T00:00:00.000000Z\"', ',') || '}'"
                    + " from (select min(id) id from outbox where relayed_on is null"
                    + " and lane = 'CONCURRENT' and ordering_key is not null"
                    + " group by ordering_key order by ordering_key limit "
                    + FULL_BATCH
                    + ") h")) {
      rs.next();
      heads = rs.getString(1);
      stamps = rs.getString(2);
    }
    assertIndexedOnly(
        state + " cross-pod re-check",
        OutboxClaimSql.RECHECK,
        Map.of("now", "now()", "ids", "'" + heads + "'"),
        List.of("outbox_pkey", "ix_outbox_claimed_until", "ix_outbox_concurrent_keyed"));
    for (String mode : PLAN_MODES) { // a probe per candidate, by index: linear in the candidates
      JsonNode plan =
          explain(OutboxClaimSql.RECHECK, mode, Map.of("now", "now()", "ids", "'" + heads + "'"))
              .get("Plan");
      assertThat(plan.get("Shared Hit Blocks").asLong() + plan.get("Shared Read Blocks").asLong())
          .as("%s cross-pod re-check, %s: buffers", state, mode)
          .isLessThanOrEqualTo(FULL_BATCH_BUFFER_BOUND);
    }
    // a key's run (1.12.0): the rows behind each head over the keyed index from the head on -
    // never a key's whole backlog - and their lock, by primary key
    Map<String, String> tails = Map.of("heads", "'" + heads + "'", "limit", "7");
    assertIndexedOnly(
        state + " key runs behind the heads",
        OutboxClaimSql.TAIL,
        tails,
        List.of("outbox_pkey", "ix_outbox_concurrent_keyed"));
    for (String mode : PLAN_MODES) {
      JsonNode plan = explain(OutboxClaimSql.TAIL, mode, tails).get("Plan");
      assertThat(plan.get("Actual Rows").asLong())
          .as("%s key runs, %s: at most seven rows behind each of the %d heads", state, mode,
              FULL_BATCH)
          .isPositive()
          .isLessThanOrEqualTo(7L * FULL_BATCH);
      assertThat(plan.get("Shared Hit Blocks").asLong() + plan.get("Shared Read Blocks").asLong())
          .as("%s key runs, %s: buffers", state, mode)
          .isLessThanOrEqualTo(FULL_BATCH_BUFFER_BOUND);
    }
    Map<String, String> tailIds = Map.of("now", "now()", "ids", "'" + heads + "'");
    assertIndexedOnly(
        state + " key runs' lock", OutboxClaimSql.TAIL_LOCK, tailIds, List.of("outbox_pkey"));
    for (String mode : PLAN_MODES) {
      JsonNode plan = explain(OutboxClaimSql.TAIL_LOCK, mode, tailIds).get("Plan");
      assertThat(plan.get("Shared Hit Blocks").asLong() + plan.get("Shared Read Blocks").asLong())
          .as("%s key runs' lock, %s: buffers", state, mode)
          .isLessThanOrEqualTo(FULL_BATCH_BUFFER_BOUND);
    }
    printNodes(state + " key runs behind the heads", OutboxClaimSql.TAIL, tails);
    printNodes(state + " key runs' lock", OutboxClaimSql.TAIL_LOCK, tailIds);
    assertIndexedOnly(
        state + " stamp",
        OutboxClaimSql.STAMP,
        Map.of("stamp", "now() + interval '15 seconds'", "ids", "'" + heads + "'"),
        List.of("outbox_pkey"));
    assertIndexedOnly(
        state + " send heartbeat",
        OutboxClaimSql.RENEW_SENDING,
        Map.of(
            "ids", "'" + heads + "'",
            "stamps", "'" + stamps + "'",
            "renewed", "'" + stamps + "'",
            "since", "'" + stamps + "'"),
        List.of("outbox_pkey"));
    assertIndexedOnly(
        state + " give-back",
        OutboxClaimSql.RELEASE,
        Map.of("ids", "'" + heads + "'", "stamps", "'" + stamps + "'", "now", "now()"),
        List.of("outbox_pkey"));
    assertIndexedOnly(
        state + " prune relayed batch",
        OutboxPruneSql.RELAYED,
        Map.of("cutoff", "now()", "limit", "5000"),
        List.of("ix_outbox_relayed_on", "outbox_pkey"));
    assertIndexedOnly(
        state + " unpark batch",
        OutboxUnparkSql.BY_DESTINATION,
        Map.of(
            "now", "now()",
            "destination", "'hub:p'",
            "parkedFrom", "now() - interval '2 hours'",
            "parkedTo", "now()",
            "limit", "500"),
        List.of("ix_outbox_parked", "ix_outbox_parked_lane", "outbox_pkey")); // parked only
  }

  /**
   * F-9 (G3), the PRODUCTION shape: the statistics were taken while the open set was empty - an
   * outbox's normal state - and then a backlog of 122,000 rows piled up (an outage). The planner
   * believes the open set is one row. Up to 1.8.0 the first-pass claim then walked {@code
   * ix_outbox_pending} and sorted the whole backlog for every key: about 36 s for one claim, a pod
   * starved to 8 of 100,000 rows. Since changeset 008 the claim states "open" as one expression
   * that only its own indexes carry. Autovacuum is off for the case, so it cannot re-analyse.
   */
  @Test
  @Order(20)
  void everyStatement_staysBounded_onStatisticsTakenWhileTheOpenSetWasEmpty() throws Exception {
    execute(
        "delete from outbox where relayed_on is null",
        "alter table outbox set (autovacuum_enabled = false)"); // then analysed: nothing open
    executeWithoutAnalyze(BACKLOG);
    try {
      assertEveryStatementBounded("analysed empty, then a backlog");
    } finally {
      execute(
          "delete from outbox where aggregate_type = 'stale'",
          "alter table outbox reset (autovacuum_enabled)");
    }
  }

  /**
   * F-9 (G3), a table NEVER analysed (a new deployment, or a restore) that takes a backlog before
   * autovacuum's first analyse: no column statistics at all, the table's size unknown. Up to 1.8.0
   * the first-pass claim walked the relay-lag gauge's index ({@code
   * ix_outbox_open_since_concurrent}) and sorted the backlog for every key: 42 s for one claim.
   */
  @Test
  @Order(21)
  void everyStatement_staysBounded_onATableNeverAnalysed() throws Exception {
    executeWithoutAnalyze(
        "alter table outbox set (autovacuum_enabled = false)",
        "delete from outbox where relayed_on is null");
    executeWithoutAnalyze(BACKLOG);
    executeWithoutAnalyze( // what a table created empty and never analysed carries
        """
        delete from pg_statistic where starelid in (select 'outbox'::regclass union all
          select indexrelid from pg_index where indrelid = 'outbox'::regclass)""",
        "update pg_class set reltuples = -1, relpages = 0, relallvisible = 0"
            + " where oid = 'outbox'::regclass",
        """
        update pg_class set reltuples = 0, relpages = 1
        where oid in (select indexrelid from pg_index where indrelid = 'outbox'::regclass)""");
    try {
      assertEveryStatementBounded("never analysed");
    } finally {
      execute(
          "delete from outbox where aggregate_type = 'stale'",
          "alter table outbox reset (autovacuum_enabled)");
    }
  }
}
