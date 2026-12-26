package org.opentmf.outbox.internal;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.sql.DataSource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;

/**
 * The start-time check that the library's column changesets have been applied (1.12.0: changeset
 * {@value #CHANGESET}; 1.13.0: {@value #PRIORITY_CHANGESET} too): one {@code select <column> from
 * outbox limit 0} per changeset, before the JPA EntityManagerFactory starts and after the
 * application's database initialisation - Liquibase, which applies the included changelog's
 * missing changesets at that very start.
 *
 * <p>A consumer that includes {@code db/changelog/opentmf-outbox.sql} by reference never meets it.
 * A deployment that runs the library's changelog OUT OF BAND and starts the new version on the old
 * schema does: every read of the table and every booking would fail - the columns are mapped - so
 * the start is refused with ONE error naming every missing changeset and its statement, instead
 * of a relay that fails every pass. Any other failure of a probe (no table, another schema set-up,
 * a database that does not answer) is only logged: the probe never refuses a start that the rest
 * of the application would make.
 */
@Slf4j
final class OutboxSchemaCheck {

  /** The changeset of {@code key_token}. */
  static final String CHANGESET = "009-outbox-key-token";

  /** That changeset's statement - what a deployment that runs the changelog out of band applies. */
  static final String STATEMENT = "alter table outbox add column if not exists key_token uuid;";

  /** The changeset of {@code priority} (1.13.0). */
  static final String PRIORITY_CHANGESET = "011-outbox-priority";

  /** That changeset's statement. */
  static final String PRIORITY_STATEMENT =
      "alter table outbox add column if not exists priority varchar(16);";

  /** PostgreSQL's SQLSTATE for {@code undefined_column}. */
  private static final String UNDEFINED_COLUMN = "42703";

  /**
   * A column a changeset adds: its probe - a fixed statement that reads no row - with the
   * changeset and its statement.
   */
  private record Probe(String column, String sql, String changeset, String statement) {}

  private static final List<Probe> PROBES =
      List.of(
          new Probe("key_token", "select key_token from outbox limit 0", CHANGESET, STATEMENT),
          new Probe(
              "priority",
              "select priority from outbox limit 0",
              PRIORITY_CHANGESET,
              PRIORITY_STATEMENT));

  /** The opt-in changelog of the priority classes' indexes (1.13.0). */
  static final String PRIORITY_CHANGELOG = "db/changelog/opentmf-outbox-priority.sql";

  /** What every index of the priority classes says of its rows. */
  private static final String LANE = "lane = 'CONCURRENT'";

  /**
   * An index as the changelog builds it, none of them unique: its columns in order - {@code
   * (expression)} for one that is no plain column - the first {@code keys} of them the key, and
   * what its condition says. Of the condition only these parts are looked for, whatever the case,
   * the white space and the parentheses: how PostgreSQL renders the rest may differ between its
   * versions. The argument order of the coalesce is one of them: the planner proves the condition
   * from the claim's text, and does not from another order.
   */
  private record Shape(String columns, int keys, List<String> where) {

    boolean fits(Index found) {
      String condition = folded(found.condition());
      return columns.equals(found.columns())
          && keys == found.keys()
          && !found.unique()
          && where.stream()
              // the lane's column is rendered with a cast: its value tells
              .map(part -> part.equals(LANE) ? "= 'CONCURRENT'" : part)
              .allMatch(part -> condition.contains(folded(part)));
    }

    private static String folded(String text) {
      return text == null ? "" : text.toLowerCase(Locale.ROOT).replaceAll("[\\s()]", "");
    }
  }

  /** The indexes the claim and the gauges by priority class read: that changelog's four. */
  private static final Map<String, Shape> PRIORITY_SHAPES = priorityShapes();

  static final Set<String> PRIORITY_INDEXES = PRIORITY_SHAPES.keySet();

  /** The table's indexes; the whole definition is for the reader of a line, never compared. */
  private static final String PRIORITY_INDEX_QUERY =
      """
      select c.relname, i.indisvalid,
             (select string_agg(coalesce(a.attname, '(expression)'), ', ' order by k.pos)
                from unnest(i.indkey) with ordinality as k(attnum, pos)
                left join pg_attribute a
                  on a.attrelid = i.indrelid and a.attnum = k.attnum and k.attnum <> 0),
             i.indnkeyatts, i.indisunique, pg_get_expr(i.indpred, i.indrelid),
             pg_get_indexdef(i.indexrelid)
        from pg_index i join pg_class c on c.oid = i.indexrelid
       where i.indrelid = cast('outbox' as regclass)
      """;

  /** An index of the outbox table. */
  private record Index(
      boolean valid,
      String columns,
      int keys,
      boolean unique,
      String condition,
      String definition) {}

  private OutboxSchemaCheck() {}

  private static Map<String, Shape> priorityShapes() {
    Map<String, Shape> shapes = new LinkedHashMap<>();
    shapes.put(
        "ix_outbox_priority_keyed",
        new Shape(
            "(expression), ordering_key, id, priority",
            3,
            List.of(
                LANE,
                "ordering_key is not null",
                "coalesce(parked_on, cancelled_on, relayed_on) is null")));
    shapes.put(
        "ix_outbox_priority_unkeyed",
        new Shape(
            "(expression), id, priority",
            2,
            List.of(
                LANE,
                "ordering_key is null",
                "coalesce(parked_on, cancelled_on, relayed_on) is null")));
    shapes.put(
        "ix_outbox_priority_since",
        new Shape(
            "(expression), (expression)",
            2,
            List.of(LANE, "coalesce(cancelled_on, parked_on, relayed_on) is null")));
    shapes.put(
        "ix_outbox_priority_parked",
        new Shape(
            "priority",
            1,
            List.of(
                LANE, "parked_on is not null", "relayed_on is null", "cancelled_on is null")));
    return Collections.unmodifiableMap(shapes);
  }

  /**
   * {@link #check(DataSource)}, and with the priority classes switched on ({@code
   * opentmf.outbox.priority.enabled=true}) the check that their four indexes are there and valid:
   * without them every claim by class would read the whole backlog, so the start is refused with
   * one error naming each index that is missing or INVALID (a concurrent build that failed) and
   * the changelog that builds them. With the switch off nothing of this runs: a service that does
   * not use the classes never needs the indexes.
   *
   * <p>An index of the right name and of another shape - built by hand, mistyped - does not refuse
   * the start: no order and no row depends on it, only the claim's cost. One warning names it.
   */
  static OutboxSchemaCheck check(DataSource dataSource, boolean priorityClasses) {
    OutboxSchemaCheck checked = check(dataSource);
    if (!priorityClasses) {
      return checked;
    }
    Map<String, Index> found = new HashMap<>();
    RowCallbackHandler eachIndex =
        row ->
            found.put(
                row.getString(1),
                new Index(
                    row.getBoolean(2),
                    row.getString(3),
                    row.getInt(4),
                    row.getBoolean(5),
                    row.getString(6),
                    row.getString(7)));
    try {
      new JdbcTemplate(dataSource).query(PRIORITY_INDEX_QUERY, eachIndex);
    } catch (DataAccessException ex) {
      log.warn(
          "Outbox priority index check not run - the probe failed; the start goes on", ex);
      return checked;
    }
    List<String> missing =
        PRIORITY_INDEXES.stream().filter(index -> !found.containsKey(index)).toList();
    List<String> invalid =
        PRIORITY_INDEXES.stream()
            .filter(index -> found.containsKey(index) && !found.get(index).valid())
            .toList();
    if (!missing.isEmpty() || !invalid.isEmpty()) {
      throw new IllegalStateException(
          ("opentmf.outbox.priority.enabled is true, and the outbox table lacks the indexes the"
                  + " claim by priority class reads - missing: %s, invalid: %s. Include %s in the"
                  + " application's Liquibase changelog, after db/changelog/opentmf-outbox.sql (it"
                  + " builds them CONCURRENTLY; an invalid index is one whose build failed - the"
                  + " changeset drops and builds it again), or switch the classes off.")
              .formatted(missing, invalid, PRIORITY_CHANGELOG));
    }
    PRIORITY_SHAPES.forEach((index, shape) -> warnOfAnotherShape(index, shape, found.get(index)));
    return checked;
  }

  private static void warnOfAnotherShape(String name, Shape shape, Index found) {
    if (!shape.fits(found)) {
      log.warn(
          "Outbox index {} differs from the library's, and the claim by priority class may read the"
              + " whole backlog. Found: {}. {} builds: columns {} (the first {} are the key), not"
              + " unique, only the rows where {}. Drop it and build it with the changelog's"
              + " statement.",
          name,
          found.definition(),
          PRIORITY_CHANGELOG,
          shape.columns(),
          shape.keys(),
          String.join(" and ", shape.where()));
    }
  }

  /**
   * Checks the outbox table behind {@code dataSource}; refuses the start if a column changeset is
   * missing - naming the first, and after it every other one that is missing as well.
   */
  static OutboxSchemaCheck check(DataSource dataSource) {
    JdbcTemplate jdbc = new JdbcTemplate(dataSource);
    List<Probe> missing = new ArrayList<>();
    DataAccessException first = null;
    for (Probe probe : PROBES) {
      try {
        jdbc.execute(probe.sql());
      } catch (DataAccessException ex) {
        if (!undefinedColumn(ex)) {
          log.warn(
              "Outbox schema check not run - the probe of changeset {} failed for another reason;"
                  + " the start goes on",
              probe.changeset(),
              ex);
          return new OutboxSchemaCheck();
        }
        missing.add(probe);
        first = first == null ? ex : first;
      }
    }
    if (!missing.isEmpty()) {
      throw new IllegalStateException(refusal(missing), first);
    }
    return new OutboxSchemaCheck();
  }

  private static String refusal(List<Probe> missing) {
    Probe head = missing.get(0);
    StringBuilder text =
        new StringBuilder(
            ("The outbox table has no column %s: the opentmf-outbox changeset %s has not"
                    + " been applied. Include db/changelog/opentmf-outbox.sql by reference in the"
                    + " application's Liquibase changelog (it applies the changeset at start), or,"
                    + " where the changelog runs out of band, apply it before this version starts:"
                    + " %s")
                .formatted(head.column(), head.changeset(), head.statement()));
    for (Probe other : missing.subList(1, missing.size())) {
      text.append(
          " Missing as well: column %s, changeset %s: %s"
              .formatted(other.column(), other.changeset(), other.statement()));
    }
    return text.toString();
  }

  private static boolean undefinedColumn(DataAccessException ex) {
    return ex.getMostSpecificCause() instanceof SQLException sql
        && UNDEFINED_COLUMN.equals(sql.getSQLState());
  }
}
