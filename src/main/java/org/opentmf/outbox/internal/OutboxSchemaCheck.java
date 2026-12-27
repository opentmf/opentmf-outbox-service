package org.opentmf.outbox.internal;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;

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
 * of the application would make. The indexes of an opt-in are not its business: a feature whose
 * index is missing waits for it ({@link OutboxOptInIndexes}).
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

  private OutboxSchemaCheck() {}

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
