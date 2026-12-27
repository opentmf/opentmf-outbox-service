package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import liquibase.command.CommandScope;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The claim by priority class walks the keys in BYTE order, the cursor's order in Java, on a
 * database whose own locale sorts them otherwise: the walk takes the collation of the column.
 */
@Testcontainers
class OutboxPriorityKeyOrderIT {

  @Container
  static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.1-alpine3.22");

  @Test
  void theWalk_goesInByteOrder_onADatabaseThatSortsByLanguage() throws Exception {
    source(postgres.getJdbcUrl())
        .getJdbcTemplate()
        .execute(
            "create database lingual template template0 locale_provider icu icu_locale 'en-US'");
    String url = postgres.getJdbcUrl().replaceAll("/[^/?]+(\\?|$)", "/lingual$1");
    for (String changelog :
        List.of("db/changelog/opentmf-outbox.sql", "db/changelog/opentmf-outbox-priority.sql")) {
      new CommandScope("update")
          .addArgumentValue("url", url)
          .addArgumentValue("username", postgres.getUsername())
          .addArgumentValue("password", postgres.getPassword())
          .addArgumentValue("changelogFile", changelog)
          .execute();
    }
    NamedParameterJdbcTemplate jdbc = source(url);
    assertThat(jdbc.getJdbcTemplate().queryForObject("select 'a' < 'B'", Boolean.class))
        .as("the database's own order is not the byte order")
        .isTrue();
    for (String key : List.of("a", "é", "B", "_", "Z")) {
      jdbc.update(
          "insert into outbox (aggregate_type, aggregate_id, event_type, destination, payload,"
              + " created_on, attempts, next_attempt_on, lane, ordering_key, priority) values"
              + " ('t', 'a', 'e', 'd', '{}', now(), 0, now(), 'CONCURRENT', :key, 'HIGH')",
          Map.of("key", key));
    }

    List<String> walked = new ArrayList<>();
    String cursor = "";
    for (int claim = 0; claim < 6; claim++) { // one row a claim, no lease: only the walk moves
      cursor =
          jdbc.queryForObject(
              OutboxPriorityClaimSql.CLAIM,
              Map.of(
                  "now", OffsetDateTime.now(),
                  "limit", 1,
                  "skipping", false,
                  "afterKeys", OutboxRelayWorker.keysLiteral(List.of(cursor, "", "")),
                  "afterIds", "{0,0,0}",
                  "reserved", "{0,0,0}"),
              (row, number) -> row.getString(OutboxPriorityClaimSql.KEY_HIGH));
      walked.add(cursor);
    }

    assertThat(walked).containsExactly("B", "Z", "_", "a", "é", "B");
    assertThat(walked.subList(0, 5)).isSortedAccordingTo(OutboxPriorityTurns::compare);
  }

  private static NamedParameterJdbcTemplate source(String url) {
    return new NamedParameterJdbcTemplate(
        new DriverManagerDataSource(url, postgres.getUsername(), postgres.getPassword()));
  }
}
