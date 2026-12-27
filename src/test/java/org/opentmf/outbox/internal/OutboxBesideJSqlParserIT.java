package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.awaitility.Awaitility.await;

import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.opentmf.outbox.OutboxAppend;
import org.opentmf.outbox.OutboxMaintenanceService;
import org.opentmf.outbox.OutboxPriority;
import org.opentmf.outbox.OutboxTestApplication;
import org.opentmf.outbox.OutboxWriter;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.jpa.repository.query.DeclaredQuery;
import org.springframework.data.jpa.repository.query.QueryEnhancerFactories;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * An application that has JSqlParser on its class path starts and relays, whatever the parser makes
 * of the library's queries. Run by failsafe executions of its own, which add the parser: 5.4, and
 * 5.3 under a Turkish default locale, where it cannot read two of the library's oldest queries.
 */
@Testcontainers
class OutboxBesideJSqlParserIT {

  @Container
  static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.1-alpine3.22");

  private static final Locale BEFORE = Locale.getDefault();

  @BeforeAll
  static void theLocale() {
    Locale.setDefault(Locale.forLanguageTag(System.getProperty("it.locale", "en-US")));
  }

  @AfterAll
  static void theLocaleBefore() {
    Locale.setDefault(BEFORE);
  }

  @Test
  void theApplicationStarts_andRelaysARowOfAClass() throws Exception {
    assertThat(
            Class.forName("net.sf.jsqlparser.parser.JSqlParser")
                .getProtectionDomain()
                .getCodeSource()
                .getLocation()
                .getPath())
        .as("the parser this execution adds")
        .endsWith("jsqlparser-" + System.getProperty("it.jsqlparser.version") + ".jar");
    AtomicInteger received = new AtomicInteger();
    HttpServer receiver = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    receiver.createContext(
        "/",
        exchange -> {
          exchange.getRequestBody().readAllBytes();
          received.incrementAndGet();
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });
    receiver.start();
    try (ConfigurableApplicationContext context = start()) {
      String address = "http://127.0.0.1:" + receiver.getAddress().getPort() + "/hub";
      OutboxWriter writer = context.getBean(OutboxWriter.class);
      context
          .getBean(TransactionTemplate.class)
          .executeWithoutResult(
              status ->
                  writer.append(
                      OutboxAppend.of("order", "1", "e.v1", address, Map.of("a", 1))
                          .withPriority(OutboxPriority.HIGH)));

      await()
          .atMost(Duration.ofSeconds(30))
          .untilAsserted(
              () ->
                  assertThat(
                          context
                              .getBean(MeterRegistry.class)
                              .get(OutboxMetrics.PRIORITY_RELAYED)
                              .tag(OutboxMetrics.TAG_PRIORITY, "high")
                              .counter()
                              .count())
                      .isEqualTo(1));
      assertThat(received).hasValue(1);

      context.getBean(OutboxMetrics.class).refresh(); // every gauge's statement
      assertThat(
              context
                  .getBean(MeterRegistry.class)
                  .get(OutboxNameMetrics.PRIORITY_DUE)
                  .tag(OutboxNameMetrics.TAG_NAME, "orders")
                  .tag(OutboxMetrics.TAG_PRIORITY, "high")
                  .gauge()
                  .value())
          .isZero();
      context.getBean(OutboxMaintenanceService.class).pruneExpired();
    } finally {
      receiver.stop(0);
    }
  }

  /**
   * What Spring Data itself does with a native query where the library's exclusion is not in the
   * context: its enhancer parses with complex parsing allowed, then reads the aliases and the
   * projection. Not under a Turkish locale with 5.3: it refuses {@code returning} there.
   */
  @Test
  void springDatasOwnEnhancer_readsEveryNativeQuery() {
    Locale started = Locale.getDefault();
    try {
      List<String> locales =
          System.getProperty("it.jsqlparser.version").startsWith("5.3")
              ? List.of("en-US")
              : List.of("en-US", "tr-TR");
      for (String locale : locales) {
        Locale.setDefault(Locale.forLanguageTag(locale));
        OutboxNativeQueriesTests.nativeQueries()
            .forEach(
                (name, sql) ->
                    assertThatCode(
                            () ->
                                QueryEnhancerFactories.jsqlparser()
                                    .create(DeclaredQuery.nativeQuery(sql))
                                    .detectAlias())
                        .as("%s: %s", locale, name)
                        .doesNotThrowAnyException());
      }
    } finally {
      Locale.setDefault(started);
    }
  }

  private static ConfigurableApplicationContext start() {
    return new SpringApplicationBuilder(OutboxTestApplication.class)
        .web(WebApplicationType.NONE)
        .properties(
            "spring.application.name=outbox-beside-jsqlparser-it",
            "spring.main.banner-mode=off",
            "spring.datasource.url=" + postgres.getJdbcUrl(),
            "spring.datasource.username=" + postgres.getUsername(),
            "spring.datasource.password=" + postgres.getPassword(),
            "spring.liquibase.change-log=classpath:db/test-changelog-names.xml",
            "spring.jpa.hibernate.ddl-auto=validate",
            "opentmf.outbox.priority.enabled=true",
            "opentmf.outbox.names.orders[0]=order",
            "opentmf.outbox.sweep-interval=1s")
        .initializers(
            context ->
                context
                    .getBeanFactory()
                    .registerSingleton("testRegistry", new SimpleMeterRegistry()))
        .run();
  }
}
