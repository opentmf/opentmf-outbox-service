package org.opentmf.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * A record too large for Kafka can never fit, whoever refuses it - the producer, against its own
 * {@code max.request.size}, or the broker, against the topic's {@code max.message.bytes}. On a
 * real broker: the row is parked at its FIRST attempt, its stored error names the record's size
 * and the producer's limit, and the row behind it is relayed. Up to 1.12.0 it was retried through
 * its whole budget (ten attempts, about half an hour with the defaults) and parked with an error
 * that named neither.
 */
@Testcontainers
@SpringBootTest(
    properties = {
      "spring.application.name=outbox-record-too-large-it",
      "spring.datasource.url=jdbc:tc:postgresql:18.1-alpine3.22:///recordtoolarge",
      "spring.datasource.driver-class-name=org.testcontainers.jdbc.ContainerDatabaseDriver",
      "spring.liquibase.change-log=classpath:db/test-changelog.xml",
      "spring.jpa.hibernate.ddl-auto=validate",
      "spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer",
      "spring.kafka.producer.value-serializer=org.apache.kafka.common.serialization.StringSerializer",
      "spring.kafka.producer.properties[max.request.size]="
          + KafkaRecordTooLargeIT.PRODUCER_LIMIT,
      "spring.kafka.producer.properties[linger.ms]=0",
      "opentmf.outbox.backoff-base=1s",
      "opentmf.outbox.sweep-interval=1s"
    })
@DirtiesContext
class KafkaRecordTooLargeIT {

  /** The producer's {@code max.request.size} here. */
  static final int PRODUCER_LIMIT = 100_000;

  /** The {@code max.message.bytes} of the topic whose BROKER refuses. */
  static final int TOPIC_LIMIT = 20_000;

  static final String ROW =
      "select attempts, parked_on, relayed_on, last_error from outbox where id = ?";

  @Container static KafkaContainer kafka = new KafkaContainer("apache/kafka-native:3.8.1");

  @DynamicPropertySource
  static void kafkaProps(DynamicPropertyRegistry registry) {
    registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
  }

  @Autowired private OutboxWriter writer;
  @Autowired private PlatformTransactionManager txManager;
  @Autowired private JdbcTemplate jdbc;

  private long append(String aggregate, String topic, int textLength) {
    return new TransactionTemplate(txManager)
        .execute(
            s ->
                writer.append(
                    "thing",
                    aggregate,
                    "thing.created.v1",
                    topic,
                    Map.of("text", "x".repeat(textLength))))
        .getId();
  }

  private Map<String, Object> row(long id) {
    return jdbc.queryForMap(ROW, id);
  }

  private int valueBytes(long id) {
    return jdbc.queryForObject("select payload from outbox where id = ?", String.class, id)
        .getBytes(StandardCharsets.UTF_8)
        .length;
  }

  /** The row is parked at its first attempt; the row behind it is relayed and on the topic. */
  private void assertParkedAtOnce_andTheNextRowRelayed(long tooLarge, long next, String topic) {
    await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(
            () -> {
              assertThat(row(tooLarge).get("parked_on")).as("parked").isNotNull();
              assertThat(row(next).get("relayed_on")).as("the row behind it").isNotNull();
            });
    assertThat(row(tooLarge))
        .as("parked at its first attempt, never relayed")
        .containsEntry("attempts", 1)
        .containsEntry("relayed_on", null);
    assertThat(row(next)).containsEntry("attempts", 0);
    try (KafkaProbe probe = KafkaProbe.committed(kafka.getBootstrapServers(), topic)) {
      assertThat(probe.drain(1, Duration.ofSeconds(10))).as("only the row that fits").hasSize(1);
    }
  }

  /** The PRODUCER refuses: the record is larger than its {@code max.request.size}. */
  @Test
  void aRecordTheProducerRefusesAsTooLarge_isParkedAtItsFirstAttempt_withItsSizeAndTheLimit() {
    String topic = "too-large-for-the-producer-" + UUID.randomUUID();
    long tooLarge = append("agg-" + UUID.randomUUID(), topic, 2 * PRODUCER_LIMIT);
    long next = append("agg-" + UUID.randomUUID(), topic, 10);

    assertParkedAtOnce_andTheNextRowRelayed(tooLarge, next, topic);

    assertThat((String) row(tooLarge).get("last_error"))
        .startsWith("TerminalOutboxException: ")
        .contains("too large for Kafka")
        .contains("value " + valueBytes(tooLarge) + " bytes")
        .contains("max.request.size is " + PRODUCER_LIMIT)
        .contains("RecordTooLargeException");
  }

  /**
   * The BROKER refuses: the record fits the producer's limit and is larger than the topic's {@code
   * max.message.bytes}. Its refusal names no size - the stored error still does.
   */
  @Test
  void aRecordTheBrokerRefusesAsTooLarge_isParkedAtItsFirstAttempt_withItsSizeAndTheLimit()
      throws Exception {
    String topic = "too-large-for-the-topic-" + UUID.randomUUID();
    try (Admin admin =
        Admin.create(
            Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
      NewTopic limited =
          new NewTopic(topic, 1, (short) 1)
              .configs(Map.of(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, String.valueOf(TOPIC_LIMIT)));
      admin.createTopics(List.of(limited)).all().get(30, TimeUnit.SECONDS);
    }
    long tooLarge = append("agg-" + UUID.randomUUID(), topic, 2 * TOPIC_LIMIT);
    long next = append("agg-" + UUID.randomUUID(), topic, 10);

    assertParkedAtOnce_andTheNextRowRelayed(tooLarge, next, topic);

    assertThat((String) row(tooLarge).get("last_error"))
        .startsWith("TerminalOutboxException: ")
        .contains("too large for Kafka")
        .contains("value " + valueBytes(tooLarge) + " bytes")
        .contains("max.request.size is " + PRODUCER_LIMIT)
        .contains("RecordTooLargeException");
  }
}
