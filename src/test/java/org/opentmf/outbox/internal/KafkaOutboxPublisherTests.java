package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;
import org.opentmf.outbox.OutboxEvent;
import org.opentmf.outbox.OutboxHeaders;
import org.opentmf.outbox.OutboxProperties;
import org.opentmf.outbox.OutboxProperties.KafkaOrderingKey;
import org.opentmf.outbox.OutboxPublisher.Lane;
import org.opentmf.outbox.TerminalOutboxException;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaProducerException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.SendResult;
import tools.jackson.databind.ObjectMapper;

/**
 * Relay headers stamped, key = aggregateId, ack awaited, failures unwind to the relay; the lane,
 * ordering key and lease follow {@code opentmf.outbox.kafka.*} (1.5.0).
 */
class KafkaOutboxPublisherTests {

  @SuppressWarnings("unchecked")
  private final KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);

  private final KafkaOutboxPublisher publisher =
      new KafkaOutboxPublisher(template, new OutboxProperties(), new ObjectMapper(), "svc");

  private static OutboxEvent event(String destination, String headers) {
    OutboxEvent event = new OutboxEvent();
    event.setId(7L);
    event.setAggregateId("agg-1");
    event.setEventType("e.v1");
    event.setDestination(destination);
    event.setPayload("{}");
    event.setHeaders(headers);
    event.setReference("subscription-42"); // private - must never reach the wire
    return event;
  }

  @Test
  void byDefault_itRidesOrdered_unkeyed_onTheOrderedLease() {
    OutboxEvent event = event("topic", null);

    assertThat(publisher.lane(event)).isEqualTo(Lane.ORDERED);
    assertThat(publisher.orderingKey(event)).isNull();
    assertThat(publisher.lease(event)).isNull(); // ordered.lease governs
  }

  @Test
  void onConcurrent_itIsKeyedByTheAggregate_onTheKafkaLease() {
    OutboxProperties properties = new OutboxProperties();
    properties.getKafka().setLane(Lane.CONCURRENT);
    properties.getKafka().setLease(Duration.ofSeconds(20));
    KafkaOutboxPublisher concurrent =
        new KafkaOutboxPublisher(template, properties, new ObjectMapper(), "svc");
    OutboxEvent event = event("topic", null);

    assertThat(concurrent.lane(event)).isEqualTo(Lane.CONCURRENT);
    assertThat(concurrent.orderingKey(event)).isEqualTo("agg-1");
    assertThat(concurrent.lease(event)).isEqualTo(Duration.ofSeconds(20));

    properties.getKafka().setOrderingKey(KafkaOrderingKey.NONE); // every row independent
    assertThat(concurrent.orderingKey(event)).isNull();
  }

  @Test
  @SuppressWarnings("unchecked")
  void onConcurrent_theRecordKeyStaysTheRawAggregateId() {
    OutboxProperties properties = new OutboxProperties();
    properties.getKafka().setLane(Lane.CONCURRENT);
    KafkaOutboxPublisher concurrent =
        new KafkaOutboxPublisher(template, properties, new ObjectMapper(), "svc");
    when(template.isTransactional()).thenReturn(false);
    when(template.send(any(ProducerRecord.class)))
        .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
    OutboxEvent event = event("topic", null);
    event.setOrderingKey("sha256:stored-form-of-a-long-key"); // never the wire key

    concurrent.publish(event);

    ArgumentCaptor<ProducerRecord<Object, Object>> sent =
        ArgumentCaptor.forClass(ProducerRecord.class);
    verify(template).send(sent.capture());
    assertThat(sent.getValue().key()).isEqualTo("agg-1");
  }

  @Test
  void supports_everyNonHttpDestination() {
    assertThat(publisher.supports(event("comm.delivery.v1", null))).isTrue();
    assertThat(publisher.supports(event("https://hub/cb", null))).isFalse();
    assertThat(publisher.supports(event("http://hub/cb", null))).isFalse();
  }

  @Test
  @SuppressWarnings("unchecked")
  void publish_stampsTheRelayHeaders_overStoredOnes() {
    when(template.isTransactional()).thenReturn(false);
    when(template.send(any(ProducerRecord.class)))
        .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

    publisher.publish(event("topic", "{\"x-event-type\":\"stored\",\"x-custom\":\"kept\"}"));

    ArgumentCaptor<ProducerRecord<Object, Object>> sent =
        ArgumentCaptor.forClass(ProducerRecord.class);
    verify(template).send(sent.capture());
    assertThat(sent.getValue().key()).isEqualTo("agg-1");
    assertThat(header(sent.getValue(), "x-idempotency-key")).isEqualTo("svc:outbox:7");
    assertThat(header(sent.getValue(), "x-event-type")).isEqualTo("e.v1"); // relay wins
    assertThat(header(sent.getValue(), "x-custom")).isEqualTo("kept"); // stored survives
    assertThat(header(sent.getValue(), "x-producer")).isEqualTo("svc");
    // REPLACED, not appended: exactly one x-event-type on the wire
    assertThat(sent.getValue().headers().headers("x-event-type")).hasSize(1);
    // the private reference is not a wire header, under any name
    assertThat(sent.getValue().headers().toArray())
        .noneMatch(h -> new String(h.value(), StandardCharsets.UTF_8).contains("subscription-42"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void publish_transactionalTemplate_ridesTheKafkaTransaction() {
    when(template.isTransactional()).thenReturn(true);

    publisher.publish(event("topic", null));

    verify(template).executeInTransaction(any());
  }

  @Test
  @SuppressWarnings("unchecked")
  void publish_unacknowledgedSend_throwsForTheRelay() {
    when(template.isTransactional()).thenReturn(false);
    when(template.send(any(ProducerRecord.class)))
        .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker gone")));

    OutboxEvent event = event("topic", null);
    assertThatExceptionOfType(KafkaException.class)
        .isThrownBy(() -> publisher.publish(event))
        .withMessageContaining("row 7");
  }

  /** A template whose producer is configured with these settings (the rest: Kafka's defaults). */
  @SuppressWarnings("unchecked")
  private KafkaTemplate<Object, Object> producedWith(Map<String, Object> settings) {
    KafkaTemplate<Object, Object> configured = mock(KafkaTemplate.class);
    ProducerFactory<Object, Object> factory = mock(ProducerFactory.class);
    when(factory.getConfigurationProperties()).thenReturn(settings);
    when(configured.getProducerFactory()).thenReturn(factory);
    return configured;
  }

  /**
   * 1.9.0 (E1b): the acknowledgement is awaited as long as the PRODUCER may still deliver the
   * record - its delivery timeout plus linger - and the whole send, its metadata wait first, is
   * the bound the send heartbeat keeps the lease for. Never shorter than send-timeout.
   */
  @Test
  void theWait_isTheProducersOwnVerdict_andTheSendTimeoutDeclaresTheWholeSend() {
    KafkaOutboxPublisher configured =
        new KafkaOutboxPublisher(
            producedWith(
                Map.of(
                    ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000,
                    ProducerConfig.LINGER_MS_CONFIG, "5",
                    ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000L)),
            new OutboxProperties(),
            new ObjectMapper(),
            "svc");
    assertThat(configured.sendTimeout(event("topic", null)))
        .isEqualTo(Duration.ofMillis(10_000 + 30_000 + 5 + 1_000));

    // no settings: Kafka's defaults - 60 s metadata, 120 s delivery
    assertThat(publisher.sendTimeout(event("topic", null)))
        .isBetween(Duration.ofSeconds(181), Duration.ofSeconds(182));

    // a send-timeout above the producer's verdict wins the wait; the metadata wait comes on top
    OutboxProperties patient = new OutboxProperties();
    patient.setSendTimeout(Duration.ofMinutes(10));
    patient.getKafka().setLease(Duration.ofMinutes(11));
    patient.getOrdered().setLease(Duration.ofMinutes(11));
    assertThat(
            new KafkaOutboxPublisher(
                    producedWith(Map.of(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 1_000)),
                    patient,
                    new ObjectMapper(),
                    "svc")
                .sendTimeout(event("topic", null)))
        .isEqualTo(Duration.ofMinutes(11)); // 10 min awaited + 60 s max.block (Kafka's default)
  }

  /**
   * OUTBOX-TRANSACTIONAL-SEND-BOUND-1 (1.12.0): a TRANSACTIONAL send blocks up to {@code
   * max.block.ms} in each of three calls - {@code initTransactions} (a new producer), the record's
   * {@code send} (its metadata) and {@code commitTransaction} - so its bound counts it three times.
   * Up to 1.11.0 it counted it once, and the heartbeat interrupted a send whose every call was
   * within the producer's own limits.
   */
  @Test
  void aTransactionalSend_countsMaxBlockForEachOfItsBlockingCalls() {
    KafkaTemplate<Object, Object> transactional =
        producedWith(
            Map.of(
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 3_000,
                ProducerConfig.LINGER_MS_CONFIG, 0,
                ProducerConfig.MAX_BLOCK_MS_CONFIG, 5_000));
    when(transactional.isTransactional()).thenReturn(true);
    OutboxProperties properties = new OutboxProperties();
    properties.setSendTimeout(Duration.ofSeconds(1));

    KafkaOutboxPublisher configured =
        new KafkaOutboxPublisher(transactional, properties, new ObjectMapper(), "svc");

    assertThat(configured.sendTimeout(event("topic", null)))
        .isEqualTo(Duration.ofMillis(3_000 + 1_000 + 3 * 5_000));
  }

  @Test
  @SuppressWarnings("unchecked")
  void publish_ackTimeout_throwsForTheRelay() {
    KafkaTemplate<Object, Object> impatientTemplate =
        producedWith(
            Map.of(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 50, ProducerConfig.LINGER_MS_CONFIG, 0));
    OutboxProperties impatient = new OutboxProperties();
    impatient.setSendTimeout(Duration.ofMillis(50));
    KafkaOutboxPublisher slow =
        new KafkaOutboxPublisher(impatientTemplate, impatient, new ObjectMapper(), "svc");
    when(impatientTemplate.isTransactional()).thenReturn(false);
    when(impatientTemplate.send(any(ProducerRecord.class))).thenReturn(new CompletableFuture<>());

    OutboxEvent event = event("topic", null);
    assertThatExceptionOfType(KafkaException.class)
        .isThrownBy(() -> slow.publish(event))
        .withMessageContaining("Failed to publish");
  }

  @Test
  @SuppressWarnings("unchecked")
  void publish_interrupted_restoresTheFlag_andThrows() {
    when(template.isTransactional()).thenReturn(false);
    when(template.send(any(ProducerRecord.class))).thenReturn(new CompletableFuture<>());

    OutboxEvent event = event("topic", null);
    Thread.currentThread().interrupt();
    try {
      assertThatExceptionOfType(KafkaException.class)
          .isThrownBy(() -> publisher.publish(event))
          .withMessageContaining("Interrupted");
      assertThat(Thread.currentThread().isInterrupted()).isTrue(); // flag restored
    } finally {
      Thread.interrupted(); // clear so the flag never leaks into other tests
    }
  }

  private static String header(ProducerRecord<?, ?> sent, String name) {
    return new String(sent.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
  }

  /**
   * The claim pause (1.11.0): one transport, the cluster; a producer timeout (its own, or the
   * acknowledgement wait's) or another retriable error means the broker is out of reach - a
   * record the cluster refused is the record's.
   */
  @Test
  void transport_isTheCluster_andOnlyAnUnreachableBrokerIsTheTransportsFailure() {
    OutboxEvent event = event("topic", null);
    // the acknowledgement wait's own timeout (java.util.concurrent's), as publish() wraps it
    Throwable waited =
        catchThrowable(() -> new CompletableFuture<Void>().get(1, TimeUnit.MILLISECONDS));

    assertThat(publisher.transport(event)).isEqualTo("kafka");
    assertThat(publisher.transportDown(event, new KafkaException("x", waited))).isTrue();
    assertThat(
            publisher.transportDown(
                event, new KafkaException("x", new TimeoutException("metadata after 2000ms"))))
        .isTrue();
    assertThat(publisher.transportDown(event, new KafkaException("x", new NetworkException())))
        .isTrue();
    assertThat(
            publisher.transportDown(event, new KafkaException("x", new RecordTooLargeException())))
        .isFalse();
    assertThat(
            publisher.transportDown(
                event, new KafkaException("x", new TopicAuthorizationException("topic"))))
        .isFalse();
  }

  /** Two failures that name each other as their cause: read once round, never for good. */
  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  @SuppressWarnings("unchecked")
  void aChainOfCausesThatLeadsBackIntoItself_isReadOnce() {
    IllegalStateException first = new IllegalStateException("first");
    KafkaException failure = new KafkaException("Send failed", first);
    first.initCause(failure);
    when(template.isTransactional()).thenReturn(false);
    when(template.send(any(ProducerRecord.class))).thenThrow(failure);

    assertThatThrownBy(() -> publisher.publish(event("topic", null))).isSameAs(failure);
    assertThat(publisher.transportDown(event("topic", null), failure)).isFalse();
  }

  // ------------------------------------------- a record too large for Kafka (1.13.0)

  private static final String PRODUCER_SAID =
      "The message is 2000087 bytes when serialized which is larger than 1048576, which is the"
          + " value of the max.request.size configuration.";

  private static final String BROKER_SAID =
      "The request included a message larger than the max message size the server will accept.";

  /** The bytes of the three headers the relay stamps on {@link #event}'s record. */
  private static int relayHeaderBytes() {
    return (OutboxHeaders.IDEMPOTENCY_KEY
            + "svc:outbox:7"
            + OutboxHeaders.EVENT_TYPE
            + "e.v1"
            + OutboxHeaders.PRODUCER
            + "svc")
        .length();
  }

  /**
   * The PRODUCER refuses the record against its own {@code max.request.size}: the template throws
   * at once. No retry can make it fit, so the failure is terminal - the row parks at this attempt
   * - and its text names the record's size, part by part, and the limit. Up to 1.12.0 it was an
   * ordinary failure: retried through the whole budget, parked with "Send failed".
   */
  @Test
  @SuppressWarnings("unchecked")
  void aRecordTheProducerRefusesAsTooLarge_isTerminal_andNamesItsSizeAndTheLimit() {
    when(template.isTransactional()).thenReturn(false);
    KafkaException refused =
        new KafkaException("Send failed", new RecordTooLargeException(PRODUCER_SAID));
    when(template.send(any(ProducerRecord.class))).thenThrow(refused);
    OutboxEvent event = event("topic", null);
    event.setPayload("{\"text\":\"" + "é".repeat(1_000) + "\"}");

    assertThatExceptionOfType(TerminalOutboxException.class)
        .isThrownBy(() -> publisher.publish(event))
        .withCause(refused)
        .withMessage(
            "Outbox row 7 is too large for Kafka topic topic and is not retried: key 5 bytes,"
                + " value 2011 bytes, 3 headers "
                + relayHeaderBytes()
                + " bytes; the producer's max.request.size is 1048576, the topic's"
                + " max.message.bytes is the broker's. RecordTooLargeException: "
                + PRODUCER_SAID);
  }

  /**
   * The BROKER refuses it against the topic's {@code max.message.bytes}: the failure arrives with
   * the acknowledgement and names no size - the text still does, computed from the record, the
   * stored headers counted with the relay's. The producer's limit is the consumer's own setting.
   */
  @Test
  @SuppressWarnings("unchecked")
  void aRecordTheBrokerRefusesAsTooLarge_isTerminal_andItsSizeIsComputedFromTheRecord() {
    KafkaTemplate<Object, Object> limited =
        producedWith(Map.of(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, "5000000"));
    KafkaOutboxPublisher limitedPublisher =
        new KafkaOutboxPublisher(limited, new OutboxProperties(), new ObjectMapper(), "svc");
    when(limited.isTransactional()).thenReturn(false);
    CompletableFuture<SendResult<Object, Object>> refused = new CompletableFuture<>();
    refused.completeExceptionally(
        new KafkaProducerException(
            new ProducerRecord<>("topic", "k", "v"),
            "Failed to send",
            new RecordTooLargeException(BROKER_SAID)));
    when(limited.send(any(ProducerRecord.class))).thenReturn(refused);
    OutboxEvent event = event("topic", "{\"x-custom\":\"kept\"}");

    assertThatExceptionOfType(TerminalOutboxException.class)
        .isThrownBy(() -> limitedPublisher.publish(event))
        .withMessageContaining("key 5 bytes, value 2 bytes, 4 headers ")
        .withMessageContaining(
            "4 headers " + (relayHeaderBytes() + "x-customkept".length()) + " bytes")
        .withMessageContaining("the producer's max.request.size is 5000000")
        .withMessageEndingWith("RecordTooLargeException: " + BROKER_SAID);
  }

  /** A transactional producer says it at the commit: the same terminal failure. */
  @Test
  @SuppressWarnings("unchecked")
  void aTransactionalSendOfARecordTooLarge_isTerminalToo() {
    when(template.isTransactional()).thenReturn(true);
    when(template.executeInTransaction(any()))
        .thenThrow(
            new KafkaException(
                "Cannot execute transactional method because we are in an error state",
                new RecordTooLargeException(PRODUCER_SAID)));
    OutboxEvent row = event("topic", null);

    assertThatExceptionOfType(TerminalOutboxException.class)
        .isThrownBy(() -> publisher.publish(row))
        .withMessageContaining("too large for Kafka topic topic")
        .withMessageContaining("value 2 bytes");
  }

  /** The text carries sizes and names only: never the payload, a stored header's value, the key. */
  @Test
  @SuppressWarnings("unchecked")
  void theTextOfARecordTooLarge_carriesNoPayload_noHeaderValue_noKey() {
    when(template.isTransactional()).thenReturn(false);
    when(template.send(any(ProducerRecord.class)))
        .thenThrow(new KafkaException("Send failed", new RecordTooLargeException(BROKER_SAID)));
    OutboxEvent event = event("topic", "{\"x-custom\":\"header-secret\"}");
    event.setPayload("{\"text\":\"payload-secret\"}");

    assertThatExceptionOfType(TerminalOutboxException.class)
        .isThrownBy(() -> publisher.publish(event))
        .satisfies(
            ex ->
                assertThat(ex.getMessage())
                    .doesNotContain("payload-secret", "header-secret", "agg-1", "x-custom"));
  }

  /** Every other refusal of a record keeps its retry path: it is no terminal failure. */
  @Test
  @SuppressWarnings("unchecked")
  void anotherRefusalOfTheRecord_isRetriedAsBefore() {
    when(template.isTransactional()).thenReturn(false);
    KafkaException refused =
        new KafkaException("Send failed", new TopicAuthorizationException("topic"));
    when(template.send(any(ProducerRecord.class))).thenThrow(refused);

    assertThat(catchThrowable(() -> publisher.publish(event("topic", null)))).isSameAs(refused);
  }
}
