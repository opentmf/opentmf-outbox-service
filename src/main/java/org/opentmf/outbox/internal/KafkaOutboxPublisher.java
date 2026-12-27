package org.opentmf.outbox.internal;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.header.Header;
import org.opentmf.outbox.OutboxEvent;
import org.opentmf.outbox.OutboxHeaders;
import org.opentmf.outbox.OutboxProperties;
import org.opentmf.outbox.OutboxProperties.KafkaOrderingKey;
import org.opentmf.outbox.OutboxPublisher;
import org.opentmf.outbox.TerminalOutboxException;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

/**
 * The default publisher: any non-HTTP destination is a Kafka topic. Message key =
 * {@code aggregateId} (preserves per-aggregate order); relay-stamped headers:
 * {@code x-idempotency-key} = {@code <service>:outbox:<id>}, {@code x-event-type},
 * {@code x-producer} ({@link OutboxHeaders}). Stored headers apply first; relay-stamped ones
 * REPLACE same-named ones. The row's {@code reference} is never sent. {@code traceparent} is
 * stamped by Micrometer's Kafka observation - which the CONSUMER enables with
 * {@code spring.kafka.template.observation-enabled=true} - never home-grown: it replaces a stored
 * one. A row that stored a {@code traceparent} is sent inside the relay span ({@link
 * OutboxRelayObservation}, 1.12.0), so the header that leaves is the producer span's, a child in
 * the stored trace; up to 1.11.0 it was a new trace's root, and the dispatch's trace ended at the
 * outbox. The record value is the stored JSON STRING: the consumer's value serializer must be
 * string-compatible.
 *
 * <p>When the template is transactional the send runs in a Kafka transaction; otherwise the
 * relay awaits the broker acknowledgement synchronously so a failure is observed before the
 * booking - for as long as the PRODUCER may still deliver the record (1.9.0): its {@code
 * delivery.timeout.ms} plus {@code linger.ms}, at least {@code send-timeout}. The row stays in
 * flight - its key with it - until the broker or the producer answers. Up to 1.8.0 the wait ended
 * at {@code send-timeout} while the record stayed in the producer's buffer: the row backed off,
 * the key's next row passed it from another pod, and the buffered record landed later - one
 * aggregate's events out of order on the topic after a broker outage. The cost: during an outage
 * each Kafka send holds its slot up to the producer's delivery timeout (120 s by default - lower
 * it on the producer to fail faster). {@link #sendTimeout} declares the whole wait, the producer's
 * {@code max.block.ms} included, so the send heartbeat keeps the lease through it - three times for
 * a transactional producer (1.12.0): {@code initTransactions}, the record's {@code send} and {@code
 * commitTransaction} each block up to it on their own.
 *
 * <p>Lane ({@code opentmf.outbox.kafka.lane}, 1.5.0): ORDERED by default - the single relay
 * thread, {@code id} order within a pod, the ordered lease; with several relays rows interleave
 * across pods. CONCURRENT - ordered by {@code kafka.ordering-key} (the {@code aggregateId} by
 * default): one aggregate's rows are never in flight together, on any pod, and go in {@code id}
 * order on the happy path, while different aggregates relay in parallel; the lease is
 * {@code kafka.lease}. The record key stays the raw {@code aggregateId} on either lane, so the
 * partitioning never moves.
 *
 * <p>A record too large for Kafka (1.13.0) - refused by the producer against its {@code
 * max.request.size}, or by the broker against the topic's {@code max.message.bytes} - can never
 * fit, so its failure is a {@link TerminalOutboxException}: the row reaches its exhaustion outcome
 * (parked, by default) at that attempt, and the stored text names the record's size - key, value
 * and headers, computed here from the record, since the broker's refusal names none - and the
 * producer's limit. It carries sizes and names only, never the payload, the key or a header's
 * value. Up to 1.12.0 the row was retried through its whole budget and parked with the wrapper's
 * message alone.
 */
class KafkaOutboxPublisher implements OutboxPublisher {

  /** The transport name the claim pause and its gauge use (1.11.0). */
  static final String TRANSPORT = "kafka";

  private final KafkaTemplate<Object, Object> kafkaTemplate;
  private final OutboxProperties properties;
  private final ObjectMapper objectMapper;
  private final String serviceName;
  private final OutboxRelayObservation relayObservation;

  /** How long the acknowledgement is awaited: the producer's delivery timeout plus its linger. */
  private final Duration acknowledgementWait;

  /**
   * The whole send at most: the wait above plus the producer's {@code max.block.ms} - once for the
   * record's {@code send} (its metadata), and for a transactional producer twice more, for {@code
   * initTransactions} (a new producer: the first send, or the next one after a failure closed it)
   * and {@code commitTransaction}. Up to 1.11.0 a transactional send counted it once: with a
   * lowered delivery timeout the heartbeat interrupted a send whose every call was within the
   * producer's own limits, and every retry, its producer new, paid the initialisation again.
   */
  private final Duration sendBound;

  /** The producer's {@code max.request.size}, for the text of a record too large (1.13.0). */
  private final String maxRequestSize;

  KafkaOutboxPublisher(
      KafkaTemplate<Object, Object> kafkaTemplate,
      OutboxProperties properties,
      ObjectMapper objectMapper,
      String serviceName) {
    this(kafkaTemplate, properties, objectMapper, serviceName, OutboxRelayObservation.NONE);
  }

  KafkaOutboxPublisher(
      KafkaTemplate<Object, Object> kafkaTemplate,
      OutboxProperties properties,
      ObjectMapper objectMapper,
      String serviceName,
      OutboxRelayObservation relayObservation) {
    this.kafkaTemplate = kafkaTemplate;
    this.properties = properties;
    this.objectMapper = objectMapper;
    this.serviceName = serviceName;
    this.relayObservation = relayObservation;
    Map<String, Object> producer =
        kafkaTemplate.getProducerFactory() == null
            ? Map.of()
            : kafkaTemplate.getProducerFactory().getConfigurationProperties();
    Duration verdict =
        millis(producer, ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG)
            .plus(millis(producer, ProducerConfig.LINGER_MS_CONFIG))
            .plus(Duration.ofSeconds(1)); // the producer's own expiry, then the callback
    this.acknowledgementWait = longer(verdict, properties.getSendTimeout());
    Duration maxBlock = millis(producer, ProducerConfig.MAX_BLOCK_MS_CONFIG);
    Duration blocking = kafkaTemplate.isTransactional() ? maxBlock.multipliedBy(3) : maxBlock;
    this.sendBound = longer(acknowledgementWait.plus(blocking), properties.getSendTimeout());
    this.maxRequestSize = setting(producer, ProducerConfig.MAX_REQUEST_SIZE_CONFIG);
  }

  /** A producer setting in milliseconds - the consumer's value, else Kafka's default. */
  private static Duration millis(Map<String, Object> producer, String name) {
    return Duration.ofMillis(Long.parseLong(setting(producer, name)));
  }

  /** A producer setting - the consumer's value, else Kafka's default. */
  private static String setting(Map<String, Object> producer, String name) {
    Object value = producer.get(name);
    if (value == null) {
      value = ProducerConfig.configDef().defaultValues().get(name);
    }
    return String.valueOf(value);
  }

  private static Duration longer(Duration a, Duration b) {
    return a.compareTo(b) >= 0 ? a : b;
  }

  /** The whole send: the producer's metadata wait, its delivery timeout and linger (1.9.0). */
  @Override
  public Duration sendTimeout(OutboxEvent event) {
    return sendBound;
  }

  /** The DEFAULT publisher: everything that is not an http(s) URL is a topic name. */
  @Override
  public boolean supports(OutboxEvent event) {
    String destination = event.getDestination();
    return !(destination.startsWith("http://") || destination.startsWith("https://"));
  }

  @Override
  public Lane lane(OutboxEvent event) {
    return properties.getKafka().getLane();
  }

  /** On CONCURRENT: the aggregate (unless {@code ordering-key: NONE}); on ORDERED, none. */
  @Override
  public String orderingKey(OutboxEvent event) {
    OutboxProperties.Kafka kafka = properties.getKafka();
    return kafka.getLane() == Lane.CONCURRENT
            && kafka.getOrderingKey() == KafkaOrderingKey.AGGREGATE_ID
        ? event.getAggregateId()
        : null;
  }

  /** On CONCURRENT: {@code kafka.lease}; on ORDERED, the lane's own ({@code ordered.lease}). */
  @Override
  public Duration lease(OutboxEvent event) {
    return properties.getKafka().getLane() == Lane.CONCURRENT
        ? properties.getKafka().getLease()
        : null;
  }

  /** One transport: the cluster this pod's producer talks to (the claim pause, 1.11.0). */
  @Override
  public String transport(OutboxEvent event) {
    return TRANSPORT;
  }

  /**
   * The broker out of reach: the producer gave up waiting - for metadata ({@code max.block.ms}),
   * for the delivery, or for its acknowledgement - or another retriable error (a lost connection,
   * a leader not available). A record the cluster refused (an unauthorised or invalid topic, a
   * serialisation failure) is the record's, not the pod's - and one refused as too large never
   * comes here: it is terminal ({@link #send}).
   */
  @Override
  public boolean transportDown(OutboxEvent event, RuntimeException failure) {
    for (Throwable cause : causes(failure)) {
      if (cause instanceof RetriableException || cause instanceof TimeoutException) {
        return true;
      }
    }
    return false;
  }

  @Override
  public void publish(OutboxEvent event) {
    Map<String, String> stored = storedHeaders(event);
    ProducerRecord<Object, Object> producerRecord = toProducerRecord(event, stored);
    relayObservation.around(event, TRANSPORT, stored, () -> send(producerRecord, event));
  }

  /**
   * The send; a record refused as too large - by the producer at once, by the broker with the
   * acknowledgement, by a transactional producer at its commit - leaves as a terminal failure
   * with its size (1.13.0). Every other failure leaves as it came: retried as before.
   */
  private void send(ProducerRecord<Object, Object> producerRecord, OutboxEvent event) {
    try {
      if (kafkaTemplate.isTransactional()) {
        kafkaTemplate.executeInTransaction(operations -> operations.send(producerRecord));
      } else {
        awaitAcknowledgement(kafkaTemplate.send(producerRecord), event);
      }
    } catch (RuntimeException ex) {
      RecordTooLargeException refusal = tooLarge(ex);
      if (refusal == null) {
        throw ex;
      }
      throw new TerminalOutboxException(tooLargeText(event, producerRecord, refusal), ex);
    }
  }

  /** Kafka's refusal of the record as too large, wherever the failure carries it; else null. */
  private static RecordTooLargeException tooLarge(RuntimeException failure) {
    for (Throwable cause : causes(failure)) {
      if (cause instanceof RecordTooLargeException refusal) {
        return refusal;
      }
    }
    return null;
  }

  /** The failure and its causes, outermost first, each once: a chain can lead back into itself. */
  private static List<Throwable> causes(Throwable failure) {
    List<Throwable> causes = new ArrayList<>();
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable cause = failure; cause != null && seen.add(cause); cause = cause.getCause()) {
      causes.add(cause);
    }
    return causes;
  }

  /**
   * What an operator needs to see on the parked row: how large each part of the record is - as
   * UTF-8, which is what a string serializer writes - the one limit this pod knows, and Kafka's
   * own words, which name the limit that refused when the producer did. Sizes and names only.
   */
  private String tooLargeText(
      OutboxEvent event,
      ProducerRecord<Object, Object> producerRecord,
      RecordTooLargeException refusal) {
    int headers = 0;
    int headerBytes = 0;
    for (Header header : producerRecord.headers()) {
      headers++;
      headerBytes += utf8(header.key()) + (header.value() == null ? 0 : header.value().length);
    }
    return ("Outbox row %d is too large for Kafka topic %s and is not retried: key %d bytes,"
            + " value %d bytes, %d headers %d bytes; the producer's max.request.size is %s, the"
            + " topic's max.message.bytes is the broker's. %s: %s")
        .formatted(
            event.getId(),
            event.getDestination(),
            utf8(event.getAggregateId()),
            utf8(event.getPayload()),
            headers,
            headerBytes,
            maxRequestSize,
            refusal.getClass().getSimpleName(),
            refusal.getMessage());
  }

  private static int utf8(String text) {
    return text == null ? 0 : text.getBytes(StandardCharsets.UTF_8).length;
  }

  private ProducerRecord<Object, Object> toProducerRecord(
      OutboxEvent event, Map<String, String> stored) {
    ProducerRecord<Object, Object> producerRecord =
        new ProducerRecord<>(event.getDestination(), event.getAggregateId(), event.getPayload());
    stored.forEach((name, value) -> setHeader(producerRecord, name, value));
    setHeader(
        producerRecord,
        OutboxHeaders.IDEMPOTENCY_KEY,
        OutboxHeaders.idempotencyKey(serviceName, event));
    setHeader(producerRecord, OutboxHeaders.EVENT_TYPE, event.getEventType());
    setHeader(producerRecord, OutboxHeaders.PRODUCER, serviceName);
    return producerRecord;
  }

  private Map<String, String> storedHeaders(OutboxEvent event) {
    if (event.getHeaders() == null) {
      return Map.of();
    }
    return objectMapper.readValue(event.getHeaders(), new TypeReference<Map<String, String>>() {});
  }

  private static void setHeader(ProducerRecord<?, ?> producerRecord, String name, String value) {
    producerRecord.headers().remove(name);
    producerRecord.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
  }

  private void awaitAcknowledgement(
      CompletableFuture<SendResult<Object, Object>> future, OutboxEvent event) {
    try {
      future.get(acknowledgementWait.toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new KafkaException(
          "Interrupted while publishing outbox row %d".formatted(event.getId()), ex);
    } catch (ExecutionException | TimeoutException ex) {
      throw new KafkaException(
          "Failed to publish outbox row %d to %s"
              .formatted(event.getId(), event.getDestination()),
          ex);
    }
  }
}
