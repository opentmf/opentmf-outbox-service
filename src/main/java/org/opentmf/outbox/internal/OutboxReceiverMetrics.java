package org.opentmf.outbox.internal;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import lombok.extern.slf4j.Slf4j;
import org.opentmf.outbox.OutboxProperties;
import org.opentmf.outbox.internal.OutboxEventRepository.ReceiverCounts;

/**
 * The parked rows BY RECEIVER and cause ({@code opentmf.outbox.receivers}, 1.14.0): how many wait
 * for each receiver a service has named - and for {@code other}, every destination no name lists -
 * and why they were given up: {@code refused}, an answer a repeat cannot change; {@code gaveUp},
 * every attempt used; {@code unknown}, a stored text that does not say. A name comes from the
 * configuration only, never from a row, so the number of series is fixed at the start and no
 * address becomes a label.
 *
 * <p>A meter of its own beside {@code opentmf.outbox.parked}, there only with receivers named;
 * every series exists from the start. {@link OutboxMetrics#refresh} has it read last. A reading
 * that fails, or runs into its time limit, leaves NaN here until the next one succeeds, and
 * touches no other gauge. A scrape reads the last values and never the database.
 */
@Slf4j
class OutboxReceiverMetrics {

  static final String PARKED = "opentmf.outbox.receiver.parked";
  static final String TAG_RECEIVER = "receiver";
  static final String TAG_CAUSE = "cause";

  /** The causes, as {@link OutboxReceiverGaugeSql#PARKED} names them. */
  static final List<String> CAUSES = List.of("refused", "gaveUp", "unknown");

  private record Key(String receiver, String cause) {}

  private final OutboxEventRepository repository;
  private final Map<String, String> nameOfAddress = new HashMap<>();
  private final List<String> addresses;

  /** The last values by series; null = not known: every gauge reads NaN. */
  private final AtomicReference<Map<Key, Long>> last = new AtomicReference<>();

  /**
   * Registers every series.
   *
   * @param receivers each name with the destinations it lists, at least one, as validated by {@code
   *     OutboxProperties}
   */
  OutboxReceiverMetrics(
      MeterRegistry registry,
      OutboxEventRepository repository,
      Map<String, List<String>> receivers) {
    this.repository = repository;
    receivers.forEach(
        (name, destinations) ->
            destinations.stream()
                .flatMap(destination -> OutboxReceiverAddress.forms(destination).stream())
                .forEach(address -> nameOfAddress.put(address, name)));
    this.addresses = nameOfAddress.keySet().stream().sorted().toList();
    receivers.keySet().forEach(name -> register(registry, name));
    register(registry, OutboxProperties.OTHER_NAME);
  }

  private void register(MeterRegistry registry, String receiver) {
    for (String cause : CAUSES) {
      Key key = new Key(receiver, cause);
      Gauge.builder(PARKED, () -> of(key))
          .tag(TAG_RECEIVER, receiver)
          .tag(TAG_CAUSE, cause)
          .description("Outbox rows parked, by the receiver they wait for and why they stopped")
          .register(registry);
    }
  }

  /** Reads the figures again; a failure leaves NaN and goes no further. */
  void refresh() {
    try {
      Map<Key, Long> values = new HashMap<>();
      for (ReceiverCounts row : repository.countParkedByReceiver(addresses)) {
        String receiver =
            nameOfAddress.getOrDefault(row.getAddress(), OutboxProperties.OTHER_NAME);
        values.merge(new Key(receiver, row.getCause()), row.getParked(), Long::sum);
      }
      last.set(values);
    } catch (RuntimeException ex) {
      last.set(null);
      log.warn(
          "Outbox gauges by receiver not refreshed - they read NaN until the next refresh; the"
              + " other outbox gauges are not affected",
          ex);
    }
  }

  private double of(Key key) {
    Map<Key, Long> values = last.get();
    return values == null ? Double.NaN : values.getOrDefault(key, 0L);
  }
}
