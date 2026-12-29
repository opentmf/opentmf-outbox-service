package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.opentmf.outbox.internal.OutboxEventRepository.LaneCounts;
import org.opentmf.outbox.internal.OutboxEventRepository.LaneSince;
import org.opentmf.outbox.internal.OutboxEventRepository.ReceiverCounts;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;

/** The parked rows by receiver: under the name that lists the address, read last, failing alone. */
class OutboxReceiverMetricsTests {

  private static final Map<String, List<String>> RECEIVERS =
      Map.of(
          "archive", List.of("https://archive.example.com", "http://old.example:8080"),
          "events", List.of("comm.delivery.v1"));
  private static final List<String> ADDRESSES =
      List.of(
          "comm.delivery.v1",
          "http://old.example:8080",
          "https://archive.example.com",
          "https://archive.example.com:443");

  private final OutboxEventRepository repository = mock(OutboxEventRepository.class);
  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
  private final OutboxMetrics metrics =
      new OutboxMetrics(registry, repository, Duration.ofSeconds(15));

  private void named() {
    metrics.byReceiver(new OutboxReceiverMetrics(registry, repository, RECEIVERS));
  }

  private static ReceiverCounts counted(String address, String cause, long parked) {
    ReceiverCounts row = mock(ReceiverCounts.class);
    when(row.getAddress()).thenReturn(address);
    when(row.getCause()).thenReturn(cause);
    when(row.getParked()).thenReturn(parked);
    return row;
  }

  private double parked(String receiver, String cause) {
    return registry
        .get(OutboxReceiverMetrics.PARKED)
        .tags("receiver", receiver, "cause", cause)
        .gauge()
        .value();
  }

  private void theLanesAnswer() {
    LaneCounts none = mock(LaneCounts.class);
    when(repository.countParked()).thenReturn(none);
    when(repository.countOpenNotParked()).thenReturn(none);
    when(repository.countInFlight(any())).thenReturn(none);
    LaneSince since = mock(LaneSince.class);
    when(repository.findOldestOpenSince()).thenReturn(since);
  }

  @Test
  void everySeries_isThereFromTheStart_readingNaN_andNoScrapeReadsTheDatabase() {
    named();

    assertThat(registry.find(OutboxReceiverMetrics.PARKED).gauges())
        .hasSize(9)
        .allSatisfy(gauge -> assertThat(gauge.value()).isNaN());
    verifyNoInteractions(repository);
  }

  @Test
  void withoutReceivers_nothingIsRead_andNoMeterExists() {
    theLanesAnswer();

    metrics.refresh();

    assertThat(registry.find(OutboxReceiverMetrics.PARKED).gauges()).isEmpty();
    verify(repository, never()).countParkedByReceiver(any());
  }

  @Test
  void aRefresh_addsTheAddressesOfAName_andPutsTheRestUnderOther() {
    theLanesAnswer();
    List<ReceiverCounts> answer =
        List.of(
            counted("https://archive.example.com", "refused", 2),
            counted("https://archive.example.com:443", "refused", 3),
            counted("http://old.example:8080", "refused", 5),
            counted("http://old.example:8080", "gaveUp", 7),
            counted("comm.delivery.v1", "unknown", 11),
            counted(null, "gaveUp", 13));
    when(repository.countParkedByReceiver(ADDRESSES)).thenReturn(answer);
    named();

    metrics.refresh();

    assertThat(parked("archive", "refused")).isEqualTo(10);
    assertThat(parked("archive", "gaveUp")).isEqualTo(7);
    assertThat(parked("archive", "unknown")).isZero();
    assertThat(parked("events", "unknown")).isEqualTo(11);
    assertThat(parked("events", "refused")).isZero();
    assertThat(parked("other", "gaveUp")).isEqualTo(13);
  }

  @Test
  void aFailedReading_readsNaN_untilTheNextOneSucceeds_andTheOthersStay() {
    theLanesAnswer();
    List<ReceiverCounts> answer = List.of(counted(null, "refused", 1));
    when(repository.countParkedByReceiver(ADDRESSES))
        .thenReturn(answer)
        .thenThrow(new IllegalStateException("canceling statement due to user request"))
        .thenReturn(answer);
    named();
    metrics.refresh();
    assertThat(parked("other", "refused")).isEqualTo(1);

    metrics.refresh();

    assertThat(parked("other", "refused")).isNaN();
    assertThat(registry.get(OutboxMetrics.PARKED).tag("lane", "ordered").gauge().value()).isZero();

    metrics.refresh();
    assertThat(parked("other", "refused")).isEqualTo(1);
  }

  @Test
  void aFailedReadingOfTheLanes_doesNotStopTheOneByReceiver() {
    when(repository.countParked()).thenThrow(new IllegalStateException("no answer"));
    List<ReceiverCounts> answer = List.of(counted("comm.delivery.v1", "gaveUp", 4));
    when(repository.countParkedByReceiver(ADDRESSES)).thenReturn(answer);
    named();

    metrics.refresh();

    assertThat(parked("events", "gaveUp")).isEqualTo(4);
  }

  /** The library's HTTP publisher stores a 4xx or 5xx under these names: gaveUp, not unknown. */
  @Test
  void theStatement_knowsEveryStatusExceptionOfSpring() {
    assertThat(
            Stream.of(HttpClientErrorException.class, HttpServerErrorException.class)
                .flatMap(outer -> Arrays.stream(outer.getDeclaredClasses()))
                .filter(Throwable.class::isAssignableFrom)
                .map(Class::getSimpleName)
                .filter(name -> !name.endsWith("Error") && !name.endsWith("Exception")))
        .isNotEmpty()
        .allSatisfy(
            name -> assertThat(OutboxReceiverGaugeSql.PARKED).contains("'" + name + "'"));
  }
}
