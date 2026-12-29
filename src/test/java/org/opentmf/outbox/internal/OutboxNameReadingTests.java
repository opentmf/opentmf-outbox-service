package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.opentmf.outbox.OutboxPriority;
import org.opentmf.outbox.OutboxPublisher.Lane;
import org.opentmf.outbox.internal.OutboxEventRepository.KindCounts;
import org.opentmf.outbox.internal.OutboxNameMetrics.KindRows;

/** What the statements by name are asked for, and what becomes of their rows. */
class OutboxNameReadingTests {

  private static final OffsetDateTime NOW = OffsetDateTime.parse("2026-01-02T03:04:05Z");
  private static final Instant SINCE = Instant.parse("2026-01-02T03:00:00Z");
  private static final List<String> KINDS = List.of("productOrder", "serviceOrder", "document");

  private final OutboxEventRepository repository = mock(OutboxEventRepository.class);
  private final OutboxNameReading reading = new OutboxNameReading(repository, names());

  private static Map<String, List<String>> names() {
    Map<String, List<String>> names = new LinkedHashMap<>();
    names.put("orders", List.of("productOrder", "serviceOrder"));
    names.put("print", List.of("document"));
    return names;
  }

  private static KindCounts counted(String kind, String lane, String priority) {
    KindCounts row = mock(KindCounts.class);
    when(row.getKind()).thenReturn(kind);
    when(row.getLane()).thenReturn(lane);
    when(row.getPriority()).thenReturn(priority);
    when(row.getDue()).thenReturn(1L);
    when(row.getHeld()).thenReturn(2L);
    when(row.getParked()).thenReturn(3L);
    when(row.getSince()).thenReturn(SINCE);
    return row;
  }

  @Test
  void theKindsOfEveryName_areAskedForOnce_andEachRowKeepsItsLane() {
    List<KindCounts> answer =
        List.of(counted("document", "ORDERED", null), counted(null, "CONCURRENT", null));
    when(repository.countOpenByKind(KINDS, NOW)).thenReturn(answer);

    assertThat(reading.byKind(NOW))
        .containsExactly(
            new KindRows("document", Lane.ORDERED, null, 1, 2, 3, SINCE),
            new KindRows(null, Lane.CONCURRENT, null, 1, 2, 3, SINCE));
  }

  @Test
  void aRowByClass_carriesItsClass() {
    List<KindCounts> answer =
        List.of(counted("document", null, "LOW"), counted(null, null, "NORMAL"));
    when(repository.countOpenByKindAndClass(KINDS, NOW)).thenReturn(answer);

    assertThat(reading.byKindAndClass(NOW))
        .containsExactly(
            new KindRows("document", null, OutboxPriority.LOW, 1, 2, 3, SINCE),
            new KindRows(null, null, OutboxPriority.NORMAL, 1, 2, 3, SINCE));
  }
}
