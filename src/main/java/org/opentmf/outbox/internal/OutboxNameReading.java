package org.opentmf.outbox.internal;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import org.opentmf.outbox.OutboxPriority;
import org.opentmf.outbox.OutboxPublisher.Lane;
import org.opentmf.outbox.internal.OutboxEventRepository.KindCounts;
import org.opentmf.outbox.internal.OutboxNameMetrics.KindRows;

/** The figures by name read from the table: {@link OutboxNameGaugeSql} over the listed kinds. */
class OutboxNameReading implements OutboxNameMetrics.Reading {

  private final OutboxEventRepository repository;
  private final List<String> kinds;

  /**
   * Reads the kinds that {@code names} lists.
   *
   * @param names each name with its kinds, at least one ({@code OutboxProperties} validates it)
   */
  OutboxNameReading(OutboxEventRepository repository, Map<String, List<String>> names) {
    this.repository = repository;
    this.kinds = names.values().stream().flatMap(List::stream).toList();
  }

  @Override
  public List<KindRows> byKind(OffsetDateTime now) {
    return rows(repository.countOpenByKind(kinds, now));
  }

  @Override
  public List<KindRows> byKindAndClass(OffsetDateTime now) {
    return rows(repository.countOpenByKindAndClass(kinds, now));
  }

  private static List<KindRows> rows(List<KindCounts> counts) {
    return counts.stream()
        .map(
            row ->
                new KindRows(
                    row.getKind(),
                    row.getLane() == null ? null : Lane.valueOf(row.getLane()),
                    row.getPriority() == null ? null : OutboxPriority.valueOf(row.getPriority()),
                    row.getDue(),
                    row.getHeld(),
                    row.getParked(),
                    row.getSince()))
        .toList();
  }
}
