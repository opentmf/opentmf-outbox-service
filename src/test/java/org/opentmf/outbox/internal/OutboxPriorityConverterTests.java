package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.opentmf.outbox.OutboxPriority;

/** The priority column's mapping: names as they are, and no stored value a row cannot be read by. */
class OutboxPriorityConverterTests {

  private final OutboxPriorityConverter converter = new OutboxPriorityConverter();

  @Test
  void aClass_isStoredByItsName_andNoClassAsNull() {
    for (OutboxPriority priority : OutboxPriority.values()) {
      assertThat(converter.convertToDatabaseColumn(priority)).isEqualTo(priority.name());
      assertThat(converter.convertToEntityAttribute(priority.name())).isEqualTo(priority);
    }
    assertThat(converter.convertToDatabaseColumn(null)).isNull();
    assertThat(converter.convertToEntityAttribute(null)).isNull();
  }

  /** As the claim ranks it: anything but HIGH and LOW is NORMAL - never an unreadable row. */
  @Test
  void aValueThisVersionDoesNotKnow_isReadAsNormal() {
    assertThat(converter.convertToEntityAttribute("URGENT")).isEqualTo(OutboxPriority.NORMAL);
    assertThat(converter.convertToEntityAttribute("high")).isEqualTo(OutboxPriority.NORMAL);
    assertThat(converter.convertToEntityAttribute("")).isEqualTo(OutboxPriority.NORMAL);
  }
}
