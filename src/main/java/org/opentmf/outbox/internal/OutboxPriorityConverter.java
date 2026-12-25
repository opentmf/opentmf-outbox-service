package org.opentmf.outbox.internal;

import jakarta.persistence.AttributeConverter;
import jakarta.persistence.Converter;
import org.opentmf.outbox.OutboxEvent;
import org.opentmf.outbox.OutboxPriority;

/**
 * Maps {@link OutboxEvent#getPriority()} to its column (1.13.0): the class by name, {@code null}
 * for a row that names none. A value the column holds that this version does not know - written
 * by hand, or by a later version during a rolling start - is read as {@link
 * OutboxPriority#NORMAL}, exactly as the claim's statements rank it: no stored value can make a
 * row unreadable or leave it outside every claim. Public only because {@link OutboxEvent}
 * (another package) names it.
 */
@Converter
public final class OutboxPriorityConverter implements AttributeConverter<OutboxPriority, String> {

  @Override
  public String convertToDatabaseColumn(OutboxPriority priority) {
    return priority == null ? null : priority.name();
  }

  @Override
  public OutboxPriority convertToEntityAttribute(String stored) {
    if (stored == null) {
      return null;
    }
    for (OutboxPriority known : OutboxPriority.values()) {
      if (known.name().equals(stored)) {
        return known;
      }
    }
    return OutboxPriority.NORMAL;
  }
}
