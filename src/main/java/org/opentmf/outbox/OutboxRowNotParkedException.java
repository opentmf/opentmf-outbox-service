package org.opentmf.outbox;

import java.time.OffsetDateTime;

/**
 * The row is not parked as the caller saw it (1.14.0): somebody gave it back since - it is due
 * again, being sent or in its backoff - or it was given back and parked AGAIN. {@link
 * OutboxMaintenanceService#cancelParked} then closes nothing. An {@link IllegalStateException},
 * like every other "not in the state the action needs" - so a caller that maps those to 409
 * answers 409 here too - with its own name, so that the caller can tell "look at the row again"
 * from "already relayed" and "already cancelled".
 */
public class OutboxRowNotParkedException extends IllegalStateException {

  private final transient OffsetDateTime parkedOn;

  /**
   * @param outboxId the row
   * @param parkedOn since when the row is parked now, or {@code null} when it is not parked
   */
  public OutboxRowNotParkedException(long outboxId, OffsetDateTime parkedOn) {
    super(
        parkedOn == null
            ? "Outbox row %d is not parked any more - nothing cancelled".formatted(outboxId)
            : "Outbox row %d is parked since %s, not since the time given - nothing cancelled"
                .formatted(outboxId, parkedOn));
    this.parkedOn = parkedOn;
  }

  /** Since when the row is parked now; {@code null} when it is not parked. */
  public OffsetDateTime parkedOn() {
    return parkedOn;
  }
}
