package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.persistence.EntityManager;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.opentmf.outbox.OutboxEvent;
import org.springframework.beans.factory.NoSuchBeanDefinitionException;

/** The second look at a locked row goes through the entity manager that holds it. */
class OutboxRowRefreshTests {

  private final OutboxEvent row = new OutboxEvent();
  private final EntityManager first = mock(EntityManager.class);
  private final EntityManager second = mock(EntityManager.class);

  @Test
  void theOnlyEntityManager_readsTheRowAgain_unasked() {
    assertThat(OutboxRowRefresh.through(() -> Stream.of(first)).readAgain(row)).isSameAs(row);

    verify(first).refresh(row);
    verify(first, never()).contains(any());
  }

  /** Both map the outbox - a primary and its replica, say: the one that loaded the row. */
  @Test
  void ofSeveral_theOneThatHoldsTheRow_readsItAgain() {
    when(second.contains(row)).thenReturn(true);

    OutboxRowRefresh.through(() -> Stream.of(first, second)).readAgain(row);

    verify(second).refresh(row);
    verify(first, never()).refresh(any());
  }

  @Test
  void aPersistenceUnitThatDoesNotKnowTheOutbox_isPassedOver() {
    when(first.contains(row)).thenThrow(new IllegalArgumentException("Not an entity"));
    when(second.contains(row)).thenReturn(true);

    OutboxRowRefresh.through(() -> Stream.of(first, second)).readAgain(row);

    verify(second).refresh(row);
  }

  /** Neither the 404 nor the 409 of an ops action: it says nothing about the row. */
  @Test
  void whenNoneHoldsTheRow_theActionFails_andNeverGoesByTheOldValues() {
    OutboxRowRefresh ofNone = OutboxRowRefresh.through(Stream::empty);
    assertThatExceptionOfType(NoSuchBeanDefinitionException.class)
        .isThrownBy(() -> ofNone.readAgain(row))
        .withMessageContaining("none of the application's 0 entity managers");

    OutboxRowRefresh ofStrangers = OutboxRowRefresh.through(() -> Stream.of(first, second));
    assertThatExceptionOfType(NoSuchBeanDefinitionException.class)
        .isThrownBy(() -> ofStrangers.readAgain(row));
    verify(first, never()).refresh(any());
    verify(second, never()).refresh(any());
  }

  @Test
  void aServiceMadeByHand_leavesTheRowAsItWasLoaded() {
    assertThat(OutboxRowRefresh.NONE.readAgain(row)).isSameAs(row);
  }
}
