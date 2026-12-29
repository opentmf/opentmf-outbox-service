package org.opentmf.outbox.internal;

import jakarta.persistence.EntityManager;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.opentmf.outbox.OutboxEvent;
import org.springframework.beans.factory.NoSuchBeanDefinitionException;

/**
 * Reads a locked row AGAIN, so that an ops action judges what the database holds under the lock
 * (1.14.0). A query that locks a row the persistence context has already loaded gives back the
 * loaded object with its old values: in a transaction that listed or inspected the row first, the
 * lock alone says nothing about what happened since.
 *
 * <p>What the transaction itself wrote to the row is not lost: the locking query flushes it first.
 *
 * <p>With several persistence units the row belongs to one of their entity managers, the one that
 * loaded it - asked by {@link EntityManager#contains}, so an application that maps the outbox in
 * two of them (a read replica beside the primary) needs to configure nothing. When none holds the
 * row the action fails: it never goes by the old values in silence.
 */
@FunctionalInterface
public interface OutboxRowRefresh {

  /** Leaves the row as it was loaded: a service made by hand, without an entity manager. */
  OutboxRowRefresh NONE = locked -> locked;

  /** The row, its values those of the database now. */
  OutboxEvent readAgain(OutboxEvent locked);

  /** Reads the row again through the one of the application's entity managers that holds it. */
  static OutboxRowRefresh through(Supplier<Stream<EntityManager>> entityManagers) {
    return locked -> {
      List<EntityManager> all = entityManagers.get().toList();
      EntityManager holder =
          all.stream()
              .filter(each -> all.size() == 1 || holds(each, locked))
              .findFirst()
              .orElseThrow(
                  () ->
                      new NoSuchBeanDefinitionException(
                          EntityManager.class,
                          "none of the application's %d entity managers holds the outbox row"
                              .formatted(all.size())));
      holder.refresh(locked);
      return locked;
    };
  }

  private static boolean holds(EntityManager entityManager, OutboxEvent row) {
    try {
      return entityManager.contains(row);
    } catch (IllegalArgumentException ex) { // a persistence unit that does not map the outbox
      return false;
    }
  }
}
