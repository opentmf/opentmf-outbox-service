package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.opentmf.outbox.OutboxEvent;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.query.DeclaredQuery;
import org.springframework.data.jpa.repository.query.QueryEnhancerFactories;
import org.springframework.data.jpa.repository.query.QueryEnhancerSelector;
import org.springframework.data.jpa.repository.support.JpaRepositoryFactoryBean;
import org.springframework.test.util.ReflectionTestUtils;

/** Which repository is kept from the parser: the library's own, and no other. */
class OutboxRepositoryQueriesTests {

  /** A repository of the application. */
  interface OfTheApplication extends JpaRepository<OutboxEvent, Long> {}

  private final OutboxRepositoryQueries processor = new OutboxRepositoryQueries();

  @SuppressWarnings("unchecked")
  private static Function<BeanFactory, QueryEnhancerSelector> selectorOf(Object factory) {
    return (Function<BeanFactory, QueryEnhancerSelector>)
        ReflectionTestUtils.getField(factory, "queryEnhancerSelectorSource");
  }

  @Test
  void theLibrarysRepository_neverUsesTheParserForANativeQuery() {
    var factory = new JpaRepositoryFactoryBean<>(OutboxEventRepository.class);

    assertThat(processor.postProcessBeforeInitialization(factory, "outbox")).isSameAs(factory);

    QueryEnhancerSelector selector = selectorOf(factory).apply(null);
    assertThat(selector.select(DeclaredQuery.nativeQuery("select 1")))
        .isSameAs(QueryEnhancerFactories.fallback());
    assertThat(selector.select(DeclaredQuery.jpqlQuery("select e from OutboxEvent e")))
        .isSameAs(QueryEnhancerFactories.hql());
  }

  @Test
  void anotherRepository_andAnyOtherBean_areLeftAsTheyAre() {
    var factory = new JpaRepositoryFactoryBean<>(OfTheApplication.class);

    assertThat(processor.postProcessBeforeInitialization(factory, "theirs")).isSameAs(factory);
    assertThat(selectorOf(factory)).isNull();
    assertThat(processor.postProcessBeforeInitialization("a bean", "other")).isEqualTo("a bean");
  }
}
