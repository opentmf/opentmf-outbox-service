package org.opentmf.outbox.internal;

import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.data.jpa.repository.query.QueryEnhancerFactories;
import org.springframework.data.jpa.repository.query.QueryEnhancerSelector.DefaultQueryEnhancerSelector;
import org.springframework.data.jpa.repository.support.JpaRepositoryFactoryBean;

/**
 * Keeps an SQL parser on the application's class path away from the library's own native queries
 * (1.13.0). Spring Data JPA hands every native query of every repository to JSqlParser as soon as
 * that parser is present, whoever brought it, and refuses to create a repository with a query the
 * parser cannot read. What it reads depends on its version and even on the JVM's default locale:
 * 5.3 refuses {@code returning} under a Turkish one.
 *
 * <p>Spring Data parses a query to add a sort, a page or a count to it, and the library asks for
 * none of these. So {@link OutboxEventRepository} - and no other repository - gets the enhancer
 * Spring Data uses where the parser is absent. The application's repositories keep their own.
 *
 * <p>A context that creates the repository without the auto-configuration (a test slice) does not
 * have this; {@code OutboxNativeQueriesTests} therefore holds the queries to parsing as well.
 */
class OutboxRepositoryQueries implements BeanPostProcessor {

  /** Never the parser for a native query; for the others what Spring Data takes by itself. */
  private static final class WithoutParser extends DefaultQueryEnhancerSelector {

    WithoutParser() {
      super(QueryEnhancerFactories.fallback(), DefaultQueryEnhancerSelector.jpql());
    }
  }

  @Override
  public Object postProcessBeforeInitialization(Object bean, String beanName) {
    if (bean instanceof JpaRepositoryFactoryBean<?, ?, ?> factory
        && OutboxEventRepository.class.equals(factory.getObjectType())) {
      factory.setQueryEnhancerSelectorSource(new WithoutParser());
    }
    return bean;
  }
}
