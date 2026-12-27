package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.data.jpa.repository.Query;

/**
 * Every native query of the repository is one that JSqlParser can read: Spring Data JPA parses them
 * all when an application has that parser, and a query it cannot read stops the application's
 * start. {@link OutboxRepositoryQueries} keeps the parser away from them; this holds for a context
 * that does not have it. The parsers are no dependency of the library: the build copies the two
 * versions an application of this Spring Data line meets to {@code target/jsqlparser}.
 *
 * <p>Version 5.3 under a Turkish locale is left out: it refuses {@code returning}, which the
 * bookings have used since before 1.13.0. {@code OutboxBesideJSqlParserIT} starts there.
 */
class OutboxNativeQueriesTests {

  private static final Path PARSERS = Path.of("target", "jsqlparser");

  @ParameterizedTest
  @CsvSource({"5.4, en-US", "5.4, tr-TR", "5.3, en-US"})
  void everyNativeQuery_isReadByTheParser(String version, String locale) throws Exception {
    Path jar = PARSERS.resolve("jsqlparser-" + version + ".jar");
    assertThat(Files.exists(jar)).as("%s: mvn generate-test-resources copies it", jar).isTrue();
    Map<String, String> natives = nativeQueries();
    assertThat(natives)
        .as("the repository's native queries - a new one is counted here")
        .hasSize(31)
        .containsKeys("claimByPriority", "claimConcurrent", "findIndexes", "countOpenByKind");

    Locale before = Locale.getDefault();
    Locale.setDefault(Locale.forLanguageTag(locale));
    try (URLClassLoader parser =
        new URLClassLoader(
            new URL[] {jar.toUri().toURL()}, ClassLoader.getPlatformClassLoader())) {
      Method parse =
          parser
              .loadClass("net.sf.jsqlparser.parser.CCJSqlParserUtil")
              .getMethod("parse", String.class);
      natives.forEach(
          (name, sql) ->
              assertThatCode(() -> call(parse, sql))
                  .as("JSqlParser %s, %s: %s", version, locale, name)
                  .doesNotThrowAnyException());
    } finally {
      Locale.setDefault(before);
    }
  }

  /**
   * By method, as Spring Data reads them: the MERGED {@link Query}, which a {@code @NativeQuery}
   * carries too - a look for the annotation itself passes over those.
   */
  private static Map<String, String> nativeQueries() {
    Map<String, String> natives = new TreeMap<>();
    for (Method each : OutboxEventRepository.class.getDeclaredMethods()) {
      Query query = AnnotatedElementUtils.findMergedAnnotation(each, Query.class);
      if (query != null && query.nativeQuery()) {
        natives.put(each.getName(), query.value());
      }
    }
    return natives;
  }

  private static void call(Method parse, String sql) throws Throwable {
    try {
      parse.invoke(null, sql);
    } catch (InvocationTargetException ex) {
      throw ex.getCause();
    }
  }
}
