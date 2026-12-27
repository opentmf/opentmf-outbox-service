package org.opentmf.outboxinvariants;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.data.jpa.repository.Query;

/**
 * THE STATEMENTS OF THE RELAY WITHOUT PRIORITY CLASSES ARE THOSE OF THE PREVIOUS RELEASE, text for
 * text. The released jar of {@code previous-release.version} is read beside this build's classes:
 * every statement constant of the claim, the gauges, the prune and the unpark is the same string,
 * none added and none removed, and every query of the repository that the previous release had is
 * still there with the same text. So a service that takes this version and leaves {@code
 * opentmf.outbox.priority.enabled} off sends PostgreSQL what it sent before: the classes are read
 * by statements of their own ({@code OutboxPriorityClaimSql}, {@code OutboxPriorityGaugeSql}),
 * which run only with the switch on ({@code OutboxRelayWorkerTests}, and PostgreSQL's own log in
 * {@code OutboxLaneBookingStatementsIT}).
 *
 * <p>A release that changes one of these statements on purpose names it here, with its reason.
 */
class PreviousReleaseStatementsIT {

  private static final List<String> STATEMENTS =
      List.of(
          "org.opentmf.outbox.internal.OutboxClaimSql",
          "org.opentmf.outbox.internal.OutboxGaugeSql",
          "org.opentmf.outbox.internal.OutboxPruneSql",
          "org.opentmf.outbox.internal.OutboxUnparkSql");

  /**
   * What this release adds: the claims and gauges by priority class; the claims of a pod that
   * leaves rows; and, asked for only while its feature is switched on ({@code
   * OutboxOptInIndexesTests}, {@code OutboxNameMetricsTests}), the count by name and the look at
   * the indexes.
   */
  private static final String ADDED =
      "ByPriority|ByClass|PastSkipped|^countOpenByKind(AndClass)?\\(|^findIndexes\\(";

  private static final String REPOSITORY = "org.opentmf.outbox.internal.OutboxEventRepository";

  /** The released jar first for the library's own classes; everything else is this build's. */
  private static final class PreviousRelease extends URLClassLoader {

    PreviousRelease(URL jar) {
      super(new URL[] {jar}, PreviousReleaseStatementsIT.class.getClassLoader());
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
      synchronized (getClassLoadingLock(name)) {
        Class<?> loaded = findLoadedClass(name);
        if (loaded == null && name.startsWith("org.opentmf.outbox.")) {
          loaded = findResource(name.replace('.', '/') + ".class") == null ? null : findClass(name);
        }
        if (loaded == null) {
          return super.loadClass(name, resolve);
        }
        if (resolve) {
          resolveClass(loaded);
        }
        return loaded;
      }
    }
  }

  private static PreviousRelease previousRelease() throws Exception {
    String jar = System.getProperty(Scenario.PREVIOUS_RELEASE_JAR);
    assertThat(jar)
        .as("-D%s: the invariants profile copies the released jar", Scenario.PREVIOUS_RELEASE_JAR)
        .isNotNull();
    File file = new File(jar);
    assertThat(file).as("the released jar").isFile();
    return new PreviousRelease(file.toURI().toURL());
  }

  /** Every static String of a statement class, by its name. */
  private static Map<String, String> constants(Class<?> statements) throws Exception {
    Map<String, String> byName = new TreeMap<>();
    for (Field field : statements.getDeclaredFields()) {
      if (Modifier.isStatic(field.getModifiers()) && field.getType() == String.class) {
        field.setAccessible(true);
        byName.put(field.getName(), (String) field.get(null));
      }
    }
    return byName;
  }

  /** Every method of a repository with its query: the text, and whether it is native. */
  private static Map<String, String> queries(Class<?> repository) {
    Map<String, String> byMethod = new TreeMap<>();
    for (Method method : repository.getDeclaredMethods()) {
      // @NativeQuery is a @Query: the merged annotation carries its text and "native"
      Query query = AnnotatedElementUtils.findMergedAnnotation(method, Query.class);
      String signature =
          method.getName()
              + Arrays.stream(method.getParameterTypes())
                  .map(Class::getName)
                  .collect(Collectors.joining(", ", "(", ")"));
      byMethod.put(
          signature,
          query == null
              ? "derived from the method's name"
              : (query.nativeQuery() ? "native: " : "jpql: ") + query.value());
    }
    return byMethod;
  }

  @Test
  void theStatementConstants_areThoseOfThePreviousRelease_textForText() throws Exception {
    try (PreviousRelease previous = previousRelease()) {
      for (String name : STATEMENTS) {
        Class<?> then = previous.loadClass(name);
        Class<?> now = Class.forName(name);
        assertThat(then).as("%s is read from the released jar", name).isNotSameAs(now);
        assertThat(constants(then)).as("%s of the previous release", name).isNotEmpty();
        assertThat(constants(now))
            .as("%s: the same statements, none changed, added or removed", name)
            .isEqualTo(constants(then));
      }
    }
  }

  @Test
  void everyQueryOfThePreviousReleasesRepository_isStillThere_textForText() throws Exception {
    try (PreviousRelease previous = previousRelease()) {
      Class<?> then = previous.loadClass(REPOSITORY);
      Class<?> now = Class.forName(REPOSITORY);
      assertThat(then).as("the repository is read from the released jar").isNotSameAs(now);
      Map<String, String> before = queries(then);
      assertThat(before).as("the queries of the previous release").hasSizeGreaterThan(10);
      assertThat(queries(now))
          .as("every query the previous release ran, unchanged")
          .containsAllEntriesOf(before);
      assertThat(queries(now).keySet())
          .as("what this release adds runs with an opt-in, or only while the pod leaves rows")
          .filteredOn(method -> !before.containsKey(method))
          .allSatisfy(method -> assertThat(method).containsPattern(ADDED));
    }
  }
}
