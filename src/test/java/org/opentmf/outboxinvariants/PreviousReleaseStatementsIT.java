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
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.data.jpa.repository.Query;

/**
 * THE STATEMENTS ARE THOSE OF THE PREVIOUS RELEASE, text for text. The released jar of {@code
 * previous-release.version} is read beside this build's classes: every statement constant of the
 * claims, the gauges, the prune, the unpark and the look at the indexes is the same string, none
 * added and none removed, and every query of the repository that the previous release had is still
 * there with the same text. So a service that takes this version and sets no new property sends
 * PostgreSQL what it sent before.
 *
 * <p>A release that changes one of these statements on purpose names it here, with its reason.
 * 1.14.0 changes one pair, the count by name ({@code OutboxNameGaugeSql}, sent only with {@code
 * opentmf.outbox.names} set): it gives the lane as well, for the gauges by name and lane. The lane
 * is all that differs, and this holds that too.
 */
class PreviousReleaseStatementsIT {

  private static final List<String> STATEMENTS =
      List.of(
          "org.opentmf.outbox.internal.OutboxClaimSql",
          "org.opentmf.outbox.internal.OutboxGaugeSql",
          "org.opentmf.outbox.internal.OutboxIndexSql",
          "org.opentmf.outbox.internal.OutboxPriorityClaimSql",
          "org.opentmf.outbox.internal.OutboxPriorityGaugeSql",
          "org.opentmf.outbox.internal.OutboxPruneSql",
          "org.opentmf.outbox.internal.OutboxSkippingClaimSql",
          "org.opentmf.outbox.internal.OutboxUnparkSql");

  private static final String BY_NAME = "org.opentmf.outbox.internal.OutboxNameGaugeSql";

  /** The queries of the count by name, the ones this release changes. */
  private static final String CHANGED = "^countOpenByKind(AndClass)?\\(";

  /**
   * What this release adds: the count of the parked rows by receiver, sent only while {@code
   * opentmf.outbox.receivers} names one ({@code OutboxMetersStayIT} counts the statements).
   */
  private static final String ADDED = "^countParkedByReceiver\\(";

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

  /** A count by name with what this release put in taken out again: the lane, nothing else. */
  private static String withoutTheLane(String sql) {
    return sql.replaceFirst(" *(case when lane = [^\n]*|cast\\(null as varchar\\)) as lane,\n", "")
        .replaceFirst("group by 1, 3$", "group by 1");
  }

  @Test
  void theCountByName_isThatOfThePreviousRelease_butForTheLane() throws Exception {
    try (PreviousRelease previous = previousRelease()) {
      Map<String, String> then = constants(previous.loadClass(BY_NAME));
      Map<String, String> now = constants(Class.forName(BY_NAME));
      assertThat(then).as("the previous release's counts by name").hasSize(2);
      assertThat(now).as("changed on purpose").isNotEqualTo(then);
      now.replaceAll((name, sql) -> withoutTheLane(sql));
      assertThat(now).isEqualTo(then);
    }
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
      Map<String, String> after = queries(now);
      after.replaceAll(
          (method, sql) ->
              Pattern.compile(CHANGED).matcher(method).find() ? withoutTheLane(sql) : sql);
      assertThat(after)
          .as("every query the previous release ran, unchanged but for the lane of the names")
          .containsAllEntriesOf(before);
      assertThat(after.keySet())
          .as("what this release adds runs with an opt-in")
          .filteredOn(method -> !before.containsKey(method))
          .allSatisfy(method -> assertThat(method).containsPattern(ADDED));
    }
  }
}
