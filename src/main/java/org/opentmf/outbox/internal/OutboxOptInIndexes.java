package org.opentmf.outbox.internal;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.opentmf.outbox.internal.OutboxEventRepository.TableIndex;

/**
 * Whether the indexes of the opt-in features stand (1.13.0): the four the claim and the gauges by
 * priority class read, and the one the count by name reads. A feature that is switched on runs
 * only while all of its indexes are there and valid - without them every claim by class would read
 * the whole backlog, and every count by name the whole table. Until then it WAITS and the relay
 * works as if it were switched off; nothing refuses a start for an index.
 *
 * <p>The first question looks; then every refresh of the gauges ({@code
 * opentmf.outbox.metrics-refresh}) looks again, so a feature goes over by itself once its indexes
 * stand - built by a changelog, by hand or by the service itself - and goes back when one is
 * dropped or rebuilt. One WARN says that a feature waits and for what, again only when that
 * changes; one INFO line that it runs; {@value #MISSING}, by {@code feature}, counts the indexes
 * that are missing or invalid. A look that fails changes nothing: the last answer stays, and
 * before the first answer a feature waits.
 *
 * <p>With no feature switched on there is no look, no statement and no gauge.
 *
 * <p>An index of the right name and of another shape - built by hand, mistyped - is named in one
 * warning. The priority classes run all the same: no order and no row depends on it, only a
 * claim's cost, and a comparison that proved wrong on another version of PostgreSQL must not
 * switch them off. The count by name waits: over another shape it would read the whole table, on
 * every pod at every refresh, up to its time limit and for no figure.
 */
@Slf4j
class OutboxOptInIndexes {

  static final String MISSING = "opentmf.outbox.indexes.missing";
  static final String TAG_FEATURE = "feature";

  /** What every index of the priority classes says of its rows. */
  private static final String LANE = "lane = 'CONCURRENT'";

  /**
   * An index as the changelog builds it, none of them unique: its columns in order - {@code
   * (expression)} for one that is no plain column - the first {@code keys} of them the key, and
   * what its condition says. Of the condition only these parts are looked for, whatever the case,
   * the white space and the parentheses: how PostgreSQL renders the rest may differ between its
   * versions. The argument order of the coalesce is one of them: the planner proves the condition
   * from the claim's text, and does not from another order.
   */
  private record Shape(String columns, int keys, List<String> where) {

    boolean fits(TableIndex found) {
      String condition = folded(found.getCondition());
      return columns.equals(found.getColumns())
          && keys == found.getKeys()
          && !found.getUniqueIndex()
          && where.stream()
              // the lane's column is rendered with a cast: its value tells
              .map(part -> part.equals(LANE) ? "= 'CONCURRENT'" : part)
              .allMatch(part -> condition.contains(folded(part)));
    }

    private static String folded(String text) {
      return text == null ? "" : text.toLowerCase(Locale.ROOT).replaceAll("[\\s()]", "");
    }
  }

  /** A feature with indexes of its own. */
  enum Feature {
    /** The claim and the gauges by priority class. */
    PRIORITY(
        "opentmf.outbox.priority.enabled is true",
        "the claim by priority class",
        "may read the whole backlog",
        "the relay claims without the classes and the gauges by class read NaN",
        "db/changelog/opentmf-outbox-priority.sql",
        false,
        priorityShapes()),
    /** The count of the waiting rows by name. */
    NAMES(
        "opentmf.outbox.names is set",
        "the count by name",
        "may read the whole table",
        "the gauges by name read NaN",
        "db/changelog/opentmf-outbox-names.sql",
        true,
        Map.of(
            "ix_outbox_names",
            new Shape(
                "aggregate_type, parked_on, next_attempt_on, claimed_until, release_at,"
                    + " created_on, lane, priority",
                8,
                List.of("coalesce(cancelled_on, relayed_on) is null"))));

    private final String switchedOn;
    private final String reader;
    private final String cost;
    private final String meanwhile;
    private final String changelog;
    private final boolean waitsForTheShape;
    private final Map<String, Shape> shapes;

    Feature(
        String switchedOn,
        String reader,
        String cost,
        String meanwhile,
        String changelog,
        boolean waitsForTheShape,
        Map<String, Shape> shapes) {
      this.switchedOn = switchedOn;
      this.reader = reader;
      this.cost = cost;
      this.meanwhile = meanwhile;
      this.changelog = changelog;
      this.waitsForTheShape = waitsForTheShape;
      this.shapes = shapes;
    }
  }

  /** What the last look found of a feature's indexes. */
  private record Found(List<String> missing, List<String> invalid, List<String> otherShape) {

    int count() {
      return missing.size() + invalid.size() + otherShape.size();
    }
  }

  private final OutboxEventRepository repository;
  private final Set<Feature> switchedOn;

  /** By feature, the last look's answer; no entry before the first one that succeeded. */
  private final Map<Feature, Found> found =
      Collections.synchronizedMap(new EnumMap<>(Feature.class));

  private volatile boolean looked;

  /** Registers one gauge for each feature that is switched on. */
  OutboxOptInIndexes(
      OutboxEventRepository repository, Collection<Feature> switchedOn, MeterRegistry registry) {
    this.repository = repository;
    this.switchedOn = Set.copyOf(switchedOn);
    for (Feature feature : this.switchedOn) {
      Gauge.builder(MISSING, this, indexes -> indexes.missing(feature))
          .tag(TAG_FEATURE, feature.name().toLowerCase(Locale.ROOT))
          .description(
              "Indexes a feature that is switched on waits for, missing or invalid - 0 = it runs")
          .register(registry);
    }
  }

  private double missing(Feature feature) {
    Found last = found.get(feature);
    return last == null ? Double.NaN : last.count();
  }

  /** Whether the feature may run: switched on, and nothing left to wait for. */
  boolean stand(Feature feature) {
    if (!switchedOn.contains(feature)) {
      return false;
    }
    if (!looked) {
      look();
    }
    Found last = found.get(feature);
    return last != null && last.count() == 0;
  }

  /** Reads the table's indexes again; nothing without a feature switched on. */
  synchronized void look() {
    if (switchedOn.isEmpty()) {
      return;
    }
    looked = true; // once is enough for the relay: a failed look is repeated by the next refresh
    try {
      Map<String, TableIndex> indexes =
          repository.findIndexes().stream()
              .collect(Collectors.toMap(TableIndex::getName, Function.identity()));
      for (Feature feature : switchedOn) {
        take(feature, indexes);
      }
    } catch (RuntimeException ex) { // nothing may leave: it would end the refresher for good
      log.warn("Outbox opt-in indexes not looked at - what the last look found stays", ex);
    }
  }

  private void take(Feature feature, Map<String, TableIndex> indexes) {
    List<String> missing = new ArrayList<>();
    List<String> invalid = new ArrayList<>();
    List<String> otherShape = new ArrayList<>();
    feature.shapes.forEach(
        (name, shape) -> {
          TableIndex index = indexes.get(name);
          if (index == null) {
            missing.add(name);
          } else if (!index.getValid()) {
            invalid.add(name);
          } else if (feature.waitsForTheShape && !shape.fits(index)) {
            otherShape.add(name);
          }
        });
    Found now = new Found(missing, invalid, otherShape);
    if (now.equals(found.put(feature, now))) {
      return; // nothing new to say
    }
    if (now.count() > 0) {
      log.warn(
          "{}, and the outbox table lacks an index {} reads - missing: {}, invalid: {}, of another"
              + " shape: {}. Until it stands, {}; this pod looks again at every"
              + " opentmf.outbox.metrics-refresh and goes over by itself. {} builds it. An invalid"
              + " index is still being built, or its build failed: only when"
              + " pg_stat_progress_create_index shows no build, drop it and build it again.",
          feature.switchedOn,
          feature.reader,
          now.missing(),
          now.invalid(),
          now.otherShape(),
          feature.meanwhile,
          feature.changelog);
    } else {
      log.info("{}, and its indexes stand: {} runs", feature.switchedOn, feature.reader);
    }
    feature.shapes.forEach((name, shape) -> warnOfAnotherShape(feature, name, indexes.get(name)));
  }

  private static void warnOfAnotherShape(Feature feature, String name, TableIndex index) {
    Shape shape = feature.shapes.get(name);
    if (index != null && index.getValid() && !shape.fits(index)) {
      log.warn(
          "Outbox index {} differs from the library's, and {} {}. Found: {}. {} builds: columns {}"
              + " (the first {} are the key), not unique, only the rows where {}. Drop it and"
              + " build it with the changelog's statement.",
          name,
          feature.reader,
          feature.cost,
          // one line of it; null for an index dropped during the look
          String.valueOf(index.getDefinition()).replaceAll("\\s+", " "),
          feature.changelog,
          shape.columns(),
          shape.keys(),
          String.join(" and ", shape.where()));
    }
  }

  private static Map<String, Shape> priorityShapes() {
    Map<String, Shape> shapes = new LinkedHashMap<>();
    shapes.put(
        "ix_outbox_priority_keyed",
        new Shape(
            "(expression), ordering_key, id, priority",
            3,
            List.of(
                LANE,
                "ordering_key is not null",
                "coalesce(parked_on, cancelled_on, relayed_on) is null")));
    shapes.put(
        "ix_outbox_priority_unkeyed",
        new Shape(
            "(expression), id, priority",
            2,
            List.of(
                LANE,
                "ordering_key is null",
                "coalesce(parked_on, cancelled_on, relayed_on) is null")));
    shapes.put(
        "ix_outbox_priority_since",
        new Shape(
            "(expression), (expression)",
            2,
            List.of(LANE, "coalesce(cancelled_on, parked_on, relayed_on) is null")));
    shapes.put(
        "ix_outbox_priority_parked",
        new Shape(
            "priority",
            1,
            List.of(
                LANE, "parked_on is not null", "relayed_on is null", "cancelled_on is null")));
    return Collections.unmodifiableMap(shapes);
  }
}
