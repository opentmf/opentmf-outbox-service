package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.opentmf.outbox.internal.OutboxEventRepository.LaneCounts;
import org.opentmf.outbox.internal.OutboxEventRepository.LaneSince;
import org.opentmf.outbox.internal.OutboxEventRepository.TableIndex;
import org.opentmf.outbox.internal.OutboxOptInIndexes.Feature;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

/**
 * When a feature with indexes of its own waits and when it runs; {@code OutboxOptInIndexesIT} has
 * the same over a real table.
 */
@ExtendWith(OutputCaptureExtension.class)
class OutboxOptInIndexesTests {

  private static final String WAITS = "opentmf.outbox.names is set, and the outbox table lacks";
  private static final String RUNS = "opentmf.outbox.names is set, and its indexes stand";

  private final OutboxEventRepository repository = mock(OutboxEventRepository.class);
  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

  private OutboxOptInIndexes with(Feature... switchedOn) {
    return new OutboxOptInIndexes(repository, List.of(switchedOn), registry);
  }

  private static TableIndex namesIndex(boolean valid, String columns) {
    TableIndex index = mock(TableIndex.class);
    when(index.getName()).thenReturn("ix_outbox_names");
    when(index.getValid()).thenReturn(valid);
    when(index.getColumns()).thenReturn(columns);
    when(index.getKeys()).thenReturn(8);
    when(index.getCondition()).thenReturn("(COALESCE(cancelled_on, relayed_on) IS NULL)");
    when(index.getDefinition()).thenReturn("CREATE INDEX\n  as found");
    return index;
  }

  private static TableIndex namesIndex(boolean valid) {
    return namesIndex(
        valid,
        "aggregate_type, parked_on, next_attempt_on, claimed_until, release_at, created_on, lane,"
            + " priority");
  }

  private double missing(String feature) {
    return registry
        .get(OutboxOptInIndexes.MISSING)
        .tag(OutboxOptInIndexes.TAG_FEATURE, feature)
        .gauge()
        .value();
  }

  private static long count(CapturedOutput output, String text) {
    return output.toString().lines().filter(line -> line.contains(text)).count();
  }

  @Test
  void withNoFeatureSwitchedOn_theDatabaseIsNeverAsked_andNoGaugeExists() {
    OutboxOptInIndexes indexes = with();

    indexes.look();

    assertThat(indexes.stand(Feature.PRIORITY)).isFalse();
    assertThat(indexes.stand(Feature.NAMES)).isFalse();
    verifyNoInteractions(repository);
    assertThat(registry.getMeters()).isEmpty();
  }

  @Test
  void theFirstQuestionLooks_andTheNextOnesDoNot() {
    TableIndex index = namesIndex(true);
    when(repository.findIndexes()).thenReturn(List.of(index));
    OutboxOptInIndexes indexes = with(Feature.NAMES);
    verify(repository, never()).findIndexes();
    assertThat(missing("names")).as("not known yet").isNaN();

    assertThat(indexes.stand(Feature.NAMES)).isTrue();
    assertThat(indexes.stand(Feature.NAMES)).isTrue();

    verify(repository, times(1)).findIndexes();
    assertThat(missing("names")).isZero();
  }

  @Test
  void aFeatureWaits_goesOver_andGoesBack_sayingEachChangeOnce(CapturedOutput output) {
    TableIndex invalid = namesIndex(false);
    TableIndex valid = namesIndex(true);
    when(repository.findIndexes())
        .thenReturn(List.of())
        .thenReturn(List.of())
        .thenReturn(List.of(invalid))
        .thenReturn(List.of(valid))
        .thenReturn(List.of(valid))
        .thenReturn(List.of());
    OutboxOptInIndexes indexes = with(Feature.NAMES);

    assertThat(indexes.stand(Feature.NAMES)).isFalse();
    indexes.look();
    assertThat(count(output, WAITS)).isEqualTo(1);
    indexes.look(); // there, and invalid: another thing to say
    assertThat(count(output, WAITS)).isEqualTo(2);
    assertThat(output).contains("missing: [], invalid: [ix_outbox_names]");
    assertThat(indexes.stand(Feature.NAMES)).isFalse();
    assertThat(missing("names")).isEqualTo(1);

    indexes.look();
    indexes.look();
    assertThat(indexes.stand(Feature.NAMES)).isTrue();
    assertThat(count(output, RUNS)).isEqualTo(1);
    assertThat(missing("names")).isZero();

    indexes.look();
    assertThat(indexes.stand(Feature.NAMES)).isFalse();
    assertThat(count(output, WAITS)).isEqualTo(3);
  }

  @Test
  void aLookThatFails_leavesTheLastAnswer_andBeforeTheFirstOneAFeatureWaits() {
    TableIndex index = namesIndex(true);
    when(repository.findIndexes())
        .thenThrow(new IllegalStateException("no answer"))
        .thenReturn(List.of(index))
        .thenThrow(new IllegalStateException("no answer"));
    OutboxOptInIndexes indexes = with(Feature.NAMES);

    assertThat(indexes.stand(Feature.NAMES)).isFalse();
    assertThat(indexes.stand(Feature.NAMES)).as("asked again: no second look").isFalse();
    verify(repository, times(1)).findIndexes();
    assertThat(missing("names")).isNaN();

    indexes.look();
    assertThat(indexes.stand(Feature.NAMES)).isTrue();
    indexes.look();
    assertThat(indexes.stand(Feature.NAMES)).isTrue();
  }

  @Test
  void theNamesWaitForTheRightShape_andAnotherOneIsNamedOnce(CapturedOutput output) {
    TableIndex index = namesIndex(true, "aggregate_type");
    when(repository.findIndexes()).thenReturn(List.of(index));
    OutboxOptInIndexes indexes = with(Feature.NAMES);

    indexes.look();
    indexes.look();

    assertThat(indexes.stand(Feature.NAMES)).isFalse();
    assertThat(missing("names")).isEqualTo(1);
    assertThat(count(output, "invalid: [], of another shape: [ix_outbox_names]")).isEqualTo(1);
    assertThat(count(output, "Outbox index ix_outbox_names differs from the library's"))
        .isEqualTo(1);
    assertThat(output).contains("CREATE INDEX as found");
  }

  private static TableIndex classIndex(String name, String columns, int keys, String condition) {
    TableIndex index = mock(TableIndex.class);
    when(index.getName()).thenReturn("ix_outbox_priority_" + name);
    when(index.getValid()).thenReturn(true);
    when(index.getColumns()).thenReturn(columns);
    when(index.getKeys()).thenReturn(keys);
    when(index.getCondition()).thenReturn(condition);
    return index;
  }

  /** The four as PostgreSQL 18 renders them; the last one's lane is the argument. */
  private static List<TableIndex> classIndexes(String laneOfTheLast) {
    String lane = "(((lane)::text = 'CONCURRENT'::text) AND ";
    String open = "(COALESCE(parked_on, cancelled_on, relayed_on) IS NULL))";
    return List.of(
        classIndex(
            "keyed",
            "(expression), ordering_key, id, priority",
            3,
            lane + "(ordering_key IS NOT NULL) AND " + open),
        classIndex(
            "unkeyed",
            "(expression), id, priority",
            2,
            lane + "(ordering_key IS NULL) AND " + open),
        classIndex(
            "since",
            "(expression), (expression)",
            2,
            lane + "(COALESCE(cancelled_on, parked_on, relayed_on) IS NULL))"),
        classIndex(
            "parked",
            "priority",
            1,
            "(((lane)::text = '"
                + laneOfTheLast
                + "'::text) AND (parked_on IS NOT NULL) AND (relayed_on IS NULL)"
                + " AND (cancelled_on IS NULL))"));
  }

  @Test
  void theLibrarysOwnClassIndexes_areTakenAsTheyAreRendered(CapturedOutput output) {
    List<TableIndex> own = classIndexes("CONCURRENT");
    when(repository.findIndexes()).thenReturn(own);
    OutboxOptInIndexes indexes = with(Feature.PRIORITY);

    indexes.look();

    assertThat(indexes.stand(Feature.PRIORITY)).isTrue();
    assertThat(count(output, "differs from the library's")).isZero();
  }

  @Test
  void aConditionThatDiffers_isNamed_andOnlyThatIndex(CapturedOutput output) {
    List<TableIndex> mistyped = classIndexes("ORDERED");
    when(repository.findIndexes()).thenReturn(mistyped);

    with(Feature.PRIORITY).look();

    assertThat(count(output, "differs from the library's")).isEqualTo(1);
    assertThat(output).contains("Outbox index ix_outbox_priority_parked differs");
  }

  /** Not proven on every PostgreSQL that the comparison is right: it never switches them off. */
  @Test
  void theClassesRun_overAnotherShape(CapturedOutput output) {
    List<TableIndex> found = new ArrayList<>();
    for (String name : List.of("keyed", "unkeyed", "since", "parked")) {
      TableIndex index = mock(TableIndex.class);
      when(index.getName()).thenReturn("ix_outbox_priority_" + name);
      when(index.getValid()).thenReturn(true);
      found.add(index); // no columns, no definition: dropped while it was looked at
    }
    when(repository.findIndexes()).thenReturn(found);
    OutboxOptInIndexes indexes = with(Feature.PRIORITY);

    indexes.look();

    assertThat(indexes.stand(Feature.PRIORITY)).isTrue();
    assertThat(missing("priority")).isZero();
    assertThat(count(output, "differs from the library's")).isEqualTo(4);
  }

  /** A look that breaks on what it found: nothing leaves, or the refresher would end for good. */
  @Test
  void anAnswerThatCannotBeRead_leavesTheLastAnswer() {
    TableIndex good = namesIndex(true);
    TableIndex bad = mock(TableIndex.class);
    when(bad.getName()).thenReturn("ix_outbox_names");
    when(bad.getValid()).thenThrow(new IllegalStateException("cannot be read"));
    when(repository.findIndexes()).thenReturn(List.of(good)).thenReturn(List.of(bad));
    OutboxOptInIndexes indexes = with(Feature.NAMES);

    indexes.look();
    indexes.look();

    assertThat(indexes.stand(Feature.NAMES)).isTrue();
  }

  @Test
  void eachFeature_isJudgedByItsOwnIndexes() {
    TableIndex index = namesIndex(true);
    when(repository.findIndexes()).thenReturn(List.of(index));
    OutboxOptInIndexes indexes = with(Feature.NAMES, Feature.PRIORITY);

    assertThat(indexes.stand(Feature.NAMES)).isTrue();
    assertThat(indexes.stand(Feature.PRIORITY)).isFalse();
    assertThat(missing("priority")).isEqualTo(4);
  }

  /** The gauges' refresh looks first, and reads nothing whose index does not stand. */
  @Test
  void aRefresh_readsTheClassesAndTheNames_onlyWhileTheirIndexesStand() {
    LaneCounts none = mock(LaneCounts.class);
    when(repository.countOpenNotParked()).thenReturn(none);
    when(repository.countParked()).thenReturn(none);
    when(repository.countInFlight(any())).thenReturn(none);
    LaneSince never = mock(LaneSince.class);
    when(repository.findOldestOpenSince()).thenReturn(never);
    when(repository.findIndexes()).thenReturn(List.of());
    OutboxMetrics metrics = new OutboxMetrics(registry, repository, Duration.ofSeconds(15));
    OutboxNameMetrics names = mock(OutboxNameMetrics.class);
    metrics.byPriorityClass();
    metrics.byName(names);
    metrics.lookAt(with(Feature.NAMES, Feature.PRIORITY));

    metrics.refresh();

    verify(names).unknown();
    verify(names, never()).refresh();
    verify(repository, never()).countParkedByClass();
    assertThat(
            registry
                .get(OutboxMetrics.PENDING)
                .tag(OutboxMetrics.TAG_LANE, "ordered")
                .gauge()
                .value())
        .isZero();

    TableIndex index = namesIndex(true);
    when(repository.findIndexes()).thenReturn(List.of(index));
    metrics.refresh();
    verify(names).refresh();
    verify(repository, never()).countParkedByClass();
  }
}
