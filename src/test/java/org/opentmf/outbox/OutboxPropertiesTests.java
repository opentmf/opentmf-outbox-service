package org.opentmf.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

/** The cross-field rules: the ORDERED lease and the Kafka lease must outlast a Kafka send. */
class OutboxPropertiesTests {

  private static final Validator VALIDATOR =
      Validation.buildDefaultValidatorFactory().getValidator();

  @Test
  void theDefaults_holdTheRule() {
    OutboxProperties properties = new OutboxProperties();

    assertThat(properties.isOrderedLeaseLongerThanSendTimeout()).isTrue();
    assertThat(properties.getOrdered().getLease()).isEqualTo(Duration.ofSeconds(15));
    assertThat(properties.getLease()).isEqualTo(Duration.ofMinutes(2));
    assertThat(properties.getConcurrent().getMaxInFlight()).isEqualTo(8);
    assertThat(properties.getConcurrent().getKeyRun()).isEqualTo(8);
    // 1.5.0: the Kafka publisher stays ORDERED unless told otherwise
    assertThat(properties.isKafkaLeaseLongerThanSendTimeout()).isTrue();
    assertThat(properties.getKafka().getLane()).isEqualTo(OutboxPublisher.Lane.ORDERED);
    assertThat(properties.getKafka().getOrderingKey())
        .isEqualTo(OutboxProperties.KafkaOrderingKey.AGGREGATE_ID);
    assertThat(properties.getKafka().getLease()).isEqualTo(Duration.ofSeconds(15));
  }

  @Test
  void aKafkaLeaseNotLongerThanTheSendTimeout_breaksTheRule() {
    OutboxProperties properties = new OutboxProperties();
    properties.getKafka().setLease(Duration.ofSeconds(10)); // == send-timeout

    assertThat(properties.isKafkaLeaseLongerThanSendTimeout()).isFalse();

    properties.getKafka().setLease(null); // left to its own @NotNull
    assertThat(properties.isKafkaLeaseLongerThanSendTimeout()).isTrue();
    properties.getKafka().setLease(Duration.ofSeconds(11));
    properties.setSendTimeout(null);
    assertThat(properties.isKafkaLeaseLongerThanSendTimeout()).isTrue();
  }

  @Test
  void anOrderedLeaseNotLongerThanTheSendTimeout_breaksTheRule() {
    OutboxProperties properties = new OutboxProperties();
    properties.getOrdered().setLease(Duration.ofSeconds(10)); // == send-timeout

    assertThat(properties.isOrderedLeaseLongerThanSendTimeout()).isFalse();

    properties.getOrdered().setLease(Duration.ofSeconds(5));
    assertThat(properties.isOrderedLeaseLongerThanSendTimeout()).isFalse();
  }

  /**
   * 1.9.0: the plain HTTP client's read timeout - derived below the send bound, or set below it;
   * 1.12.0: the derived one leaves room for the connect, whose default scales with a short bound.
   */
  @Test
  void theHttpReadTimeout_isDerivedBelowTheSendBound_orSetBelowIt() {
    OutboxProperties properties = new OutboxProperties();
    assertThat(properties.sendBound()).isEqualTo(Duration.ofMinutes(2)); // lease 2 min > 10 s
    assertThat(properties.getHttp().getConnectTimeout()).isNull(); // unset: derived
    assertThat(properties.httpConnectTimeout()).isEqualTo(Duration.ofSeconds(10));
    // less the connect and a tenth: 120 - 10 - 12 (108 s up to 1.11.0)
    assertThat(properties.httpReadTimeout()).isEqualTo(Duration.ofSeconds(98));
    assertThat(properties.isHttpReadTimeoutWithinTheSendBound()).isTrue();
    assertThat(properties.isHttpConnectTimeoutPositive()).isTrue();
    assertThat(properties.getHttpTimeoutsBeyondTheSendBound()).isNull();

    properties.setLease(Duration.ofSeconds(5));
    properties.setSendTimeout(Duration.ofSeconds(2));
    assertThat(properties.sendBound()).isEqualTo(Duration.ofSeconds(5));
    assertThat(properties.httpConnectTimeout()).isEqualTo(Duration.ofMillis(1250)); // a quarter
    assertThat(properties.httpReadTimeout()).isEqualTo(Duration.ofMillis(2750)); // at least 1 s off
    assertThat(properties.getHttpTimeoutsBeyondTheSendBound()).isNull();

    properties.setSendTimeout(Duration.ofSeconds(30)); // the bound follows the larger
    assertThat(properties.sendBound()).isEqualTo(Duration.ofSeconds(30));

    properties.getHttp().setReadTimeout(Duration.ofSeconds(29));
    assertThat(properties.httpReadTimeout()).isEqualTo(Duration.ofSeconds(29));
    assertThat(properties.isHttpReadTimeoutWithinTheSendBound()).isTrue();
    properties.getHttp().setReadTimeout(Duration.ofSeconds(30)); // not below the bound
    assertThat(properties.isHttpReadTimeoutWithinTheSendBound()).isFalse();
    properties.getHttp().setReadTimeout(Duration.ZERO);
    assertThat(properties.isHttpReadTimeoutWithinTheSendBound()).isFalse();
    properties.setLease(null); // left to its own @NotNull
    assertThat(properties.isHttpReadTimeoutWithinTheSendBound()).isTrue();

    properties.getHttp().setConnectTimeout(Duration.ZERO);
    assertThat(properties.isHttpConnectTimeoutPositive()).isFalse();
    assertThat(properties.getHttpTimeoutsBeyondTheSendBound()).as("its own rule").isNull();
    properties.getHttp().setConnectTimeout(null);
    assertThat(properties.isHttpConnectTimeoutPositive()).isTrue();
  }

  /**
   * OUTBOX-HTTP-CONNECT-TIMEOUT-WITHIN-SEND-BOUND-1: the plain client's connect and read end before
   * the send bound together, on every shape that booted on the defaults up to 1.11.0 - the
   * library's own scenarios run leases of 3 to 6 s. Up to 1.11.0 a 30 s lease gave connect 10 s +
   * read 27 s = 37 s.
   */
  @ParameterizedTest(name = "lease {0}, send-timeout {1}")
  @CsvSource({"PT2M, PT10S", "PT30S, PT10S", "PT6S, PT2S", "PT5S, PT2S", "PT3S, PT1S"})
  void onTheDefaults_theConnectAndTheReadEndBeforeTheBound_andEveryShapeBoots(
      Duration lease, Duration sendTimeout) {
    OutboxProperties properties = new OutboxProperties();
    properties.setLease(lease);
    properties.setSendTimeout(sendTimeout);

    assertThat(properties.httpConnectTimeout().plus(properties.httpReadTimeout()))
        .isLessThan(properties.sendBound());
    assertThat(properties.httpReadTimeout()).isPositive();
    assertThat(VALIDATOR.validate(properties)).as("it boots").isEmpty();
  }

  /** What the consumer SET and cannot fit is refused at boot, the figures in the rejected value. */
  @Test
  void setTimeoutsThatCannotEndBeforeTheBound_areRefused() {
    OutboxProperties properties = new OutboxProperties();
    properties.setLease(Duration.ofSeconds(30));
    properties.getHttp().setConnectTimeout(Duration.ofSeconds(10));
    properties.getHttp().setReadTimeout(Duration.ofSeconds(25)); // below the bound: 1.11.0 took it

    assertThat(properties.getHttpTimeoutsBeyondTheSendBound())
        .isEqualTo("connect PT10S + read PT25S is not below the send bound PT30S");
    assertThat(VALIDATOR.validate(properties))
        .singleElement()
        .satisfies(
            violation ->
                assertThat(violation.getMessage())
                    .contains(
                        "opentmf.outbox.http.connect-timeout",
                        "opentmf.outbox.http.read-timeout",
                        "opentmf.outbox.lease",
                        "opentmf.outbox.send-timeout"));

    properties.getHttp().setReadTimeout(null); // the derived read: no room left after 30 s
    properties.getHttp().setConnectTimeout(Duration.ofSeconds(30));
    assertThat(properties.getHttpTimeoutsBeyondTheSendBound())
        .isEqualTo("connect PT30S + read PT-3S is not below the send bound PT30S");

    properties.getHttp().setConnectTimeout(null); // a set read that leaves the connect no room
    properties.getHttp().setReadTimeout(Duration.ofSeconds(29));
    assertThat(properties.getHttpTimeoutsBeyondTheSendBound())
        .isEqualTo("connect PT7.5S + read PT29S is not below the send bound PT30S");

    properties.getHttp().setReadTimeout(Duration.ofSeconds(20)); // 7.5 + 20 < 30
    assertThat(properties.getHttpTimeoutsBeyondTheSendBound()).isNull();
  }

  @Test
  void aMissingValue_isLeftToItsOwnNotNullConstraint() {
    OutboxProperties properties = new OutboxProperties();
    properties.getOrdered().setLease(null);
    assertThat(properties.isOrderedLeaseLongerThanSendTimeout()).isTrue();

    OutboxProperties noTimeout = new OutboxProperties();
    noTimeout.setSendTimeout(null);
    assertThat(noTimeout.isOrderedLeaseLongerThanSendTimeout()).isTrue();
  }

  /** The priority classes are off, and their shares leave the highest class most of a claim. */
  @Test
  void thePriorityClasses_areOffByDefault_withSharesOfTwentyAndTenPercent() {
    OutboxProperties properties = new OutboxProperties();

    assertThat(properties.getPriority().isEnabled()).isFalse();
    assertThat(properties.getPriority().getReservedShare().getNormal()).isEqualTo(20);
    assertThat(properties.getPriority().getReservedShare().getLow()).isEqualTo(10);
    assertThat(VALIDATOR.validate(properties)).isEmpty();
  }

  @Test
  void reservedSharesThatLeaveTheHighestClassNothing_areRefused() {
    OutboxProperties properties = new OutboxProperties();
    properties.getPriority().getReservedShare().setNormal(60);
    properties.getPriority().getReservedShare().setLow(40);

    assertThat(VALIDATOR.validate(properties))
        .singleElement()
        .satisfies(
            violation ->
                assertThat(violation.getMessage())
                    .contains("opentmf.outbox.priority.reserved-share.normal", "below 100"));

    properties.getPriority().getReservedShare().setLow(39);
    assertThat(VALIDATOR.validate(properties)).as("99 in all leaves one percent").isEmpty();
  }

  /** A share of nothing would let its class starve, which the shares exist to prevent. */
  @Test
  void aReservedShareOfZero_orOfTheWhole_isRefused() {
    OutboxProperties properties = new OutboxProperties();
    properties.getPriority().getReservedShare().setLow(0);
    assertThat(VALIDATOR.validate(properties)).hasSize(1);

    properties.getPriority().getReservedShare().setLow(10);
    properties.getPriority().getReservedShare().setNormal(100);
    assertThat(VALIDATOR.validate(properties)).hasSize(2); // above 99, and no room left
  }

  /** The slow-receiver limit (1.13.0): on by default, three slow failures, slow is over 1 s. */
  @Test
  void theSlowReceiverLimit_isOnByDefault_afterThreeFailuresSlowerThanASecond() {
    OutboxProperties.SlowReceiver limit = new OutboxProperties().getConcurrent().getSlowReceiver();

    assertThat(limit.getAfterFailures()).isEqualTo(3);
    assertThat(limit.getSlowerThan()).isEqualTo(Duration.ofSeconds(1));
    assertThat(VALIDATOR.validate(new OutboxProperties())).isEmpty();
  }

  @Test
  void theSlowReceiverLimit_isSwitchedOffByZero_andRefusesANegativeCount() {
    OutboxProperties properties = new OutboxProperties();
    properties.getConcurrent().getSlowReceiver().setAfterFailures(0);
    assertThat(VALIDATOR.validate(properties)).isEmpty();

    properties.getConcurrent().getSlowReceiver().setAfterFailures(-1);

    assertThat(VALIDATOR.validate(properties))
        .extracting(violation -> violation.getPropertyPath().toString())
        .containsExactly("concurrent.slowReceiver.afterFailures");
  }

  /** Zero would call every failure slow - and limit a receiver that only refuses at once. */
  @ParameterizedTest
  @CsvSource({"PT0S", "PT-1S"})
  void aSlowerThanThatIsNotPositive_isRefused(Duration slowerThan) {
    OutboxProperties properties = new OutboxProperties();
    properties.getConcurrent().getSlowReceiver().setSlowerThan(slowerThan);

    assertThat(VALIDATOR.validate(properties))
        .extracting(ConstraintViolation::getMessage)
        .containsExactly(
            "opentmf.outbox.concurrent.slow-receiver.slower-than must be positive");
  }

  @Test
  void aMissingSlowerThan_isItsOwnNotNullConstraints() {
    OutboxProperties properties = new OutboxProperties();
    properties.getConcurrent().getSlowReceiver().setSlowerThan(null);

    assertThat(VALIDATOR.validate(properties))
        .extracting(violation -> violation.getPropertyPath().toString())
        .containsExactly("concurrent.slowReceiver.slowerThan");
  }

  private static OutboxProperties named(Map<String, List<String>> names) {
    OutboxProperties properties = new OutboxProperties();
    properties.setNames(names);
    return properties;
  }

  @Test
  void withoutNames_nothingIsRefused() {
    assertThat(new OutboxProperties().getNames()).isEmpty();
    assertThat(VALIDATOR.validate(new OutboxProperties())).isEmpty();
  }

  @Test
  void names_bindWithTheirKinds_exactlyAsWritten() {
    OutboxProperties bound =
        new Binder(
                new MapConfigurationPropertySource(
                    Map.of(
                        "opentmf.outbox.names.orders[0]", "productOrder",
                        "opentmf.outbox.names.orders[1]", "Service_Order.v1",
                        "opentmf.outbox.names.to-print[0]", "document")))
            .bind("opentmf.outbox", OutboxProperties.class)
            .get();

    assertThat(bound.getNames())
        .containsOnly(
            entry("orders", List.of("productOrder", "Service_Order.v1")),
            entry("to-print", List.of("document")));
    assertThat(VALIDATOR.validate(bound)).isEmpty();
  }

  @Test
  void twentyNames_areAccepted_oneMoreIsRefused() {
    Map<String, List<String>> names = new LinkedHashMap<>();
    for (int i = 1; i <= OutboxProperties.MAX_NAMES; i++) {
      names.put("name-" + i, List.of("kind-" + i));
    }
    assertThat(VALIDATOR.validate(named(names))).isEmpty();

    names.put("name-21", List.of("kind-21"));
    assertThat(named(names).getNamesProblem()).isEqualTo("21 names, 20 at most");
    assertThat(VALIDATOR.validate(named(names))).hasSize(1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"Orders", "-orders", "1st", "a b", "orders_x", "other", ""})
  void aNameThatIsNotAPlainTagValue_orIsTheRests_isRefused(String name) {
    assertThat(named(Map.of(name, List.of("order"))).getNamesProblem())
        .startsWith("name '" + name + "'");
  }

  @Test
  void aNameOfFortyCharacters_isAccepted_aLongerOneRefused() {
    assertThat(named(Map.of("a".repeat(40), List.of("order"))).getNamesProblem()).isNull();
    assertThat(named(Map.of("a".repeat(41), List.of("order"))).getNamesProblem()).isNotNull();
  }

  @Test
  void aNameWithoutAKind_orWithOneNoRowCanHave_isRefused() {
    Map<String, List<String>> noList = new LinkedHashMap<>();
    noList.put("orders", null);
    assertThat(named(noList).getNamesProblem()).isEqualTo("name 'orders' lists no kind");
    assertThat(named(Map.of("orders", List.of())).getNamesProblem())
        .isEqualTo("name 'orders' lists no kind");
    assertThat(named(Map.of("orders", List.of(" "))).getNamesProblem())
        .isEqualTo("name 'orders' lists a blank kind");
    assertThat(named(Map.of("orders", Arrays.asList("order", null))).getNamesProblem())
        .isEqualTo("name 'orders' lists a blank kind");
    assertThat(named(Map.of("orders", List.of("k".repeat(64)))).getNamesProblem()).isNull();
    assertThat(named(Map.of("orders", List.of("k".repeat(65)))).getNamesProblem())
        .startsWith("name 'orders' lists a kind longer than 64 characters");
  }

  @Test
  void aKindListedTwice_isRefused_becauseARowCountsUnderOneName() {
    Map<String, List<String>> names = new LinkedHashMap<>();
    names.put("orders", List.of("order"));
    names.put("print", List.of("document", "order"));

    assertThat(named(names).getNamesProblem())
        .isEqualTo("kind 'order' is listed twice: a row counts under one name");
  }

  private static String receiversProblem(Map<String, List<String>> receivers) {
    OutboxProperties properties = new OutboxProperties();
    properties.setReceivers(receivers);
    String problem = properties.getReceiversProblem();
    assertThat(VALIDATOR.validate(properties)).hasSize(problem == null ? 0 : 1);
    return problem;
  }

  @Test
  void receivers_bindWithTheirDestinations_andAreNoneByDefault() {
    assertThat(new OutboxProperties().getReceivers()).isEmpty();
    OutboxProperties bound =
        new Binder(
                new MapConfigurationPropertySource(
                    Map.of(
                        "opentmf.outbox.receivers.archive[0]", "https://archive.example.com",
                        "opentmf.outbox.receivers.archive[1]", "adapter:Archive.v1",
                        "opentmf.outbox.receivers.to-print[0]", "comm.print.v1")))
            .bind("opentmf.outbox", OutboxProperties.class)
            .get();

    assertThat(bound.getReceivers())
        .containsOnly(
            entry("archive", List.of("https://archive.example.com", "adapter:Archive.v1")),
            entry("to-print", List.of("comm.print.v1")));
    assertThat(VALIDATOR.validate(bound)).isEmpty();
  }

  @Test
  void twentyReceivers_andAHundredDestinations_areAccepted_oneMoreIsRefused() {
    Map<String, List<String>> receivers = new LinkedHashMap<>();
    for (int i = 1; i <= 20; i++) {
      String topic = "topic-" + i + "-";
      receivers.put(
          "name-" + i, List.of(topic + 1, topic + 2, topic + 3, topic + 4, topic + 5));
    }
    assertThat(receiversProblem(receivers)).isNull();

    receivers.put("name-20", List.of("a", "b", "c", "d", "e", "f"));
    assertThat(receiversProblem(receivers)).isEqualTo("101 destinations, 100 at most");

    receivers.put("name-21", List.of("g"));
    assertThat(receiversProblem(receivers)).isEqualTo("21 names, 20 at most");
  }

  @ParameterizedTest
  @ValueSource(strings = {"Archive", "https://archive.example.com", "a/b", "other", ""})
  void aReceiversNameThatIsNotAPlainTagValue_orIsTheRests_isRefused(String name) {
    assertThat(receiversProblem(Map.of(name, List.of("topic"))))
        .startsWith("name '" + name + "' is not usable");
  }

  @Test
  void aReceiverWithoutADestination_orWithOneNoRowCanHave_isRefused() {
    Map<String, List<String>> noList = new LinkedHashMap<>();
    noList.put("archive", null);
    assertThat(receiversProblem(noList)).isEqualTo("name 'archive' lists no destination");
    assertThat(receiversProblem(Map.of("archive", List.of())))
        .isEqualTo("name 'archive' lists no destination");
    assertThat(receiversProblem(Map.of("archive", List.of(" "))))
        .isEqualTo("name 'archive' lists a blank destination");
    assertThat(receiversProblem(Map.of("archive", Arrays.asList("topic", null))))
        .isEqualTo("name 'archive' lists a blank destination");
    assertThat(receiversProblem(Map.of("archive", List.of("t".repeat(200))))).isNull();
    assertThat(receiversProblem(Map.of("archive", List.of("t".repeat(201)))))
        .startsWith("name 'archive' lists a destination longer than 200 characters");
  }

  @Test
  void aDestinationListedTwice_isRefused_alsoWhenItIsWrittenInAnotherWay() {
    Map<String, List<String>> receivers = new LinkedHashMap<>();
    receivers.put("archive", List.of("https://archive.example.com"));
    receivers.put("search", List.of("HTTPS://user:secret@Archive.example.com:443/"));
    assertThat(receiversProblem(receivers))
        .isEqualTo(
            "destination 'https://archive.example.com' is listed twice: a row counts under one"
                + " name");

    // a whole address beside its origin is another destination
    receivers.put("search", List.of("https://archive.example.com/search"));
    assertThat(receiversProblem(receivers)).isNull();
  }

  @Test
  void noNamesAndNoReceiversAtAll_isLeftToTheirOwnConstraint() {
    OutboxProperties properties = new OutboxProperties();
    properties.setNames(null);
    properties.setReceivers(null);
    assertThat(properties.getNamesProblem()).isNull();
    assertThat(properties.getReceiversProblem()).isNull();
    assertThat(VALIDATOR.validate(properties))
        .extracting(violation -> violation.getPropertyPath().toString())
        .containsExactlyInAnyOrder("names", "receivers");
  }
}
