package org.opentmf.outbox.internal;

import org.opentmf.outbox.OutboxPublisher;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.header;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.headerDoesNotExist;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

import java.net.URI;
import org.junit.jupiter.api.Test;
import org.opentmf.outbox.OutboxClientProfileResolver;
import org.opentmf.outbox.OutboxEvent;
import org.opentmf.outbox.TerminalOutboxException;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;
import tools.jackson.databind.ObjectMapper;

/** POSTs the payload with the relay headers; profile selection; non-2xx unwinds to the relay. */
class HttpOutboxPublisherTests {

  private static OutboxEvent event(String destination, String profile) {
    OutboxEvent event = new OutboxEvent();
    event.setId(9L);
    event.setAggregateId("agg-9");
    event.setEventType("hub.event.v1");
    event.setDestination(destination);
    event.setClientProfile(profile);
    event.setPayload("{\"n\":1}");
    event.setReference("subscription-42"); // private - must never reach the wire
    return event;
  }

  @Test
  void supports_onlyHttpDestinations() {
    RestClient plain = RestClient.create();
    HttpOutboxPublisher publisher =
        new HttpOutboxPublisher(plain, null, new ObjectMapper(), "svc");
    assertThat(publisher.supports(event("https://hub/cb", null))).isTrue();
    assertThat(publisher.supports(event("comm.delivery.v1", null))).isFalse();
  }

  @Test
  void publish_postsPayloadWithRelayHeaders_viaThePlainClient() {
    RestClient.Builder builder = RestClient.builder();
    MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
    server
        .expect(requestTo("https://hub/cb"))
        .andExpect(method(HttpMethod.POST))
        .andExpect(header("x-idempotency-key", "svc:outbox:9"))
        .andExpect(header("x-event-type", "hub.event.v1"))
        .andExpect(header("x-producer", "svc"))
        .andRespond(withSuccess());

    new HttpOutboxPublisher(builder.build(), null, new ObjectMapper(), "svc")
        .publish(event("https://hub/cb", null));

    server.verify();
  }

  @Test
  void publish_prefersTheResolvedNamedClient() {
    RestClient.Builder named = RestClient.builder();
    MockRestServiceServer namedServer = MockRestServiceServer.bindTo(named).build();
    namedServer.expect(requestTo("https://hub/cb")).andRespond(withSuccess());
    RestClient namedClient = named.build();

    OutboxClientProfileResolver resolver =
        (profile, destination) -> "hub-7".equals(profile) ? namedClient : null;

    new HttpOutboxPublisher(RestClient.create(), resolver, new ObjectMapper(), "svc")
        .publish(event("https://hub/cb", "hub-7"));

    namedServer.verify();
  }

  @Test
  void publish_sendsStoredHeaders_aCollidingOneIsReplacedByTheRelayHeader() {
    RestClient.Builder builder = RestClient.builder();
    MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
    server
        .expect(requestTo("https://hub/cb"))
        .andExpect(header("x-schema-version", "2"))
        // exactly ONE value - a stored x-event-type is replaced, not appended (the bug 1.2.0
        // fixes: HTTP used to send both, Kafka replaced)
        .andExpect(
            request ->
                assertThat(request.getHeaders().get("x-event-type"))
                    .containsExactly("hub.event.v1"))
        .andExpect(headerDoesNotExist("reference"))
        .andExpect(
            request ->
                assertThat(request.getHeaders().toString()).doesNotContain("subscription-42"))
        .andRespond(withSuccess());

    OutboxEvent event = event("https://hub/cb", null);
    event.setHeaders("{\"x-schema-version\":\"2\",\"x-event-type\":\"stored.stale\"}");
    new HttpOutboxPublisher(builder.build(), null, new ObjectMapper(), "svc").publish(event);

    server.verify();
  }

  @Test
  void publish_aRowWithoutAProfile_resolverWithoutAMatch_fallsBackToThePlainClient() {
    RestClient.Builder builder = RestClient.builder();
    MockRestServiceServer plainServer = MockRestServiceServer.bindTo(builder).build();
    plainServer.expect(requestTo("https://hub/cb")).andRespond(withSuccess());

    OutboxClientProfileResolver noMatch = (profile, destination) -> null;
    new HttpOutboxPublisher(builder.build(), noMatch, new ObjectMapper(), "svc")
        .publish(event("https://hub/cb", null));

    plainServer.verify();
  }

  /** 1.9.0 (F1): an unknown profile is a configuration fault - parked, never sent plain. */
  @Test
  void publish_aRowNamingAnUnknownProfile_isRefused_neverSentThroughThePlainClient() {
    RestClient.Builder builder = RestClient.builder();
    MockRestServiceServer plainServer = MockRestServiceServer.bindTo(builder).build();
    OutboxClientProfileResolver unknown = (profile, destination) -> null;
    HttpOutboxPublisher publisher =
        new HttpOutboxPublisher(builder.build(), unknown, new ObjectMapper(), "svc");

    OutboxEvent row = event("https://hub/cb", "nope");
    assertThatExceptionOfType(TerminalOutboxException.class)
        .isThrownBy(() -> publisher.publish(row))
        .withMessageContaining("'nope'")
        .withMessageContaining("does not know");
    plainServer.verify(); // nothing was sent
  }

  @Test
  void publish_aRowNamingAProfile_withNoResolverAtAll_isRefused() {
    RestClient.Builder builder = RestClient.builder();
    MockRestServiceServer plainServer = MockRestServiceServer.bindTo(builder).build();
    HttpOutboxPublisher publisher =
        new HttpOutboxPublisher(builder.build(), null, new ObjectMapper(), "svc");

    OutboxEvent row = event("https://hub/cb", "hub-7");
    assertThatExceptionOfType(TerminalOutboxException.class)
        .isThrownBy(() -> publisher.publish(row))
        .withMessageContaining("'hub-7'")
        .withMessageContaining("no OutboxClientProfileResolver");
    plainServer.verify();
  }

  /** 1.9.0 (F5): only a 2xx relays - a 3xx is a failed attempt, its redirect not followed. */
  @Test
  void publish_a3xx_throwsForTheRelay_namingTheLocation() {
    RestClient.Builder builder = RestClient.builder();
    MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
    server
        .expect(requestTo("https://hub/cb"))
        .andRespond(withStatus(HttpStatus.FOUND).location(URI.create("https://elsewhere/cb")));
    HttpOutboxPublisher publisher =
        new HttpOutboxPublisher(builder.build(), null, new ObjectMapper(), "svc");

    OutboxEvent row = event("https://hub/cb", null);
    assertThatExceptionOfType(RestClientResponseException.class)
        .isThrownBy(() -> publisher.publish(row))
        .withMessageContaining("302")
        .withMessageContaining("only a 2xx relays")
        .withMessageContaining("https://elsewhere/cb");
    server.verify();
  }

  @Test
  void publish_2xxVariants_relay() {
    for (HttpStatus status : new HttpStatus[] {HttpStatus.OK, HttpStatus.ACCEPTED, HttpStatus.NO_CONTENT}) {
      RestClient.Builder builder = RestClient.builder();
      MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
      server.expect(requestTo("https://hub/cb")).andRespond(withStatus(status));
      new HttpOutboxPublisher(builder.build(), null, new ObjectMapper(), "svc")
          .publish(event("https://hub/cb", null));
      server.verify();
    }
  }

  @Test
  void publish_non2xx_throwsForTheRelay() {
    RestClient.Builder builder = RestClient.builder();
    MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
    server
        .expect(requestTo("https://hub/cb"))
        .andRespond(withStatus(HttpStatus.SERVICE_UNAVAILABLE));

    HttpOutboxPublisher publisher =
        new HttpOutboxPublisher(builder.build(), null, new ObjectMapper(), "svc");

    OutboxEvent event = event("https://hub/cb", null);
    assertThatExceptionOfType(RestClientResponseException.class)
        .isThrownBy(() -> publisher.publish(event));
  }

  @Test
  void anHttpRow_ridesTheConcurrentLane_keyedByItsReceiver() {
    HttpOutboxPublisher publisher =
        new HttpOutboxPublisher(RestClient.create(), null, new ObjectMapper(), "svc");
    OutboxEvent row = event("https://hub/cb", null);

    assertThat(publisher.lane(row)).isEqualTo(OutboxPublisher.Lane.CONCURRENT);
    assertThat(publisher.orderingKey(row)).isEqualTo("https://hub/cb");
  }

  /**
   * The slow-receiver limit's name of an HTTP row (1.13.0): the address's origin - one host that
   * hangs is one receiver whatever the paths its rows go to.
   */
  @Test
  void anHttpRowsReceiver_isItsAddressesOrigin() {
    HttpOutboxPublisher publisher =
        new HttpOutboxPublisher(RestClient.create(), null, new ObjectMapper(), "svc");

    assertThat(publisher.receiver(event("https://hub.example:8443/cb/42?x=1", null)))
        .isEqualTo("https://hub.example:8443");
    assertThat(publisher.receiver(event("https://hub.example:8443/other", null)))
        .isEqualTo("https://hub.example:8443");
    assertThat(publisher.receiver(event("https://other.example/cb/42", null)))
        .isEqualTo("https://other.example");
  }

  @Test
  void anOrigin_isSchemeHostAndPort_lowerCase_withoutUserInfoPathQueryOrFragment() {
    assertThat(OutboxReceiverAddress.origin("http://h")).isEqualTo("http://h");
    assertThat(OutboxReceiverAddress.origin("http://h/")).isEqualTo("http://h");
    assertThat(OutboxReceiverAddress.origin("http://h:8080/a/b")).isEqualTo("http://h:8080");
    assertThat(OutboxReceiverAddress.origin("http://h?x=1")).isEqualTo("http://h");
    assertThat(OutboxReceiverAddress.origin("http://h#top")).isEqualTo("http://h");
    assertThat(OutboxReceiverAddress.origin("HTTPS://Hub.Example/Cb"))
        .isEqualTo("https://hub.example");
    assertThat(OutboxReceiverAddress.origin("http://[::1]:9090/x")).isEqualTo("http://[::1]:9090");
    // the user info never reaches a log line
    assertThat(OutboxReceiverAddress.origin("https://user:secret@hub.example:8443/cb"))
        .isEqualTo("https://hub.example:8443");
    assertThat(OutboxReceiverAddress.origin("http://@h/x")).isEqualTo("http://h");
    // an at sign in the path is the path's
    assertThat(OutboxReceiverAddress.origin("https://hub.example/cb/a@b"))
        .isEqualTo("https://hub.example");
    assertThat(OutboxReceiverAddress.origin("http://h/@x")).isEqualTo("http://h");
  }

  /** One host is one receiver, whether an address names its scheme's default port or not. */
  @Test
  void anOrigin_leavesItsSchemesDefaultPortOut() {
    assertThat(OutboxReceiverAddress.origin("https://hub.example:443/cb"))
        .isEqualTo("https://hub.example");
    assertThat(OutboxReceiverAddress.origin("HTTP://hub.example:80"))
        .isEqualTo("http://hub.example");
    assertThat(OutboxReceiverAddress.origin("http://[::1]:80/x")).isEqualTo("http://[::1]");
    // the other scheme's default, and a port that only ends like one
    assertThat(OutboxReceiverAddress.origin("http://h:443")).isEqualTo("http://h:443");
    assertThat(OutboxReceiverAddress.origin("https://h:80")).isEqualTo("https://h:80");
    assertThat(OutboxReceiverAddress.origin("https://h:8443")).isEqualTo("https://h:8443");
    assertThat(OutboxReceiverAddress.origin("http://h:8080")).isEqualTo("http://h:8080");
  }

  @Test
  void anAddressWithoutAnAuthority_hasNoOrigin() {
    assertThat(OutboxReceiverAddress.origin("http:///path")).isNull();
    assertThat(OutboxReceiverAddress.origin("http://")).isNull();
    assertThat(OutboxReceiverAddress.origin("comm.delivery.v1")).isNull();
    assertThat(OutboxReceiverAddress.origin("://h")).isNull();
    assertThat(OutboxReceiverAddress.origin("https://user@/path")).isNull();
  }
}
