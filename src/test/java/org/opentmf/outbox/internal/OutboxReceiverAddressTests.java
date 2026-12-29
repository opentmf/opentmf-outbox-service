package org.opentmf.outbox.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

/** What an entry of {@code opentmf.outbox.receivers} stands for; the origin has its own tests. */
class OutboxReceiverAddressTests {

  @Test
  void anAddressWithNothingBehindItsHost_isItsOrigin_withTheDefaultPortWrittenOrNot() {
    List<String> origin = List.of("https://h.example", "https://h.example:443");
    assertThat(OutboxReceiverAddress.forms("https://h.example")).isEqualTo(origin);
    assertThat(OutboxReceiverAddress.forms("https://h.example/")).isEqualTo(origin);
    assertThat(OutboxReceiverAddress.forms("HTTPS://H.Example:443")).isEqualTo(origin);
    assertThat(OutboxReceiverAddress.forms("https://user:secret@h.example")).isEqualTo(origin);
    assertThat(OutboxReceiverAddress.forms("http://h"))
        .containsExactly("http://h", "http://h:80");
  }

  @Test
  void aPortOfItsOwn_isTheOnlyForm_alsoBehindAnIpV6Address() {
    assertThat(OutboxReceiverAddress.forms("https://h:8443")).containsExactly("https://h:8443");
    assertThat(OutboxReceiverAddress.forms("http://h:443/")).containsExactly("http://h:443");
    assertThat(OutboxReceiverAddress.forms("http://[::1]:9090"))
        .containsExactly("http://[::1]:9090");
    assertThat(OutboxReceiverAddress.forms("http://[::1]"))
        .containsExactly("http://[::1]", "http://[::1]:80");
  }

  @Test
  void anythingElse_isExactlyItself() {
    for (String destination :
        List.of(
            "comm.delivery.v1",
            "adapter:party",
            "https://H.example/search",
            "https://h.example?x=1",
            "https://h.example#top",
            "s3://bucket",
            "https://",
            "http:///path")) {
      assertThat(OutboxReceiverAddress.forms(destination)).containsExactly(destination);
    }
  }
}
