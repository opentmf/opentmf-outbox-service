package org.opentmf.outbox.internal;

import java.util.List;
import java.util.Locale;

/**
 * How the library compares the addresses rows go to: an address's origin, and what an entry of
 * {@code opentmf.outbox.receivers} stands for.
 */
public final class OutboxReceiverAddress {

  private static final String HTTPS = "https://";

  private OutboxReceiverAddress() {}

  /**
   * {@code scheme://host[:port]} of an address, lower case, without its user info and without its
   * scheme's default port - or {@code null} when it has no authority.
   */
  static String origin(String address) {
    int scheme = address.indexOf("://");
    if (scheme <= 0) {
      return null;
    }
    int from = scheme + 3;
    int to = authorityEnd(address, from);
    int userInfo = address.lastIndexOf('@', to - 1);
    if (userInfo >= from) {
      from = userInfo + 1;
    }
    if (from == to) {
      return null;
    }
    String origin =
        (address.substring(0, scheme + 3) + address.substring(from, to)).toLowerCase(Locale.ROOT);
    String defaultPort = defaultPort(origin);
    return origin.endsWith(defaultPort)
        ? origin.substring(0, origin.length() - defaultPort.length())
        : origin;
  }

  private static int authorityEnd(String address, int from) {
    int to = from;
    while (to < address.length() && "/?#".indexOf(address.charAt(to)) < 0) {
      to++;
    }
    return to;
  }

  private static String defaultPort(String origin) {
    return origin.startsWith(HTTPS) ? ":443" : ":80";
  }

  /**
   * The forms the rows of an entry are found by. An http(s) address with nothing behind its host
   * and port stands for its ORIGIN - every address there, with the scheme's default port written
   * out or left out; any other entry - a topic, a whole address, a publisher's own form - for
   * exactly itself. Two entries with a form in common are one destination listed twice.
   */
  public static List<String> forms(String destination) {
    String lowerCase = destination.toLowerCase(Locale.ROOT);
    String origin =
        lowerCase.startsWith("http://") || lowerCase.startsWith(HTTPS) ? origin(destination) : null;
    if (origin == null) {
      return List.of(destination);
    }
    String behind = destination.substring(authorityEnd(destination, destination.indexOf("//") + 2));
    if (!behind.isEmpty() && !behind.equals("/")) {
      return List.of(destination);
    }
    boolean ported = origin.lastIndexOf(':') > Math.max(origin.indexOf("//"), origin.indexOf(']'));
    return ported ? List.of(origin) : List.of(origin, origin + defaultPort(origin));
  }
}
