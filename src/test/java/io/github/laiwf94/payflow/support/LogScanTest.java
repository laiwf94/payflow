package io.github.laiwf94.payflow.support;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.laiwf94.payflow.order.Orders;
import io.github.laiwf94.payflow.order.ShippingAddress;
import io.github.laiwf94.payflow.security.ApiKeys;
import io.github.laiwf94.payflow.security.SecretBox;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.ObjectMapper;

/**
 * The log scan itself. Every needle here is unique to its test and expected with {@link
 * LogScan#expecting}, so finding it is this test's result and not a leak of the suite's.
 */
class LogScanTest {

  private static final Logger log = LoggerFactory.getLogger(LogScanTest.class);

  private static String unique(String prefix) {
    return prefix + " " + UUID.randomUUID().toString().substring(0, 8);
  }

  @Test
  void findsARegisteredValueAndMasksItInTheReport() {
    String street = unique("12 Quillon Row");
    LogScan.personal(street);
    try (var e = LogScan.expecting(street)) {
      List<LogScan.Leak> found = LogScan.scan("shipping to " + street + " now", "test");
      assertThat(found).hasSize(1);
      assertThat(found.getFirst().what()).isEqualTo("personal value");
      assertThat(found.getFirst().line()).isEqualTo("shipping to <personal value> now");
      assertThat(found.getFirst().toString()).doesNotContain(street);
      assertThat(e.seen()).containsExactlyElementsOf(found);
    }
    assertThat(LogScan.leaks()).noneMatch(l -> l.line().contains(street));
  }

  @Test
  void findsAValueAsJsonEscapesIt() {
    String name = unique("Ada \"The Count\" O\\Neil");
    LogScan.personal(name);
    String escaped = name.replace("\\", "\\\\").replace("\"", "\\\"");
    String line =
        new ObjectMapper().writeValueAsString(java.util.Map.of("message", "hello " + name));
    assertThat(line).contains(escaped);
    try (var e = LogScan.expecting(escaped)) {
      assertThat(LogScan.scan(line, "test")).hasSize(1);
      assertThat(e.seen()).hasSize(1);
    }
  }

  @Test
  void findsEveryValueInALineAmongMany() {
    List<String> values =
        java.util.stream.IntStream.range(0, 300).mapToObj(i -> unique("Wexham " + i)).toList();
    values.forEach(LogScan::personal);
    String a = values.get(17);
    String b = values.get(250);
    try (var ea = LogScan.expecting(a);
        var eb = LogScan.expecting(b)) {
      assertThat(LogScan.scan("x" + a + "y" + b + "z", "test")).hasSize(2);
      assertThat(ea.seen()).hasSize(1);
      assertThat(eb.seen()).hasSize(1);
    }
    // A value that is a part of another one, and overlapping ones, are each found.
    String outer = unique("Larkspur Mews Orchard");
    String inner = outer.substring(0, 13);
    LogScan.personal(outer);
    LogScan.personal(inner);
    try (var e = LogScan.expecting(outer)) {
      assertThat(LogScan.scan("at " + outer, "test"))
          .extracting(LogScan.Leak::what)
          .containsExactly("personal value", "personal value");
      assertThat(e.seen()).hasSize(2);
    }
  }

  @Test
  void leavesShortValuesAndCleanLinesAlone() {
    LogScan.personal("12345");
    LogScan.personal("Town");
    LogScan.personal("NL");
    try (var e = LogScan.expecting("12345")) {
      assertThat(LogScan.scan("port 12345 in Town, NL", "test")).isEmpty();
      assertThat(e.seen()).isEmpty();
    }
    assertThat(LogScan.scan("", "test")).isEmpty();
    assertThat(LogScan.scan("an ordinary line about order 42", "test")).isEmpty();
  }

  @Test
  void knowsTheSuitesOwnKeysAndAddressWithoutBeingTold() {
    for (String v :
        List.of(
            TestKeys.ACME,
            TestKeys.OPERATOR,
            "yJmprKpoQ1GsL8d4WYey467o5e3NX9aIimve8VXr3UQ=",
            Orders.ADDRESS.name(),
            Orders.ADDRESS.line1(),
            Orders.ADDRESS.city())) {
      try (var e = LogScan.expecting(v)) {
        assertThat(LogScan.scan("value " + v + " here", "test")).isNotEmpty();
        assertThat(e.seen()).isNotEmpty();
      }
    }
  }

  @Test
  void findsKeysByTheirShapeWithoutBeingTold() {
    String apiKey = ApiKeys.generate();
    String sealingKey = SecretBox.generateKey();
    String webhook = "whsec_" + UUID.randomUUID();
    String sealed = "sealed:v1:test1:AbCdEfGhIjKlMnOp:QrStUvWxYz0123456789abcdef==";
    for (var c :
        List.of(
            List.of(apiKey, "an API key"),
            List.of(sealingKey, "a sealing key"),
            List.of(webhook, "a webhook signing secret"),
            List.of(sealed, "a sealed value"))) {
      try (var e = LogScan.expecting(c.get(0))) {
        List<LogScan.Leak> found = LogScan.scan("{\"msg\":\"got " + c.get(0) + "\"}", "test");
        assertThat(found).extracting(LogScan.Leak::what).contains(c.get(1));
        assertThat(found.getFirst().line()).doesNotContain(c.get(0));
        assertThat(e.seen()).isNotEmpty();
      }
    }
  }

  @Test
  void leavesLookalikesOfTheShapesAlone() {
    for (String line :
        List.of(
            // A key id and a prefix name no key.
            "secret key test2 is not base64; secrets start with whsec_",
            "value sealed by test1 (sealed:v1:test1:...) failed to open",
            "keys look like pf_ and 43 more characters",
            // Base64 of another length, a SHA-256 in hex, and a longer run.
            "trace " + "A".repeat(22) + "== digest " + "ab12".repeat(16),
            "blob " + "B".repeat(60) + "=")) {
      assertThat(LogScan.scan(line, "test")).as(line).isEmpty();
    }
  }

  @Test
  void registersTheAddressesOfARequestBody() {
    String city = unique("Wexhamstead");
    String line2 = unique("Flat 9b Orchard Wing");
    String reference = unique("order-ref");
    String body =
        """
        {"orders":[{"shipping_address":{"name":"Rhiannon Q","line2":"%s","city":"%s",
          "postal_code":"QZ7","country":"GB"},"merchant_reference":"%s"}]}
        """
            .formatted(line2, city, reference);
    LogScan.personal(new ObjectMapper().readTree(body));
    for (String v : List.of(city, line2, "Rhiannon Q")) {
      try (var e = LogScan.expecting(v)) {
        assertThat(LogScan.scan("to " + v, "test")).hasSize(1);
        assertThat(e.seen()).hasSize(1);
      }
    }
    // Nothing outside shipping_address is taken.
    try (var e = LogScan.expecting(reference)) {
      assertThat(LogScan.scan("reference " + reference, "test")).isEmpty();
      assertThat(e.seen()).isEmpty();
    }
    ShippingAddress a =
        new ShippingAddress(
            unique("Ifan Penrhyn"), unique("3 Gull St"), null, unique("Aberwick"), "AB1", "GB");
    LogScan.personal(a);
    try (var e = LogScan.expecting(a.city())) {
      assertThat(LogScan.scan(a.city(), "test")).hasSize(1);
      assertThat(e.seen()).hasSize(1);
    }
  }

  @Test
  void theStreamScansWholeLinesHoweverTheyAreWritten() throws Exception {
    String name = unique("Zoë Ångström");
    LogScan.personal(name);
    ByteArrayOutputStream sink = new ByteArrayOutputStream();
    LogScanListener.ScanningStream s = new LogScanListener.ScanningStream(sink, "split");
    byte[] line =
        ("first line\r\nname=" + name + "\npartial " + name).getBytes(StandardCharsets.UTF_8);
    try (var e = LogScan.expecting(name)) {
      // One byte at a time, so the value and its multi-byte characters are split across writes.
      for (byte b : line) {
        s.write(new byte[] {b}, 0, 1);
        s.flush();
      }
      assertThat(e.seen()).hasSize(1);
      assertThat(e.seen().getFirst().source()).isEqualTo("split");
      s.finish();
      assertThat(e.seen()).hasSize(2);
    }
    assertThat(sink.toByteArray()).isEqualTo(line);
  }

  /**
   * The negative control: a value logged for real, through SLF4J and whatever Logback configuration
   * this JVM has now, plain or structured, reaches the scan through the tee that {@link
   * LogScanListener} put on standard output. If the listener weren't registered or the console went
   * elsewhere, this would see nothing.
   */
  @Test
  void aValueLoggedThroughTheRealLoggerIsFound() {
    String street = unique("41 Thistlewood Close");
    LogScan.personal(street);
    try (var e = LogScan.expecting(street)) {
      log.warn("shipping to {}", street);
      System.err.println("and to " + street);
      System.out.flush();
      assertThat(e.seen()).extracting(LogScan.Leak::source).contains("stdout", "stderr");
      assertThat(e.seen())
          .allMatch(l -> l.test().contains("aValueLoggedThroughTheRealLoggerIsFound"));
    }
  }

  @Test
  void aPrintStreamOverTheTeeKeepsEveryByte() {
    ByteArrayOutputStream sink = new ByteArrayOutputStream();
    PrintStream p =
        new PrintStream(
            new LogScanListener.ScanningStream(sink, "p"), true, StandardCharsets.UTF_8);
    p.println("one");
    p.print("two");
    p.flush();
    assertThat(sink.toString(StandardCharsets.UTF_8))
        .isEqualTo("one" + System.lineSeparator() + "two");
  }
}
