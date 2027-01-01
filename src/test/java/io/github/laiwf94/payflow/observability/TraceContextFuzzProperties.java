package io.github.laiwf94.payflow.observability;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Optional;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.statistics.Statistics;

/**
 * Fuzzing the {@code traceparent} parser, which reads a header any caller controls. {@link
 * TraceContextTest} holds the specification's examples; these hold the rules for every input:
 *
 * <ul>
 *   <li>nothing makes {@link TraceContext#parse} throw;
 *   <li>what it accepts has the exact layout the specification defines, and writing it back gives
 *       the value received, less unknown flags, for version {@code 00};
 *   <li>any change to one character of a valid header either leaves an equally valid header or is
 *       refused, never read as some other context.
 * </ul>
 */
class TraceContextFuzzProperties {

  private static final String HEX = "0123456789abcdef";

  @Property(tries = 2000)
  void anyStringIsReadOrRefusedWithoutThrowing(@ForAll("noise") String header) {
    Optional<TraceContext> c = TraceContext.parse(header);
    c.ifPresent(ctx -> assertAccepted(header, ctx));
    Statistics.label("accepted").collect(c.isPresent());
  }

  @Property(tries = 1000)
  void aValidHeaderIsReadExactlyAndWrittenBackAsVersion00(
      @ForAll("validHeaders") String header,
      @ForAll("blanks") String before,
      @ForAll("blanks") String after) {
    TraceContext c = TraceContext.parse(before + header + after).orElseThrow();
    assertAccepted(header, c);
    assertThat(c.traceId()).isEqualTo(header.substring(3, 35));
    assertThat(c.spanId()).isEqualTo(header.substring(36, 52));
    int flags = Integer.parseInt(header.substring(53, 55), 16);
    assertThat(c.flags()).isEqualTo(flags & 0x03);
    if (header.startsWith("00-") && (flags & ~0x03) == 0) {
      assertThat(c.header()).isEqualTo(header);
    }
    assertThat(TraceContext.parse(c.header())).hasValue(c);
    TraceContext child = c.child();
    assertThat(child.traceId()).isEqualTo(c.traceId());
    assertThat(child.flags()).isEqualTo(c.flags());
  }

  @Property(tries = 2000)
  void changingOneCharacterNeverYieldsAnotherContext(
      @ForAll("validHeaders") String header,
      @ForAll @IntRange(min = 0, max = 54) int at,
      @ForAll("anyChar") char c) {
    String changed = header.substring(0, at) + c + header.substring(at + 1);
    Optional<TraceContext> read = TraceContext.parse(changed);
    if (read.isEmpty()) {
      Statistics.label("outcome").collect("refused");
      return;
    }
    // Still valid: the change kept the layout (a hex digit for a hex digit, a version other
    // than ff), and what is read is exactly what the changed header says.
    assertAccepted(changed, read.get());
    assertThat(isHex(c) || changed.equals(header)).as("only a hex digit may replace one").isTrue();
    Statistics.label("outcome").collect("still valid");
  }

  @Property(tries = 500)
  void aFutureVersionIsReadForItsFirstFourFieldsOnlyWhenTheRestFollowsADash(
      @ForAll("validHeaders") String header,
      @ForAll("futureVersions") String version,
      @ForAll("noise") String rest) {
    String future = version + header.substring(2);
    Optional<TraceContext> read = TraceContext.parse(future + rest);
    String strippedRest = rest.replaceAll("[ \t]+$", "");
    boolean separated = strippedRest.isEmpty() || strippedRest.charAt(0) == '-';
    assertThat(read.isPresent()).as("%s + %s", future, rest).isEqualTo(separated);
    read.ifPresent(c -> assertThat(c.traceId()).isEqualTo(header.substring(3, 35)));
    assertThat(TraceContext.parse("00" + future.substring(2) + rest))
        .as("version 00 allows nothing after the flags")
        .matches(o -> o.isPresent() == strippedRest.isEmpty());
  }

  /** What the parser accepted is a version 00 to fe header whose fields it reports unchanged. */
  private static void assertAccepted(String header, TraceContext c) {
    String h = header.replaceAll("^[ \t]+|[ \t]+$", "");
    assertThat(h).hasSizeGreaterThanOrEqualTo(55);
    assertThat(h.substring(0, 2)).matches("[0-9a-f]{2}").isNotEqualTo("ff");
    assertThat(h.charAt(2)).isEqualTo('-');
    assertThat(h.substring(3, 35)).isEqualTo(c.traceId()).isNotEqualTo("0".repeat(32));
    assertThat(h.charAt(35)).isEqualTo('-');
    assertThat(h.substring(36, 52)).isEqualTo(c.spanId()).isNotEqualTo("0".repeat(16));
    assertThat(h.charAt(52)).isEqualTo('-');
    assertThat(c.flags()).isEqualTo(Integer.parseInt(h.substring(53, 55), 16) & 0x03);
    if (h.startsWith("00")) {
      assertThat(h).hasSize(55);
    } else if (h.length() > 55) {
      assertThat(h.charAt(55)).isEqualTo('-');
    }
  }

  private static boolean isHex(char c) {
    return HEX.indexOf(c) >= 0;
  }

  @Provide
  Arbitrary<String> validHeaders() {
    Arbitrary<String> trace =
        Arbitraries.strings().withChars(HEX).ofLength(32).filter(s -> !s.equals("0".repeat(32)));
    Arbitrary<String> span =
        Arbitraries.strings().withChars(HEX).ofLength(16).filter(s -> !s.equals("0".repeat(16)));
    Arbitrary<String> flags = Arbitraries.strings().withChars(HEX).ofLength(2);
    return Combinators.combine(trace, span, flags).as((t, s, f) -> "00-" + t + "-" + s + "-" + f);
  }

  @Provide
  Arbitrary<String> futureVersions() {
    return Arbitraries.strings()
        .withChars(HEX)
        .ofLength(2)
        .filter(v -> !v.equals("00") && !v.equals("ff"));
  }

  @Provide
  Arbitrary<String> blanks() {
    return Arbitraries.strings().withChars(" \t").ofMaxLength(3);
  }

  @Provide
  Arbitrary<Character> anyChar() {
    return Arbitraries.oneOf(
        Arbitraries.of('-', ' ', '\t', 'g', 'A', 'F', '0', 'f', '\u0000', '\u00e9', '\uffff'),
        Arbitraries.chars().with(HEX),
        Arbitraries.chars());
  }

  /** Random text, headers with a few characters changed, and the lengths around 55. */
  @Provide
  Arbitrary<String> noise() {
    Arbitrary<String> mutated =
        Combinators.combine(
                validHeaders(),
                Arbitraries.integers().between(0, 54),
                anyChar(),
                Arbitraries.integers().between(-3, 60))
            .as(
                (h, at, c, cut) -> {
                  String s = h.substring(0, at) + c + h.substring(at + 1);
                  return cut < 0 ? s : s.substring(0, Math.min(cut, s.length()));
                });
    return Arbitraries.oneOf(
        Arbitraries.strings().ofMaxLength(80),
        Arbitraries.strings().withChars(HEX + "- \tF").ofMinLength(50).ofMaxLength(60),
        mutated,
        Arbitraries.of("", "-", " ", "--", "-00", "-" + "f".repeat(30)));
  }
}
