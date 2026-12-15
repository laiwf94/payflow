package io.github.laiwf94.payflow.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.MDC;

/** The W3C Trace Context rules for reading, writing and nesting {@code traceparent}. */
class TraceContextTest {

  /** The example from the specification. */
  private static final String EXAMPLE = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

  @Test
  void readsTheSpecificationsExampleAndWritesItBack() {
    TraceContext c = TraceContext.parse(EXAMPLE).orElseThrow();
    assertThat(c.traceId()).isEqualTo("4bf92f3577b34da6a3ce929d0e0e4736");
    assertThat(c.spanId()).isEqualTo("00f067aa0ba902b7");
    assertThat(c.sampled()).isTrue();
    assertThat(c.header()).isEqualTo(EXAMPLE);
    assertThat(c).hasToString(EXAMPLE);
  }

  @Test
  void anUnsampledContextStaysUnsampled() {
    TraceContext c =
        TraceContext.parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00").orElseThrow();
    assertThat(c.sampled()).isFalse();
    assertThat(c.child().sampled()).isFalse();
    assertThat(c.child().header()).endsWith("-00");
  }

  @Test
  void spacesAndTabsAroundTheValueAreIgnored() {
    assertThat(TraceContext.parse(" \t" + EXAMPLE + "\t "))
        .map(TraceContext::header)
        .hasValue(EXAMPLE);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "",
        "00",
        // upper case hex
        "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00F067AA0BA902B7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0A",
        "0A-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        // all-zero ids
        "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
        // version ff is forbidden
        "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        // version 00 has exactly four fields
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
        // wrong lengths and separators
        "00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e47366-00f067aa0ba902b-01",
        "00_4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736_00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7_01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-001",
        // not hex
        "00-4bf92f3577b34da6a3ce929d0e0e473g-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902bz-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0x",
        "0x-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        // a future version may add fields, but only after a dash
        "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01x"
      })
  void anInvalidValueIsNoContext(String header) {
    assertThat(TraceContext.parse(header)).isEmpty();
  }

  @Test
  void noHeaderIsNoContext() {
    assertThat(TraceContext.parse(null)).isEmpty();
  }

  @Test
  void aLaterVersionIsReadForItsFirstFourFieldsAndWrittenAsVersion00() {
    String v1 = "cc-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-what-the-future-holds";
    assertThat(TraceContext.parse(v1)).map(TraceContext::header).hasValue(EXAMPLE);
    String bare = "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    assertThat(TraceContext.parse(bare)).map(TraceContext::header).hasValue(EXAMPLE);
  }

  @Test
  void reservedFlagsAreDroppedAndTheTwoDefinedOnesKept() {
    assertThat(
            TraceContext.parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-ff")
                .map(TraceContext::header))
        .hasValue("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-03");
    assertThat(
            TraceContext.parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-fc")
                .map(TraceContext::header))
        .hasValue("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00");
  }

  @Test
  void aRootIsAValidSampledRandomTraceAndEveryRootIsNew() {
    Set<String> traces = new HashSet<>();
    for (int i = 0; i < 1_000; i++) {
      TraceContext root = TraceContext.root();
      assertThat(TraceContext.parse(root.header())).hasValue(root);
      assertThat(root.header()).matches("00-[0-9a-f]{32}-[0-9a-f]{16}-03");
      traces.add(root.traceId());
    }
    assertThat(traces).hasSize(1_000);
  }

  @Test
  void aChildKeepsTheTraceAndFlagsWithANewSpan() {
    TraceContext parent = TraceContext.parse(EXAMPLE).orElseThrow();
    Set<String> spans = new HashSet<>();
    for (int i = 0; i < 1_000; i++) {
      TraceContext child = parent.child();
      assertThat(child.traceId()).isEqualTo(parent.traceId());
      assertThat(child.flags()).isEqualTo(parent.flags());
      assertThat(child.spanId()).isNotEqualTo(parent.spanId());
      spans.add(child.spanId());
    }
    assertThat(spans).hasSize(1_000);
  }

  @Test
  void theConstructorRefusesWhatCouldNotBeWritten() {
    String trace = "4bf92f3577b34da6a3ce929d0e0e4736";
    String span = "00f067aa0ba902b7";
    assertThatThrownBy(() -> new TraceContext(null, span, 1))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new TraceContext(trace + "0", span, 1))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new TraceContext("0".repeat(32), span, 1))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new TraceContext(trace, span.toUpperCase(java.util.Locale.ROOT), 1))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new TraceContext(trace, span + "0", 1))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new TraceContext(trace, "0".repeat(16), 1))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new TraceContext(trace, span, 4))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void scopesNestAndRestoreTheLoggingContext() {
    assertThat(Traces.current()).isEmpty();
    assertThat(Traces.outgoing()).isEmpty();
    TraceContext outer = TraceContext.root();
    Traces.Scope a = Traces.open(outer);
    try {
      assertThat(Traces.current()).hasValue(outer);
      assertThat(MDC.get(Traces.TRACE_ID)).isEqualTo(outer.traceId());
      assertThat(MDC.get(Traces.SPAN_ID)).isEqualTo(outer.spanId());
      Optional<TraceContext> sent = Traces.outgoing().flatMap(TraceContext::parse);
      assertThat(sent).map(TraceContext::traceId).hasValue(outer.traceId());
      assertThat(sent).map(TraceContext::spanId).isNotEqualTo(Optional.of(outer.spanId()));

      Traces.Scope b = Traces.openChildOf(EXAMPLE);
      try {
        assertThat(MDC.get(Traces.TRACE_ID)).isEqualTo("4bf92f3577b34da6a3ce929d0e0e4736");
        assertThat(MDC.get(Traces.SPAN_ID)).isNotEqualTo("00f067aa0ba902b7");
      } finally {
        b.close();
      }
      assertThat(Traces.current()).hasValue(outer);
      assertThat(MDC.get(Traces.SPAN_ID)).isEqualTo(outer.spanId());
    } finally {
      a.close();
    }
    assertThat(Traces.current()).isEmpty();
    assertThat(MDC.get(Traces.TRACE_ID)).isNull();
    assertThat(MDC.get(Traces.SPAN_ID)).isNull();
  }

  @Test
  void anOrderWithoutAStoredContextStartsATraceOfItsOwn() {
    for (String stored : new String[] {null, "not a traceparent"}) {
      Traces.Scope s = Traces.openChildOf(stored);
      try {
        assertThat(Traces.current()).isPresent();
        assertThat(Traces.current().orElseThrow().traceId())
            .isNotEqualTo("4bf92f3577b34da6a3ce929d0e0e4736");
      } finally {
        s.close();
      }
    }
    assertThat(Traces.current()).isEmpty();
  }
}
