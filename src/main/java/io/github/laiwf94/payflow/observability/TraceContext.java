package io.github.laiwf94.payflow.observability;

import java.util.HexFormat;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;

/**
 * A W3C Trace Context position: the trace an operation belongs to, the span that is its immediate
 * parent, and the trace flags, as carried in a {@code traceparent} header (<a
 * href="https://www.w3.org/TR/trace-context/">W3C Trace Context</a>, version {@code 00}).
 *
 * <p>{@link #parse} follows the specification's receiving rules: lowercase hex only, a trace id and
 * a parent id that are not all zeros, version {@code ff} refused, and a version above {@code 00}
 * read for its first four fields as long as anything after them is separated by a dash. Anything
 * else is no context at all, and the receiver starts a new trace with {@link #root()}. Of the flags
 * only the two the specification defines are kept, {@code sampled} (0x01) and {@code random}
 * (0x02); the others are reserved and must be sent as zero. Contexts are always written as version
 * {@code 00}.
 *
 * <p>payflow records no spans of its own: a span id here names the unit of work (a request, a saga
 * pass, a provider call, a published event) so that logs and the systems it calls can be joined on
 * the trace id and ordered by parentage.
 */
public record TraceContext(String traceId, String spanId, int flags) {

  /** The HTTP and Kafka header name. */
  public static final String HEADER = "traceparent";

  static final int SAMPLED = 0x01;
  static final int RANDOM = 0x02;
  private static final int KNOWN_FLAGS = SAMPLED | RANDOM;

  /** A version {@code 00} header is exactly this long: 2 + 1 + 32 + 1 + 16 + 1 + 2. */
  private static final int LENGTH = 55;

  private static final HexFormat HEX = HexFormat.of();
  private static final String ZERO_TRACE = "0".repeat(32);
  private static final String ZERO_SPAN = "0".repeat(16);

  public TraceContext {
    if (!isLowerHex(traceId, 0, 32) || traceId.length() != 32 || traceId.equals(ZERO_TRACE)) {
      throw new IllegalArgumentException("trace id must be 32 lowercase hex digits, not all zero");
    }
    if (!isLowerHex(spanId, 0, 16) || spanId.length() != 16 || spanId.equals(ZERO_SPAN)) {
      throw new IllegalArgumentException("span id must be 16 lowercase hex digits, not all zero");
    }
    if ((flags & ~KNOWN_FLAGS) != 0) {
      throw new IllegalArgumentException("unknown trace flags: " + flags);
    }
  }

  /**
   * The context a {@code traceparent} value describes, or empty when the value is missing or not a
   * valid one. Leading and trailing spaces and tabs, which HTTP allows around a field value, are
   * ignored.
   */
  public static Optional<TraceContext> parse(String header) {
    if (header == null) {
      return Optional.empty();
    }
    String h = strip(header);
    if (h.length() < LENGTH || !isLowerHex(h, 0, 2)) {
      return Optional.empty();
    }
    String version = h.substring(0, 2);
    if (version.equals("ff")) {
      return Optional.empty();
    }
    if (version.equals("00") ? h.length() != LENGTH : h.length() > LENGTH && h.charAt(55) != '-') {
      return Optional.empty();
    }
    if (h.charAt(2) != '-' || h.charAt(35) != '-' || h.charAt(52) != '-') {
      return Optional.empty();
    }
    String traceId = h.substring(3, 35);
    String spanId = h.substring(36, 52);
    if (!isLowerHex(h, 3, 35)
        || !isLowerHex(h, 36, 52)
        || !isLowerHex(h, 53, 55)
        || traceId.equals(ZERO_TRACE)
        || spanId.equals(ZERO_SPAN)) {
      return Optional.empty();
    }
    int flags = Integer.parseInt(h, 53, 55, 16) & KNOWN_FLAGS;
    return Optional.of(new TraceContext(traceId, spanId, flags));
  }

  /**
   * The start of a new trace: a random trace id and span id, marked sampled (payflow logs every
   * operation, so the trace has been recorded) and random (both ids come from a uniform random
   * source, as level 2 of the specification defines it).
   */
  public static TraceContext root() {
    return new TraceContext(randomHex(16, ZERO_TRACE), randomHex(8, ZERO_SPAN), SAMPLED | RANDOM);
  }

  /** A new span in the same trace, with the same flags, whose parent is this one. */
  public TraceContext child() {
    return new TraceContext(traceId, randomHex(8, ZERO_SPAN), flags);
  }

  public boolean sampled() {
    return (flags & SAMPLED) != 0;
  }

  /** The {@code traceparent} header value for this context. */
  public String header() {
    return "00-" + traceId + "-" + spanId + "-" + HEX.toHexDigits((byte) flags);
  }

  @Override
  public String toString() {
    return header();
  }

  private static String randomHex(int bytes, String zero) {
    byte[] b = new byte[bytes];
    String hex;
    do {
      ThreadLocalRandom.current().nextBytes(b);
      hex = HEX.formatHex(b);
    } while (hex.equals(zero));
    return hex;
  }

  private static boolean isLowerHex(String s, int from, int to) {
    if (s == null || s.length() < to) {
      return false;
    }
    for (int i = from; i < to; i++) {
      char c = s.charAt(i);
      if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
        return false;
      }
    }
    return true;
  }

  private static String strip(String s) {
    int start = 0;
    int end = s.length();
    while (start < end && (s.charAt(start) == ' ' || s.charAt(start) == '\t')) {
      start++;
    }
    while (end > start && (s.charAt(end - 1) == ' ' || s.charAt(end - 1) == '\t')) {
      end--;
    }
    return s.substring(start, end);
  }
}
