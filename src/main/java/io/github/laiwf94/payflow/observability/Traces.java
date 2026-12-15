package io.github.laiwf94.payflow.observability;

import java.util.Optional;
import org.slf4j.MDC;

/**
 * The trace the current thread is working in. {@link #open} makes a context current until the
 * returned scope is closed and puts its ids in the logging context as {@value #TRACE_ID} and
 * {@value #SPAN_ID}, so every log line written inside it carries them; closing puts back whatever
 * was current before, so scopes nest.
 *
 * <p>The request filter opens one per API request, the saga and refund workers one per order they
 * work on (from the {@code traceparent} the order was created with), and the event consumer one per
 * record. Outbound calls read {@link #current()} and send a child of it.
 */
public final class Traces {

  public static final String TRACE_ID = "trace_id";
  public static final String SPAN_ID = "span_id";

  private static final ThreadLocal<TraceContext> CURRENT = new ThreadLocal<>();

  private Traces() {}

  /** A scope opened by {@link #open}; closing it restores the context that was current before. */
  public interface Scope extends AutoCloseable {
    @Override
    void close();
  }

  /** The current thread's context, if one is open. */
  public static Optional<TraceContext> current() {
    return Optional.ofNullable(CURRENT.get());
  }

  /** Makes {@code context} current until the scope is closed. */
  public static Scope open(TraceContext context) {
    TraceContext previous = CURRENT.get();
    set(context);
    return () -> set(previous);
  }

  /**
   * Opens a new span under the stored {@code traceparent}, or a new trace when there is none or it
   * is not valid (an order created before trace context was recorded).
   */
  public static Scope openChildOf(String traceparent) {
    return open(
        TraceContext.parse(traceparent).map(TraceContext::child).orElseGet(TraceContext::root));
  }

  /** The {@code traceparent} for a call made from here: a child of the current span, if any. */
  public static Optional<String> outgoing() {
    return current().map(c -> c.child().header());
  }

  private static void set(TraceContext context) {
    if (context == null) {
      CURRENT.remove();
      MDC.remove(TRACE_ID);
      MDC.remove(SPAN_ID);
    } else {
      CURRENT.set(context);
      MDC.put(TRACE_ID, context.traceId());
      MDC.put(SPAN_ID, context.spanId());
    }
  }
}
