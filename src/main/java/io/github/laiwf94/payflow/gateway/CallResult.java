package io.github.laiwf94.payflow.gateway;

import java.time.Duration;

/**
 * What a call to another system achieved, from the caller's point of view. The split between {@link
 * Transient} and {@link Unknown} is the important one: after a transient failure the call can
 * simply be retried; after an unknown one the caller has to find out what happened first.
 */
public sealed interface CallResult<T> {

  /** The call was applied and answered. */
  record Success<T>(T value) implements CallResult<T> {}

  /** A definite no from the other side (declined, out of stock, invalid state). */
  record Rejected<T>(String code, String message) implements CallResult<T> {}

  /**
   * Definitely not applied: connection refused, or 503 or 429 without a {@code Retry-After}. Safe
   * to retry as is.
   */
  record Transient<T>(String reason) implements CallResult<T> {}

  /**
   * Definitely not applied, because a limit on calls to the other side was reached. Either this
   * instance already had as many calls in flight to it as its bulkhead allows, or the other side
   * answered 429 or 503 with a {@code Retry-After}, or it did so earlier and that pause has not
   * ended yet. In the first and last case the call was not even sent. Nothing was attempted, so the
   * caller should try again after {@code retryAfter} without counting this as a failed attempt.
   */
  record Throttled<T>(String reason, Duration retryAfter) implements CallResult<T> {}

  /** May or may not have been applied: timeout after sending, 500, 502, 504. */
  record Unknown<T>(String reason) implements CallResult<T> {}
}
