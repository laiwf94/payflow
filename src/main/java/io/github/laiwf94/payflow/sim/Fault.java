package io.github.laiwf94.payflow.sim;

/** What happens to one simulated call. */
public enum Fault {
  /** Applied and answered. */
  OK,
  /** Refused with 503 before anything happened. */
  ERROR,
  /**
   * Refused with 429 and {@code Retry-After: 1} before anything happened: the provider is rate
   * limiting us. Only by script; the rates never draw it.
   */
  THROTTLED,
  /**
   * Refused with 503 before anything happened, with a {@code Retry-After} in its HTTP-date form
   * about two seconds ahead: the provider is down for maintenance until then. Only by script.
   */
  UNAVAILABLE_UNTIL,
  /** Lost on the way in: nothing happened, but the caller never hears back. */
  UNKNOWN_BEFORE,
  /** Applied, then the answer is lost: the caller times out although the work was done. */
  UNKNOWN_AFTER
}
