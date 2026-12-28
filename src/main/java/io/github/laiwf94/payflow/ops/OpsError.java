package io.github.laiwf94.payflow.ops;

import java.util.Locale;

/**
 * The error codes of the operator API, in the merchant API's shape ({@code
 * {"error":{"code","message","request_id"}}}) but a list of their own: the operator API is not part
 * of the merchant contract and can change with the operations it offers.
 */
public enum OpsError {
  /** No operator key, or one that isn't configured. */
  UNAUTHENTICATED(401),

  /** No operator keys are configured, so the operator API is switched off. */
  OPS_DISABLED(403),

  /** A parameter or the body is missing, malformed or out of range. */
  INVALID_REQUEST(400),

  /** No order has that id. */
  ORDER_NOT_FOUND(404),

  /** No API key has that id. */
  API_KEY_NOT_FOUND(404),

  /** No event replay has that id. */
  EVENT_REPLAY_NOT_FOUND(404),

  /** No reconciliation finding has that id. */
  FINDING_NOT_FOUND(404),

  /** No operation at that path and method. */
  NOT_FOUND(404),

  /** The order changed since the operator read it; read it again and decide again. */
  VERSION_CONFLICT(409),

  /** A worker holds a live lease on the order and its step may be running right now. */
  ORDER_LEASED(409),

  /** The order is finished, so there is nothing to retry. */
  NOT_RETRYABLE(409),

  /** The order is finished or already compensating, so it can't be resolved. */
  NOT_RESOLVABLE(409),

  /** The event replay isn't in a state the action applies to, such as resuming a running one. */
  EVENT_REPLAY_STATE(409),

  /** The finding is already resolved (to resolve it) or open (to reopen it). */
  FINDING_STATE(409),

  /** The replay starts before the oldest events still kept ({@code payflow.outbox.retention}). */
  OUTSIDE_REPLAY_WINDOW(422);

  private final int status;

  OpsError(int status) {
    this.status = status;
  }

  public int status() {
    return status;
  }

  public String code() {
    return name().toLowerCase(Locale.ROOT);
  }
}
