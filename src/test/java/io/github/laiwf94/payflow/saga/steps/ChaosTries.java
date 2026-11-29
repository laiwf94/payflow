package io.github.laiwf94.payflow.saga.steps;

import net.jqwik.api.lifecycle.AroundPropertyHook;
import net.jqwik.api.lifecycle.PropertyExecutionResult;
import net.jqwik.api.lifecycle.PropertyExecutor;
import net.jqwik.api.lifecycle.PropertyLifecycleContext;

/**
 * Runs a property for the number of tries the system property {@value #PROPERTY} names, instead of
 * the number its annotation gives, so the gate runs the chaos property briefly and the nightly
 * workflow runs it long. Without the system property the annotation's tries stand.
 */
public final class ChaosTries implements AroundPropertyHook {

  public static final String PROPERTY = "payflow.chaos.tries";

  /** More than a night's worth; a typo should fail loudly rather than run for days. */
  static final int MAX = 1_000_000;

  @Override
  public PropertyExecutionResult aroundProperty(
      PropertyLifecycleContext context, PropertyExecutor property) {
    Integer tries = tries(System.getProperty(PROPERTY));
    if (tries != null) {
      context.attributes().setTries(tries);
    }
    return property.execute();
  }

  /**
   * The tries {@code value} asks for, or null when it is unset or blank.
   *
   * @throws IllegalArgumentException when it is not a whole number from 1 to {@value #MAX}
   */
  static Integer tries(String value) {
    if (value == null || value.isBlank()) {
      return null;
    }
    int n;
    try {
      n = Integer.parseInt(value.strip());
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(PROPERTY + " must be a whole number, not " + value, e);
    }
    if (n < 1 || n > MAX) {
      throw new IllegalArgumentException(PROPERTY + " must be from 1 to " + MAX + ", not " + n);
    }
    return n;
  }
}
