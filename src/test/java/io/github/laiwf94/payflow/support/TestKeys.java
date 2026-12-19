package io.github.laiwf94.payflow.support;

/** API keys whose hashes are configured in the test {@code application.properties}. */
public final class TestKeys {

  public static final String ACME = "pf_test_acme_key_0123456789";
  public static final String GLOBEX = "pf_test_globex_key_0123456789";

  /** A merchant limited to one request per 1,000 seconds, to see the API's 429. */
  public static final String TIGHT = "pf_test_tight_key_0123456789";

  /** The operator {@code ops}, for the operator API on the management port. */
  public static final String OPERATOR = "pf_test_operator_key_0123456789";

  private TestKeys() {}
}
