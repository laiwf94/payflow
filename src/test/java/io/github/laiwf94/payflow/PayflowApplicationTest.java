package io.github.laiwf94.payflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.security.ApiKeys;
import io.github.laiwf94.payflow.security.MerchantKeys;
import io.github.laiwf94.payflow.support.Containers;
import io.github.laiwf94.payflow.support.LogScan;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class PayflowApplicationTest {

  @Autowired ApplicationContext context;
  @Autowired JdbcClient jdbc;

  /** A new, empty database on the shared server: no keys imported by any other test. */
  private String freshDatabase() {
    String db = "fresh_" + java.util.UUID.randomUUID().toString().replace("-", "");
    jdbc.sql("CREATE DATABASE " + db).update();
    return Containers.POSTGRES.getJdbcUrl().replaceFirst("/payflow(?=\\?|$)", "/" + db);
  }

  /**
   * Starts on the application's own configuration only, without the tests' properties: those give a
   * rate limit to a merchant this database has no key for. The background jobs stay off.
   */
  private static ConfigurableApplicationContext startOn(String url, String... more) {
    java.util.List<String> args =
        new java.util.ArrayList<>(
            java.util.List.of(
                "--spring.config.location=classpath:/application.yml",
                "--spring.main.web-application-type=none",
                "--spring.datasource.url=" + url,
                "--spring.datasource.username=payflow",
                "--spring.datasource.password=payflow",
                "--payflow.saga.enabled=false",
                "--payflow.outbox.enabled=false",
                "--payflow.timeline.enabled=false",
                "--payflow.webhooks.enabled=false",
                "--payflow.timers.enabled=false",
                "--payflow.archive.enabled=false",
                "--payflow.reencrypt.enabled=false"));
    args.addAll(java.util.List.of(more));
    if (args.stream().noneMatch(a -> a.startsWith("--payflow.operator-keys="))) {
      args.add("--payflow.operator-keys=ops:" + ApiKeys.hash("operator"));
    }
    return PayflowApplication.start(args.toArray(String[]::new));
  }

  @Test
  void withNoMerchantKeyAnywhereItStartsOnlyIfOperatorsCanCreateOne() {
    String url = freshDatabase();
    assertThatThrownBy(() -> startOn(url, "--payflow.api-keys=", "--payflow.operator-keys="))
        .rootCause()
        .hasMessageContaining("no merchant API keys")
        .hasMessageContaining("POST /ops/api-keys");
    try (var app = startOn(url, "--payflow.api-keys=")) {
      assertThat(app.getBean(MerchantKeys.class).size()).isZero();
    }
    // Imported on the next start, and kept: a start without the variable still has the key.
    String key = ApiKeys.generate();
    try (var app = startOn(url, "--payflow.api-keys=fresh:" + ApiKeys.hash(key))) {
      assertThat(app.getBean(MerchantKeys.class).authenticate(key)).contains("fresh");
    }
    try (var app = startOn(url, "--payflow.api-keys=", "--payflow.operator-keys=")) {
      assertThat(app.getBean(MerchantKeys.class).authenticate(key)).contains("fresh");
    }
  }

  @Test
  void contextStarts() {
    assertThat(context.getBean(PayflowApplication.class)).isNotNull();
  }

  @Test
  void startsStandaloneFromTheCommandLineArguments() {
    try (var app =
        PayflowApplication.start(
            "--spring.main.web-application-type=none",
            "--spring.datasource.url=" + Containers.POSTGRES.getJdbcUrl(),
            "--spring.datasource.username=payflow",
            "--spring.datasource.password=payflow")) {
      assertThat(app.isRunning()).isTrue();
    }
  }

  @Test
  void keygenPrintsAKeyAndTheMatchingConfigEntry() {
    String out = PayflowApplication.keygen("acme");
    String key = out.lines().findFirst().orElseThrow().substring("key:  ".length());
    assertThat(out).contains("PAYFLOW_API_KEYS entry: acme:" + ApiKeys.hash(key));
    assertThatThrownBy(() -> PayflowApplication.keygen("Not Valid"))
        .isInstanceOf(IllegalArgumentException.class);
    // Printing the new key once is the command's job, so the log scan finds it on standard
    // output: that one line, and nothing else, is expected here.
    try (var printed = LogScan.expecting("pf_")) {
      PayflowApplication.main(new String[] {"keygen", "acme"});
      System.out.flush();
      assertThat(printed.seen())
          .singleElement()
          .satisfies(
              l -> {
                assertThat(l.what()).isEqualTo("an API key");
                assertThat(l.line()).isEqualTo("key:  <an API key>");
              });
    }
  }
}
