package io.github.laiwf94.payflow.gateway;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import io.github.laiwf94.payflow.money.Money;
import io.github.laiwf94.payflow.sim.SimulatorKey;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.ObjectMapper;

/** Outcome classification against a server that answers whatever the test wants. */
class HttpDependencyTest {

  private HttpServer server;
  private final AtomicReference<Integer> status = new AtomicReference<>(200);
  private final AtomicReference<String> body = new AtomicReference<>("{}");
  private final AtomicReference<String> seenAuth = new AtomicReference<>();
  private final AtomicInteger requests = new AtomicInteger();
  private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

  @BeforeEach
  void start() throws IOException {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext(
        "/",
        ex -> {
          requests.incrementAndGet();
          seenAuth.set(ex.getRequestHeaders().getFirst("Authorization"));
          byte[] b = body.get().getBytes(StandardCharsets.UTF_8);
          ex.sendResponseHeaders(status.get(), b.length == 0 ? -1 : b.length);
          if (b.length > 0) {
            ex.getResponseBody().write(b);
          }
          ex.close();
        });
    // Requests are handled at once, each on its own thread, so a held one doesn't queue the rest.
    server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    server.start();
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  private HttpPaymentGateway gateway(String base) {
    return new HttpPaymentGateway(
        new HttpDependency(
            "payment",
            () -> base,
            () -> "secret-key",
            Duration.ofMillis(300),
            Duration.ofMillis(500),
            RestClient.builder(),
            new ObjectMapper(),
            new Bulkhead("payment", 4, Duration.ofMillis(20), meters)));
  }

  private String base() {
    return "http://127.0.0.1:" + server.getAddress().getPort();
  }

  @ParameterizedTest
  @CsvSource({
    "429, Transient",
    "503, Transient",
    "401, Transient",
    "403, Transient",
    "500, Unknown",
    "502, Unknown",
    "504, Unknown",
    "408, Unknown",
    "302, Unknown",
    "409, Rejected",
    "400, Rejected"
  })
  void classifiesStatuses(int code, String kind) {
    status.set(code);
    body.set("{\"error\":{\"code\":\"x\",\"message\":\"y\"}}");
    CallResult<PaymentInfo> r = gateway(base()).capture("k", "pay_1", 1);
    assertThat(r.getClass().getSimpleName()).isEqualTo(kind);
    assertThat(seenAuth.get()).isEqualTo("Bearer secret-key");
  }

  @Test
  void anOversizedAnswerIsNotBufferedAndCountsAsUnknown() {
    status.set(200);
    body.set("{\"id\":\"" + "x".repeat(HttpDependency.MAX_RESPONSE_BYTES) + "\"}");
    assertThat(gateway(base()).capture("k", "p", 1))
        .isEqualTo(new CallResult.Unknown<>("payment sent an oversized response"));
  }

  @Test
  void unreadableBodies() {
    status.set(200);
    body.set("not json");
    assertThat(gateway(base()).capture("k", "p", 1)).isInstanceOf(CallResult.Unknown.class);
    status.set(409);
    assertThat(gateway(base()).capture("k", "p", 1))
        .isEqualTo(new CallResult.Rejected<>("unreadable_error", "payment returned 409"));
    status.set(404);
    body.set("");
    assertThat(gateway(base()).findByReference("o"))
        .isEqualTo(new CallResult.Rejected<>("lookup_failed", ""));
  }

  @Test
  void aBodyOfTheWrongShapeIsAnError() {
    status.set(200);
    body.set("{\"amount\":\"lots\"}");
    assertThatThrownBy(() -> gateway(base()).capture("k", "p", 1))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void aDeclineWithoutACodeFallsBack() {
    status.set(402);
    body.set("{}");
    assertThat(gateway(base()).authorize("k", "o", Money.of(1, "EUR"), "pm"))
        .isEqualTo(new CallResult.Rejected<>("card_declined", ""));
  }

  @Test
  void refusedConnectionIsTransient() throws IOException {
    int port;
    try (ServerSocket s = new ServerSocket(0)) {
      port = s.getLocalPort();
    }
    assertThat(gateway("http://127.0.0.1:" + port).capture("k", "p", 1))
        .isInstanceOf(CallResult.Transient.class);
  }

  @Test
  void slowAnswerIsUnknown() {
    server.createContext(
        "/slow",
        ex -> {
          try {
            Thread.sleep(1500);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          ex.sendResponseHeaders(200, -1);
          ex.close();
        });
    assertThat(gateway(base() + "/slow").capture("k", "p", 1))
        .isInstanceOf(CallResult.Unknown.class);
  }

  /** A dependency on {@code base} whose bulkhead lets {@code limit} calls through at once. */
  private HttpDependency limited(String name, String base, int limit) {
    return new HttpDependency(
        name,
        () -> base,
        () -> "secret-key",
        Duration.ofMillis(300),
        Duration.ofSeconds(5),
        RestClient.builder(),
        new ObjectMapper(),
        new Bulkhead(name, limit, Duration.ofMillis(20), meters));
  }

  private double inFlight(String name) {
    return meters.get("payflow.dependency.in_flight").tag("dependency", name).gauge().value();
  }

  @Test
  void aFullBulkheadAnswersAtOnceWithoutSending() throws Exception {
    CountDownLatch release = new CountDownLatch(1);
    server.createContext(
        "/held",
        ex -> {
          requests.incrementAndGet();
          try {
            release.await(10, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          byte[] b =
              "{\"id\":\"pay_1\",\"amount\":1,\"captured\":1,\"refunded\":0}"
                  .getBytes(StandardCharsets.UTF_8);
          ex.sendResponseHeaders(200, b.length);
          ex.getResponseBody().write(b);
          ex.close();
        });
    HttpPaymentGateway slow = new HttpPaymentGateway(limited("slow", base() + "/held", 2));
    HttpPaymentGateway other = new HttpPaymentGateway(limited("other", base(), 2));
    try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
      List<Future<CallResult<PaymentInfo>>> held = new ArrayList<>();
      for (int i = 0; i < 2; i++) {
        held.add(pool.submit(() -> slow.capture("k", "pay_1", 1)));
      }
      org.awaitility.Awaitility.await()
          .atMost(Duration.ofSeconds(5))
          .until(() -> requests.get() == 2 && inFlight("slow") == 2);

      long started = System.nanoTime();
      CallResult<PaymentInfo> turnedAway = slow.capture("k", "pay_1", 1);
      assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(1));
      assertThat(turnedAway).isInstanceOf(CallResult.Throttled.class);
      CallResult.Throttled<PaymentInfo> t = (CallResult.Throttled<PaymentInfo>) turnedAway;
      assertThat(t.reason()).isEqualTo("slow has 2 calls in flight");
      assertThat(t.retryAfter()).isBetween(Duration.ofMillis(20), Duration.ofMillis(40));
      assertThat(requests).as("never sent").hasValue(2);
      assertThat(
              meters
                  .get("payflow.dependency.bulkhead.rejected")
                  .tag("dependency", "slow")
                  .counter()
                  .count())
          .isOne();

      // Another dependency's calls are not held up by the slow one.
      status.set(200);
      body.set("{\"id\":\"pay_2\",\"amount\":1,\"captured\":1,\"refunded\":0}");
      assertThat(other.capture("k", "pay_2", 1)).isInstanceOf(CallResult.Success.class);
      assertThat(inFlight("other")).isZero();

      release.countDown();
      for (Future<CallResult<PaymentInfo>> f : held) {
        assertThat(f.get(10, TimeUnit.SECONDS)).isInstanceOf(CallResult.Success.class);
      }
    }
    assertThat(inFlight("slow")).isZero();
    assertThat(slow.capture("k", "pay_1", 1)).isInstanceOf(CallResult.Success.class);
  }

  @Test
  void everyCallGivesItsPermitBack() throws IOException {
    HttpDependency one = limited("payment", base(), 1);
    HttpPaymentGateway g = new HttpPaymentGateway(one);
    status.set(500);
    assertThat(g.capture("k", "p", 1)).isInstanceOf(CallResult.Unknown.class);
    status.set(409);
    assertThat(g.capture("k", "p", 1)).isInstanceOf(CallResult.Rejected.class);
    status.set(200);
    body.set("not json");
    assertThat(g.capture("k", "p", 1)).isInstanceOf(CallResult.Unknown.class);
    body.set("{\"amount\":\"lots\"}");
    assertThatThrownBy(() -> g.capture("k", "p", 1)).isInstanceOf(IllegalStateException.class);
    int port;
    try (ServerSocket s = new ServerSocket(0)) {
      port = s.getLocalPort();
    }
    HttpDependency refused = limited("refused", "http://127.0.0.1:" + port, 1);
    assertThat(new HttpPaymentGateway(refused).capture("k", "p", 1))
        .isInstanceOf(CallResult.Transient.class);
    assertThat(new HttpPaymentGateway(refused).capture("k", "p", 1))
        .as("the refused call's permit came back")
        .isInstanceOf(CallResult.Transient.class);
    body.set("{\"id\":\"p\",\"amount\":1,\"captured\":1,\"refunded\":0}");
    assertThat(g.capture("k", "p", 1)).isInstanceOf(CallResult.Success.class);
    assertThat(inFlight("payment")).isZero();
    assertThat(meters.find("payflow.dependency.bulkhead.rejected").counters())
        .allMatch(c -> c.count() == 0);
  }

  private static DependencyProperties.Endpoint endpoint(String baseUrl, String apiKey) {
    return new DependencyProperties.Endpoint(
        baseUrl, apiKey, Duration.ofSeconds(1), Duration.ofSeconds(1), 128, Duration.ofMillis(50));
  }

  @Test
  void endpointBulkheadSettings() {
    var ep =
        new org.springframework.boot.context.properties.bind.Binder(
                new org.springframework.boot.context.properties.source
                    .MapConfigurationPropertySource(
                    java.util.Map.of("payflow.dependencies.payment.base-url", "http://pay.test")))
            .bindOrCreate("payflow.dependencies", DependencyProperties.class)
            .payment();
    assertThat(ep.baseUrl()).isEqualTo("http://pay.test");
    assertThat(ep.maxConcurrentCalls()).isEqualTo(128);
    assertThat(ep.busyRetryDelay()).isEqualTo(Duration.ofMillis(50));
    for (int bad : new int[] {0, -1, 10_001}) {
      assertThatThrownBy(
              () ->
                  new DependencyProperties.Endpoint(
                      "", "", Duration.ZERO, Duration.ZERO, bad, Duration.ofMillis(50)))
          .as("%d calls", bad)
          .isInstanceOf(IllegalArgumentException.class);
    }
    for (Duration bad : new Duration[] {Duration.ZERO, Duration.ofSeconds(11)}) {
      assertThatThrownBy(
              () -> new DependencyProperties.Endpoint("", "", Duration.ZERO, Duration.ZERO, 1, bad))
          .as("%s", bad)
          .isInstanceOf(IllegalArgumentException.class);
    }
    assertThat(
            new DependencyProperties.Endpoint(
                    "", "", Duration.ZERO, Duration.ZERO, 10_000, Duration.ofMillis(1))
                .maxConcurrentCalls())
        .isEqualTo(10_000);
  }

  @Test
  void baseUrlValidation() {
    assertThat(GatewayConfig.validated("p", "https://pay.example.test/v1/"))
        .isEqualTo("https://pay.example.test/v1");
    for (String bad :
        new String[] {
          "ftp://x",
          "http://user:pw@host",
          "http://host/?q=1",
          "http://host/#f",
          "not a uri",
          "/rel"
        }) {
      assertThatThrownBy(() -> GatewayConfig.validated("p", bad))
          .as(bad)
          .isInstanceOf(IllegalStateException.class);
    }
  }

  @Test
  void configRequiresUrlAndKeyWithoutTheSimulator() {
    var none = new DefaultListableBeanFactory().getBeanProvider(SimulatorKey.class);
    var port = new GatewayConfig.LocalPort();
    assertThatThrownBy(
            () ->
                GatewayConfig.dependency(
                    "payment",
                    "/sim",
                    endpoint("", ""),
                    port,
                    none,
                    RestClient.builder(),
                    new ObjectMapper(),
                    meters))
        .hasMessageContaining("base-url is required");
    assertThatThrownBy(
            () ->
                GatewayConfig.dependency(
                    "payment",
                    "/sim",
                    endpoint("http://pay.test", ""),
                    port,
                    none,
                    RestClient.builder(),
                    new ObjectMapper(),
                    meters))
        .hasMessageContaining("api-key is required");
    assertThat(
            GatewayConfig.dependency(
                "payment",
                "/sim",
                endpoint("http://pay.test", "k"),
                port,
                none,
                RestClient.builder(),
                new ObjectMapper(),
                meters))
        .isNotNull();
    assertThatThrownBy(port::get).isInstanceOf(IllegalStateException.class);
  }
}
