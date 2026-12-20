package io.github.laiwf94.payflow.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.laiwf94.payflow.sim.SimulatorKey;
import io.github.laiwf94.payflow.support.Api;
import io.github.laiwf94.payflow.support.TestKeys;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jdbc.health.DataSourceHealthIndicator;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** Logs, metrics, health and what must never appear in logs, on the running application. */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "payflow.saga.enabled=true",
      "payflow.outbox.enabled=true",
      "payflow.timeline.enabled=true",
      "logging.level.io.github.laiwf94.payflow.timeline=DEBUG"
    })
@DirtiesContext
// Spring Boot turns metric exporters off in tests unless asked.
@AutoConfigureMetrics
@ExtendWith(OutputCaptureExtension.class)
class ObservabilityTest {

  private static final ObjectMapper JSON = new ObjectMapper();

  @LocalServerPort int port;
  @LocalManagementPort int managementPort;
  @Autowired SimulatorKey simulatorKey;
  @Autowired Environment env;
  @Autowired JdbcClient jdbc;
  @Autowired ApplicationContext context;

  private List<JsonNode> logLines(CapturedOutput output) {
    List<JsonNode> out = new ArrayList<>();
    for (String line : output.getAll().lines().toList()) {
      if (line.startsWith("{")) {
        try {
          out.add(JSON.readTree(line));
        } catch (Exception e) {
          // A line from another writer interleaved with ours; not a log record.
        }
      }
    }
    return out;
  }

  @Test
  void oneCorrelationIdFollowsTheOrderFromRequestToConsumer(CapturedOutput output) {
    Api api = new Api(port, TestKeys.ACME);
    String id =
        api.post("/v1/orders", Api.orderBody(), "X-Request-Id", "trace-0001")
            .json()
            .get("id")
            .asString();
    await()
        .atMost(Duration.ofSeconds(30))
        .until(() -> api.get("/v1/orders/" + id + "/events").json().get("data").size() == 5);
    await()
        .atMost(Duration.ofSeconds(10))
        .until(
            () ->
                logLines(output).stream()
                    .anyMatch(
                        l ->
                            l.path("logger_name").asString("").endsWith("TimelineConsumer")
                                && l.path("message").asString("").contains("order.completed")));

    List<JsonNode> traced =
        logLines(output).stream()
            .filter(l -> "trace-0001".equals(l.path("correlation_id").asString("")))
            .toList();
    Set<String> loggers =
        traced.stream()
            .map(l -> l.path("logger_name").asString(""))
            .map(n -> n.substring(n.lastIndexOf('.') + 1))
            .collect(Collectors.toSet());
    assertThat(loggers).contains("OrderService", "SagaWorker", "TimelineConsumer");
    assertThat(traced)
        .filteredOn(l -> l.path("logger_name").asString("").endsWith("SagaWorker"))
        .allMatch(l -> id.equals(l.path("order_id").asString("")));
    assertThat(traced)
        .filteredOn(l -> l.path("logger_name").asString("").endsWith("OrderService"))
        .allMatch(l -> "acme".equals(l.path("merchant_id").asString("")));

    String all = output.getAll();
    assertThat(all).doesNotContain(TestKeys.ACME);
    assertThat(all).doesNotContain(simulatorKey.value());
    assertThat(all).doesNotContain("Bearer ");

    String metrics = new Api(managementPort, null).get("/actuator/prometheus").body();
    assertThat(metrics)
        .contains("payflow_saga_transitions_total{")
        .contains("payflow_saga_step_seconds_count{")
        .contains("payflow_outbox_published_total")
        .contains("payflow_outbox_pending")
        .contains("payflow_idempotency_requests_total{")
        .contains("http_server_requests_seconds_count{");
  }

  @Test
  void oneTraceFollowsTheOrderThroughEveryProviderCallTheOutboxAndTheConsumer(
      CapturedOutput output) {
    TraceContext caller = TraceContext.root();
    Api api = new Api(port, TestKeys.ACME);
    String id =
        api.post(
                "/v1/orders",
                Api.orderBody(),
                "X-Request-Id",
                "trace-0002",
                TraceContext.HEADER,
                caller.header())
            .json()
            .get("id")
            .asString();
    await()
        .atMost(Duration.ofSeconds(30))
        .until(() -> api.get("/v1/orders/" + id + "/events").json().get("data").size() == 5);
    await()
        .atMost(Duration.ofSeconds(10))
        .until(
            () ->
                logLines(output).stream()
                    .anyMatch(
                        l ->
                            l.path("logger_name").asString("").endsWith("TimelineConsumer")
                                && id.equals(l.path("order_id").asString(""))
                                && l.path("message").asString("").contains("order.completed")));

    // The order keeps the request's own span, a child of the caller's.
    TraceContext request =
        TraceContext.parse(
                jdbc.sql("SELECT traceparent FROM orders WHERE id = :id")
                    .param("id", UUID.fromString(id))
                    .query(String.class)
                    .single())
            .orElseThrow();
    assertThat(request.traceId()).isEqualTo(caller.traceId());
    assertThat(request.spanId()).isNotEqualTo(caller.spanId());

    // Every provider call the saga made for it is a span of its own in that trace.
    List<Seen> calls = seen.stream().filter(c -> "trace-0002".equals(c.requestId())).toList();
    assertThat(calls)
        .extracting(
            c -> c.path().substring("/sim/".length(), c.path().indexOf('/', "/sim/".length())))
        .contains("inventory", "payments", "shipping");
    List<TraceContext> callSpans =
        calls.stream().map(c -> TraceContext.parse(c.traceparent()).orElseThrow()).toList();
    assertThat(callSpans).allMatch(c -> c.traceId().equals(caller.traceId()));
    assertThat(callSpans.stream().map(TraceContext::spanId).distinct().count())
        .isEqualTo(callSpans.size());
    assertThat(callSpans).noneMatch(c -> c.spanId().equals(request.spanId()));

    // So is every event in the outbox, which the relay sent as a Kafka header.
    List<TraceContext> eventSpans =
        jdbc
            .sql("SELECT traceparent FROM outbox WHERE aggregate_id = :id")
            .param("id", UUID.fromString(id))
            .query(String.class)
            .list()
            .stream()
            .map(t -> TraceContext.parse(t).orElseThrow())
            .toList();
    assertThat(eventSpans).hasSize(5).allMatch(c -> c.traceId().equals(caller.traceId()));
    assertThat(eventSpans.stream().map(TraceContext::spanId).distinct()).hasSize(5);

    // And the log lines of the request, the saga and the consumer all carry the trace id.
    List<JsonNode> traced =
        logLines(output).stream()
            .filter(l -> caller.traceId().equals(l.path(Traces.TRACE_ID).asString("")))
            .toList();
    Set<String> loggers =
        traced.stream()
            .map(l -> l.path("logger_name").asString(""))
            .map(n -> n.substring(n.lastIndexOf('.') + 1))
            .collect(Collectors.toSet());
    assertThat(loggers).contains("OrderService", "SagaWorker", "TimelineConsumer");
    assertThat(traced)
        .filteredOn(l -> l.path("logger_name").asString("").endsWith("OrderService"))
        .allMatch(l -> request.spanId().equals(l.path(Traces.SPAN_ID).asString("")));
    assertThat(traced)
        .filteredOn(l -> l.path("logger_name").asString("").endsWith("SagaWorker"))
        .allMatch(l -> id.equals(l.path("order_id").asString("")))
        .noneMatch(l -> request.spanId().equals(l.path(Traces.SPAN_ID).asString("")));
    Set<String> eventSpanIds =
        eventSpans.stream().map(TraceContext::spanId).collect(Collectors.toSet());
    assertThat(traced)
        .filteredOn(l -> l.path("logger_name").asString("").endsWith("TimelineConsumer"))
        .hasSize(5)
        .noneMatch(l -> eventSpanIds.contains(l.path(Traces.SPAN_ID).asString("")));
    // Nothing outside this order's work was logged in its trace.
    assertThat(logLines(output))
        .filteredOn(l -> l.has("order_id") && !id.equals(l.path("order_id").asString("")))
        .noneMatch(l -> caller.traceId().equals(l.path(Traces.TRACE_ID).asString("")));
  }

  @Test
  void aRequestWithoutAValidTraceparentStartsATraceOfItsOwn() {
    Api api = new Api(port, TestKeys.ACME);
    List<String> traces = new ArrayList<>();
    for (String given :
        new String[] {null, "00-00000000000000000000000000000000-00f067aa0ba902b7-01", "junk"}) {
      Api.Response r =
          given == null
              ? api.post("/v1/orders", Api.orderBody())
              : api.post("/v1/orders", Api.orderBody(), TraceContext.HEADER, given);
      assertThat(r.status()).isEqualTo(201);
      String stored =
          jdbc.sql("SELECT traceparent FROM orders WHERE id = :id")
              .param("id", UUID.fromString(r.json().get("id").asString()))
              .query(String.class)
              .single();
      TraceContext c = TraceContext.parse(stored).orElseThrow();
      assertThat(c.sampled()).isTrue();
      traces.add(c.traceId());
    }
    assertThat(traces).doesNotHaveDuplicates();
  }

  /** A request the simulated providers received. */
  record Seen(String path, String requestId, String traceparent) {}

  static final List<Seen> seen = new CopyOnWriteArrayList<>();

  /** Records the trace headers of every call to the simulated providers. */
  @TestConfiguration
  static class ProviderCalls {
    @Bean
    OncePerRequestFilter providerCalls() {
      return new OncePerRequestFilter() {
        @Override
        protected void doFilterInternal(
            HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException {
          if (req.getRequestURI().startsWith("/sim/")) {
            seen.add(
                new Seen(
                    req.getRequestURI(),
                    req.getHeader("X-Request-Id"),
                    req.getHeader(TraceContext.HEADER)));
          }
          chain.doFilter(req, res);
        }
      };
    }
  }

  @Test
  void healthIsPublicButEverythingElseIsOnTheLoopbackManagementPort() {
    Api main = new Api(port, null);
    assertThat(main.get("/livez").status()).isEqualTo(200);
    JsonNode live = main.get("/livez").json();
    assertThat(live.get("status").asString()).isEqualTo("UP");
    assertThat(live.at("/components/build/details/version").asString())
        .isEqualTo(System.getProperty("payflow.version"))
        .isNotEqualTo("unknown");
    // The version is the only detail on the public port.
    assertThat(live.get("components").propertyNames())
        .containsExactlyInAnyOrder("build", "livenessState");
    assertThat(live.at("/components/livenessState").propertyNames()).containsExactly("status");
    assertThat(main.get("/readyz").status()).isEqualTo(200);
    assertThat(main.get("/readyz").body()).isEqualTo("{\"status\":\"UP\"}");
    // Readiness's db check is the bounded one, and Spring Boot's unbounded one is not there.
    assertThat(context.getBean("dbHealthIndicator")).isInstanceOf(DatabaseHealth.class);
    assertThat(context.getBeanNamesForType(DataSourceHealthIndicator.class)).isEmpty();
    assertThat(main.get("/actuator/prometheus").status()).isEqualTo(404);
    assertThat(main.get("/actuator/health").status()).isEqualTo(404);

    Api management = new Api(managementPort, null);
    assertThat(management.get("/actuator/health").json().get("status").asString()).isEqualTo("UP");
    assertThat(management.get("/actuator/health").json().has("components")).isFalse();
    assertThat(management.get("/actuator/prometheus").status()).isEqualTo(200);
    for (String hidden :
        List.of("/actuator/env", "/actuator/beans", "/actuator/heapdump", "/actuator/loggers")) {
      assertThat(management.get(hidden).status()).as(hidden).isEqualTo(404);
    }
    assertThat(env.getProperty("management.server.address")).isEqualTo("127.0.0.1");
  }
}
