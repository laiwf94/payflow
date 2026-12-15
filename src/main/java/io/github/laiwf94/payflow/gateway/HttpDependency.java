package io.github.laiwf94.payflow.gateway;

import io.github.laiwf94.payflow.observability.TraceContext;
import io.github.laiwf94.payflow.observability.Traces;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpTimeoutException;
import java.nio.channels.UnresolvedAddressException;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.util.UriComponentsBuilder;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * One remote dependency over HTTP, with the outcome rules in one place.
 *
 * <p>The rules lean towards "unknown": only a failure that provably happened before the request
 * reached the other side (no connection, or an explicit 503/429) counts as transient. Anything
 * after the request was sent, including a 500, may have been applied.
 *
 * <p>Calls go through the dependency's {@link Bulkhead}: when as many calls as it allows are
 * already in flight on this instance, the call is not sent and the answer is {@link
 * CallResult.Throttled}.
 *
 * <p>A 429 or 503 that carries a {@code Retry-After} is {@link CallResult.Throttled} too, not
 * {@link CallResult.Transient}: the provider has said when to come back, so the caller waits that
 * long without spending an attempt, and the dependency's {@link ProviderPause} stops every other
 * call to it on this instance until then. Without the header it stays transient.
 */
final class HttpDependency {

  private static final Logger log = LoggerFactory.getLogger(HttpDependency.class);

  /** Far above any real answer; a dependency can't make us buffer more than this. */
  static final int MAX_RESPONSE_BYTES = 1024 * 1024;

  /** Maps a 2xx or 4xx answer to a result. */
  interface Answer<T> {
    CallResult<T> map(int status, JsonNode body);
  }

  private final String name;
  private final Supplier<String> baseUrl;
  private final Supplier<String> apiKey;
  private final ObjectMapper json;
  private final RestClient client;
  private final Bulkhead bulkhead;
  private final ProviderPause pause;
  private final Clock clock;

  HttpDependency(
      String name,
      Supplier<String> baseUrl,
      Supplier<String> apiKey,
      Duration connectTimeout,
      Duration readTimeout,
      RestClient.Builder builder,
      ObjectMapper json,
      Bulkhead bulkhead,
      ProviderPause pause,
      Clock clock) {
    this.name = name;
    this.bulkhead = bulkhead;
    this.pause = pause;
    this.clock = clock;
    this.baseUrl = baseUrl;
    this.apiKey = apiKey;
    this.json = json;
    HttpClient http =
        HttpClient.newBuilder()
            .connectTimeout(connectTimeout)
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
    JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(http);
    factory.setReadTimeout(readTimeout);
    this.client = builder.clone().requestFactory(factory).build();
  }

  /**
   * Calls {@code base + path}. Path segments are encoded one by one, so an id that came back in a
   * response body can't add path components or a query.
   */
  <T> CallResult<T> call(
      HttpMethod method,
      Object body,
      Map<String, String> headers,
      Function<UriComponentsBuilder, UriComponentsBuilder> path,
      Answer<T> answer) {
    URI uri =
        path.apply(UriComponentsBuilder.fromUriString(baseUrl.get())).encode().build().toUri();
    if (!pause.allows()) {
      return new CallResult.Throttled<>(
          name + " asked us to pause for " + pause.remaining().toMillis() + " ms",
          pause.retryDelay());
    }
    if (!bulkhead.tryAcquire()) {
      return new CallResult.Throttled<>(
          name + " has " + bulkhead.limit() + " calls in flight", bulkhead.retryDelay());
    }
    long started = System.nanoTime();
    try {
      RestClient.RequestBodySpec req =
          client
              .method(method)
              .uri(uri)
              .header(HttpHeaders.AUTHORIZATION, "Bearer " + apiKey.get())
              .accept(MediaType.APPLICATION_JSON);
      headers.forEach(req::header);
      String correlationId = MDC.get("correlation_id");
      if (correlationId != null) {
        req.header("X-Request-Id", correlationId);
      }
      // Each call is a span of its own under the step that makes it.
      Traces.outgoing().ifPresent(t -> req.header(TraceContext.HEADER, t));
      if (body != null) {
        req.contentType(MediaType.APPLICATION_JSON).body(body);
      }
      return req.exchange(
          (request, response) -> {
            int status = response.getStatusCode().value();
            byte[] bytes = response.getBody().readNBytes(MAX_RESPONSE_BYTES + 1);
            if (bytes.length > MAX_RESPONSE_BYTES) {
              // Not read to the end, so we can't tell what it said: treat it as unanswered.
              return new CallResult.Unknown<>(name + " sent an oversized response");
            }
            return classify(
                status, response.getHeaders().getFirst(HttpHeaders.RETRY_AFTER), bytes, answer);
          },
          true);
    } catch (ResourceAccessException e) {
      return classifyIo(e);
    } finally {
      bulkhead.release(System.nanoTime() - started);
    }
  }

  <T> CallResult<T> classify(int status, String retryAfter, byte[] bytes, Answer<T> answer) {
    if (status == 429 || status == 503) {
      Optional<Duration> wait = RetryAfter.parse(retryAfter, clock.instant());
      if (wait.isEmpty()) {
        if (retryAfter != null) {
          log.warn(
              "{} returned {} with an unreadable Retry-After; retrying as usual", name, status);
        }
        return new CallResult.Transient<>(name + " returned " + status);
      }
      Duration paused = pause.pauseFor(wait.get());
      log.info(
          "{} returned {} asking for {} s; pausing calls to it for {} ms",
          name,
          status,
          wait.get().toSeconds(),
          paused.toMillis());
      return new CallResult.Throttled<>(
          name + " returned " + status + " with Retry-After", pause.retryDelay());
    }
    if (status == 401 || status == 403) {
      // Our credentials are wrong: retrying won't fix it, but failing the customer's order for
      // our own misconfiguration would be worse. Retry, and make noise.
      log.error("{} refused our credentials with {}", name, status);
      return new CallResult.Transient<>(name + " refused credentials");
    }
    if (status == 408 || status >= 500) {
      return new CallResult.Unknown<>(name + " returned " + status);
    }
    if (status < 200 || (status >= 300 && status < 400)) {
      return new CallResult.Unknown<>(name + " returned unexpected " + status);
    }
    JsonNode node;
    try {
      node = bytes.length == 0 ? json.nullNode() : json.readTree(bytes);
    } catch (JacksonException e) {
      return status < 300
          ? new CallResult.Unknown<>(name + " returned an unreadable body")
          : new CallResult.Rejected<>("unreadable_error", name + " returned " + status);
    }
    return answer.map(status, node);
  }

  private <T> CallResult<T> classifyIo(ResourceAccessException e) {
    for (Throwable t = e; t != null; t = t.getCause()) {
      if (t instanceof HttpConnectTimeoutException
          || t instanceof ConnectException
          || t instanceof UnresolvedAddressException) {
        return new CallResult.Transient<>(name + " unreachable");
      }
      if (t instanceof HttpTimeoutException) {
        return new CallResult.Unknown<>(name + " timed out");
      }
    }
    return new CallResult.Unknown<>(name + " connection failed after sending");
  }

  <T> T read(JsonNode node, Class<T> type) {
    try {
      return json.treeToValue(node, type);
    } catch (JacksonException e) {
      throw new IllegalStateException(name + " returned an unexpected body", e);
    }
  }

  /** The {@code error.code} and {@code error.message} of a provider error body. */
  static <T> CallResult<T> rejected(JsonNode body, String fallbackCode) {
    JsonNode err = body.path("error");
    return new CallResult.Rejected<>(
        err.path("code").asString(fallbackCode), err.path("message").asString(""));
  }
}
