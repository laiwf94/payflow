package io.github.laiwf94.payflow.idempotency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.github.laiwf94.payflow.security.ApiKeyFilter;
import io.github.laiwf94.payflow.security.SecretBox;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.regex.Pattern;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.statistics.Statistics;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Fuzzing the two things the idempotency filter reads from a caller before anything else runs: the
 * {@code Idempotency-Key} header and the body it hashes.
 *
 * <ul>
 *   <li>A key of 1-255 printable ASCII characters without spaces is claimed exactly as sent; any
 *       other value, or none, is a 400 {@code invalid_argument} that touches neither the store nor
 *       the request.
 *   <li>The hash of a JSON body doesn't depend on key order or whitespace, does depend on every
 *       value, the method and the path, and nothing a caller sends makes it throw.
 * </ul>
 */
class IdempotencyKeyFuzzProperties {

  private static final Pattern VALID = Pattern.compile("[\\x21-\\x7e]{1,255}");
  private static final ObjectMapper JSON = new ObjectMapper();

  @Property(tries = 2000)
  void aKeyIsClaimedExactlyAsSentOrRefusedBeforeAnythingRuns(@ForAll("keys") String key)
      throws Exception {
    IdempotencyStore store = mock(IdempotencyStore.class);
    when(store.claim(any(), any(), any(), any(), any()))
        .thenReturn(new IdempotencyStore.Claim.Replay(201, "{\"id\":\"x\"}", "/v1/orders/x"));
    MockHttpServletRequest req = new MockHttpServletRequest("POST", "/v1/orders");
    if (key != null) {
      req.addHeader(IdempotencyFilter.HEADER, key);
    }
    req.setAttribute(ApiKeyFilter.MERCHANT_ATTRIBUTE, "acme");
    req.setContent("{}".getBytes(StandardCharsets.UTF_8));
    MockHttpServletResponse res = new MockHttpServletResponse();
    boolean[] ran = {false};
    filter(store).doFilter(req, res, (rq, rs) -> ran[0] = true);

    assertThat(ran[0]).as("a replay never runs the request").isFalse();
    if (key != null && VALID.matcher(key).matches()) {
      verify(store).claim(eq("acme"), eq(key), eq("POST"), eq("/v1/orders"), any());
      assertThat(res.getStatus()).isEqualTo(201);
      assertThat(res.getHeader(IdempotencyFilter.REPLAYED_HEADER)).isEqualTo("true");
      Statistics.label("key").collect("claimed");
    } else {
      verifyNoInteractions(store);
      assertThat(res.getStatus()).isEqualTo(400);
      JsonNode body = JSON.readTree(res.getContentAsString());
      assertThat(body.at("/error/code").asString()).isEqualTo("invalid_argument");
      Statistics.label("key").collect("refused");
    }
  }

  @Property(tries = 1000)
  void theHashIgnoresKeyOrderAndWhitespaceOnly(@ForAll("documents") Object doc, @ForAll long seed) {
    IdempotencyFilter filter = filter(mock(IdempotencyStore.class));
    Random r = new Random(seed);
    byte[] a = write(doc, r).getBytes(StandardCharsets.UTF_8);
    byte[] b = write(doc, r).getBytes(StandardCharsets.UTF_8);
    byte[] hash = filter.hash("POST", "/v1/orders", a);
    assertThat(filter.hash("POST", "/v1/orders", b))
        .as(
            "%s and %s",
            new String(a, StandardCharsets.UTF_8), new String(b, StandardCharsets.UTF_8))
        .isEqualTo(hash);
    assertThat(filter.hash("POST", "/v1/orders/x/cancel", a)).isNotEqualTo(hash);
    assertThat(filter.hash("PUT", "/v1/orders", a)).isNotEqualTo(hash);
    Object changed = changeOneValue(doc, r);
    if (!changed.equals(doc)) {
      assertThat(
              filter.hash("POST", "/v1/orders", write(changed, r).getBytes(StandardCharsets.UTF_8)))
          .as("a changed value is another request")
          .isNotEqualTo(hash);
    }
  }

  @Property(tries = 1000)
  void anyBodyHashesWithoutThrowing(@ForAll("bodies") byte[] body) {
    IdempotencyFilter filter = filter(mock(IdempotencyStore.class));
    byte[] first = filter.hash("POST", "/v1/orders", body);
    assertThat(first).hasSize(32);
    assertThat(filter.hash("POST", "/v1/orders", body.clone())).isEqualTo(first);
  }

  private static IdempotencyFilter filter(IdempotencyStore store) {
    return new IdempotencyFilter(
        store,
        mock(TransactionTemplate.class),
        JSON,
        new SimpleMeterRegistry(),
        SecretBox.of("k1:" + SecretBox.generateKey()));
  }

  /** Header values: valid keys at the edges of the rule, and values just outside it. */
  @Provide
  Arbitrary<String> keys() {
    net.jqwik.api.arbitraries.StringArbitrary printable =
        Arbitraries.strings().withCharRange('!', '~');
    return Arbitraries.oneOf(
        printable.ofMinLength(1).ofMaxLength(40),
        printable.ofMinLength(250).ofMaxLength(260),
        Arbitraries.strings().withCharRange(' ', '~').ofMinLength(1).ofMaxLength(40),
        Arbitraries.strings().ofMaxLength(40),
        printable
            .ofMinLength(1)
            .ofMaxLength(20)
            .flatMap(
                s ->
                    Arbitraries.of(" ", "\t", "\u0000", "\u007f", "\u00e9", "\u2028")
                        .map(bad -> s + bad)),
        Arbitraries.just(""),
        Arbitraries.just((String) null));
  }

  /** JSON values with nested objects and arrays; keys may need escaping. */
  @Provide
  Arbitrary<Object> documents() {
    return value(3).filter(v -> v instanceof Map<?, ?>);
  }

  private Arbitrary<Object> value(int depth) {
    Arbitrary<Object> leaf =
        Arbitraries.oneOf(
            Arbitraries.strings().ofMaxLength(12).map(s -> (Object) s),
            Arbitraries.longs().map(l -> (Object) l),
            Arbitraries.of(true, false).map(b -> (Object) b),
            Arbitraries.<Object>just(NULL));
    if (depth == 0) {
      return leaf;
    }
    Arbitrary<Object> object =
        Arbitraries.maps(Arbitraries.strings().ofMaxLength(8), value(depth - 1))
            .ofMaxSize(5)
            .map(m -> (Object) new LinkedHashMap<>(m));
    Arbitrary<Object> array = value(depth - 1).list().ofMaxSize(4).map(l -> (Object) l);
    return Arbitraries.frequencyOf(
        net.jqwik.api.Tuple.of(3, leaf),
        net.jqwik.api.Tuple.of(2, object),
        net.jqwik.api.Tuple.of(1, array));
  }

  /** Random bytes, broken JSON and valid JSON that isn't an object. */
  @Provide
  Arbitrary<byte[]> bodies() {
    return Arbitraries.oneOf(
        Arbitraries.bytes().array(byte[].class).ofMaxSize(200),
        Arbitraries.strings()
            .withChars("{}[]\":,0123456789eE.-+ \ttruefalsn\\u")
            .ofMaxLength(60)
            .map(s -> s.getBytes(StandardCharsets.UTF_8)),
        Arbitraries.of(
                "",
                "{",
                "[]",
                "null",
                "1e999999",
                "\"\\ud800\"",
                "{\"a\":1,\"a\":2}",
                "{}garbage",
                "[".repeat(2000))
            .map(s -> s.getBytes(StandardCharsets.UTF_8)));
  }

  /** JSON's null, which a map or list can't hold as Java's. */
  private enum JsonNull {
    NULL
  }

  private static final JsonNull NULL = JsonNull.NULL;

  /** The value as JSON, with keys in a random order and random whitespace between tokens. */
  private static String write(Object v, Random r) {
    StringBuilder out = new StringBuilder();
    write(v, r, out);
    return out.toString();
  }

  private static void write(Object v, Random r, StringBuilder out) {
    space(r, out);
    if (v instanceof JsonNull) {
      out.append("null");
    } else if (v instanceof String s) {
      out.append(JSON.writeValueAsString(s));
    } else if (v instanceof Long || v instanceof Boolean) {
      out.append(v);
    } else if (v instanceof Map<?, ?> m) {
      List<Map.Entry<?, ?>> entries = new ArrayList<>(m.entrySet());
      Collections.shuffle(entries, r);
      out.append('{');
      for (int i = 0; i < entries.size(); i++) {
        if (i > 0) {
          out.append(',');
        }
        space(r, out);
        out.append(JSON.writeValueAsString(entries.get(i).getKey()));
        space(r, out);
        out.append(':');
        write(entries.get(i).getValue(), r, out);
      }
      space(r, out);
      out.append('}');
    } else if (v instanceof List<?> l) {
      out.append('[');
      for (int i = 0; i < l.size(); i++) {
        if (i > 0) {
          out.append(',');
        }
        write(l.get(i), r, out);
      }
      space(r, out);
      out.append(']');
    } else {
      throw new IllegalArgumentException("not a JSON value: " + v);
    }
    space(r, out);
  }

  private static void space(Random r, StringBuilder out) {
    for (int n = r.nextInt(3); n > 0; n--) {
      out.append(" \t\n\r".charAt(r.nextInt(4)));
    }
  }

  /** A copy with one leaf replaced by a different value (or the same document if it has none). */
  private static Object changeOneValue(Object v, Random r) {
    if (v instanceof Map<?, ?> m && !m.isEmpty()) {
      List<?> keys = new ArrayList<>(m.keySet());
      Object k = keys.get(r.nextInt(keys.size()));
      Map<Object, Object> copy = new LinkedHashMap<>(m);
      copy.put(k, changeOneValue(m.get(k), r));
      return copy;
    }
    if (v instanceof List<?> l && !l.isEmpty()) {
      int i = r.nextInt(l.size());
      List<Object> copy = new ArrayList<>(l);
      copy.set(i, changeOneValue(l.get(i), r));
      return copy;
    }
    if (v instanceof Map<?, ?> || v instanceof List<?>) {
      return v;
    }
    if (v instanceof Long n) {
      return n == Long.MAX_VALUE ? Long.MIN_VALUE : n + 1;
    }
    if (v instanceof String s) {
      return s + "x";
    }
    if (v instanceof Boolean b) {
      return !b;
    }
    return Arrays.asList(1L);
  }
}
