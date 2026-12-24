package io.github.laiwf94.payflow.support;

import io.github.laiwf94.payflow.order.Orders;
import io.github.laiwf94.payflow.order.ShippingAddress;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Queue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;

/**
 * What no log line may ever hold, and the lines that held it.
 *
 * <p>A redaction can't reach a log line already written, so the rule is stronger than "after a
 * redaction": no personal value and no key material may be logged at all. {@link LogScanListener}
 * runs every line the suite's JVM writes to standard output or error, and every log of a child
 * process the suite starts, through {@link #scan}, and the test task fails on the report it writes
 * if anything was found.
 *
 * <p>Two kinds of needle are looked for. Values: the personal values of the shipping addresses
 * tests send (the {@link Api} client registers each one it posts) and use ({@link Orders#ADDRESS}),
 * and key material the suite configures (merchant and operator API keys, the sealing key, simulator
 * keys). Each value is matched as written and as JSON writes it, since structured log lines are
 * JSON. Values shorter than {@value #MIN_LENGTH} characters, such as a postal code of five digits,
 * are not looked for, because they turn up in log lines by chance (ports, counts, ids). Shapes:
 * payflow's own key formats, which catch keys made at run time that no test registered: generated
 * API keys ({@code pf_} and 43 base64url characters), webhook signing secrets ({@code whsec_}),
 * 32-byte sealing keys (43 base64 characters and {@code =}), and sealed values ({@code
 * sealed:v1:<key>:<nonce>:<ciphertext>}), whose ciphertext isn't a secret by itself but is the
 * personal value under a key.
 */
public final class LogScan {

  /** Shorter values are not looked for: they match by chance. */
  static final int MIN_LENGTH = 6;

  /** What a found needle was. */
  public enum Kind {
    PERSONAL("personal value"),
    KEY("key material");

    final String label;

    Kind(String label) {
      this.label = label;
    }
  }

  /** One finding: what matched, where, during which test, and the line with the match masked. */
  public record Leak(String what, String source, String test, String line) {
    @Override
    public String toString() {
      return what + " in " + source + " during " + test + ": " + line;
    }
  }

  private record Shape(String name, String hint, Pattern pattern) {}

  private static final List<Shape> SHAPES =
      List.of(
          new Shape("an API key", "pf_", Pattern.compile("pf_[A-Za-z0-9_-]{43}(?![A-Za-z0-9_-])")),
          new Shape(
              "a webhook signing secret", "whsec_", Pattern.compile("whsec_[A-Za-z0-9_-]{8,}")),
          new Shape(
              "a sealed value",
              "sealed:v1:",
              Pattern.compile(
                  "sealed:v1:[^:\\s\"\\\\]*:[A-Za-z0-9+/_=-]{8,}:[A-Za-z0-9+/_=-]{8,}")),
          new Shape(
              "a sealing key",
              "=",
              Pattern.compile("(?<![A-Za-z0-9+/])[A-Za-z0-9+/]{43}=(?![A-Za-z0-9+/=])")));

  private static final Values NEEDLES = new Values();
  private static final List<Leak> LEAKS = new CopyOnWriteArrayList<>();
  private static final List<Expectation> EXPECTED = new CopyOnWriteArrayList<>();
  private static volatile String currentTest = "(no test)";

  static {
    for (String v : configuredKeys()) {
      secret(v);
    }
    for (String v : List.of(TestKeys.ACME, TestKeys.GLOBEX, TestKeys.TIGHT, TestKeys.OPERATOR)) {
      secret(v);
    }
    personal(Orders.ADDRESS);
    // The saga tests' second address.
    personal("Bob Example");
  }

  private LogScan() {}

  /** Never log this: a key, a secret or anything that unlocks one. */
  public static void secret(String value) {
    NEEDLES.add(value, Kind.KEY);
  }

  /** Never log this: a name, street, city or postal code. */
  public static void personal(String value) {
    NEEDLES.add(value, Kind.PERSONAL);
  }

  /** Never log any personal field of this address; the country is not personal. */
  public static void personal(ShippingAddress a) {
    for (String v : new String[] {a.name(), a.line1(), a.line2(), a.city(), a.postalCode()}) {
      personal(v);
    }
  }

  /** Never log any personal field of the {@code shipping_address} objects in this JSON body. */
  public static void personal(JsonNode body) {
    if (body == null) {
      return;
    }
    if (body.isObject()) {
      JsonNode a = body.get("shipping_address");
      if (a != null && a.isObject()) {
        for (String field : List.of("name", "line1", "line2", "city", "postal_code")) {
          JsonNode v = a.get(field);
          if (v != null && v.isString()) {
            personal(v.asString());
          }
        }
      }
    }
    for (JsonNode child : body) {
      personal(child);
    }
  }

  /** The test whose lines are scanned now; set by {@link LogScanListener}. */
  static void running(String test) {
    currentTest = test;
  }

  /**
   * Every leak in one line of {@code source}. Each is recorded, unless an open {@link #expecting}
   * waits for its value, and returned.
   */
  public static List<Leak> scan(String line, String source) {
    List<Leak> found = new ArrayList<>();
    if (line.isEmpty()) {
      return found;
    }
    Map<String, String> hits = new LinkedHashMap<>();
    NEEDLES.find(line, hits);
    for (Shape s : SHAPES) {
      if (!line.contains(s.hint)) {
        continue;
      }
      Matcher m = s.pattern.matcher(line);
      while (m.find()) {
        hits.putIfAbsent(m.group(), s.name);
      }
    }
    if (hits.isEmpty()) {
      return found;
    }
    String masked = line;
    for (Map.Entry<String, String> h : hits.entrySet()) {
      masked = masked.replace(h.getKey(), "<" + h.getValue() + ">");
    }
    masked = masked.strip();
    if (masked.length() > 400) {
      masked = masked.substring(0, 400) + "...";
    }
    for (Map.Entry<String, String> h : hits.entrySet()) {
      Leak leak = new Leak(h.getValue(), source, currentTest, masked);
      found.add(leak);
      boolean expected = false;
      for (Expectation e : EXPECTED) {
        if (h.getKey().contains(e.value) || e.value.contains(h.getKey())) {
          e.seen.add(leak);
          expected = true;
        }
      }
      if (!expected) {
        LEAKS.add(leak);
      }
    }
    return found;
  }

  /** Every leak recorded so far. */
  public static List<Leak> leaks() {
    return List.copyOf(LEAKS);
  }

  /** How many values are looked for. */
  static int values() {
    return NEEDLES.size();
  }

  static int shapes() {
    return SHAPES.size();
  }

  /**
   * Leaks of {@code value} found while this is open are its own and not the suite's, for a test
   * that logs a value on purpose to see that the scan finds it.
   */
  public static Expectation expecting(String value) {
    Expectation e = new Expectation(value);
    EXPECTED.add(e);
    return e;
  }

  /** See {@link #expecting}. */
  public static final class Expectation implements AutoCloseable {
    private final String value;
    private final List<Leak> seen = new CopyOnWriteArrayList<>();

    private Expectation(String value) {
      this.value = value;
    }

    public List<Leak> seen() {
      return List.copyOf(seen);
    }

    @Override
    public void close() {
      EXPECTED.remove(this);
    }
  }

  /** The keys of the test {@code application.properties}, from the file itself. */
  private static List<String> configuredKeys() {
    Properties p = new Properties();
    try (InputStream in = LogScan.class.getResourceAsStream("/application.properties")) {
      if (in == null) {
        throw new IllegalStateException("no test application.properties on the classpath");
      }
      p.load(in);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    List<String> keys = new ArrayList<>();
    // id:base64key pairs, comma separated.
    for (String pair : p.getProperty("payflow.secret-keys", "").split(",", -1)) {
      int colon = pair.indexOf(':');
      if (colon > 0) {
        keys.add(pair.substring(colon + 1).strip());
      }
    }
    return keys;
  }

  /**
   * Finds every value of a set in a line in one pass (Aho-Corasick), however many values there are.
   * Values are added as written and as JSON escapes them; the automaton is rebuilt on the next
   * search after a value is added.
   */
  static final class Values {
    private final Map<String, Kind> values = new HashMap<>();
    private Automaton automaton;

    synchronized void add(String value, Kind kind) {
      if (value == null || value.strip().length() < MIN_LENGTH) {
        return;
      }
      for (String form : List.of(value, jsonEscaped(value))) {
        if (values.putIfAbsent(form, kind) == null) {
          automaton = null;
        }
      }
    }

    synchronized int size() {
      return values.size();
    }

    void find(String line, Map<String, String> hits) {
      Automaton a;
      synchronized (this) {
        if (automaton == null) {
          automaton = new Automaton(values);
        }
        a = automaton;
      }
      a.find(line, hits);
    }

    static String jsonEscaped(String s) {
      StringBuilder b = new StringBuilder();
      for (int i = 0; i < s.length(); i++) {
        char c = s.charAt(i);
        switch (c) {
          case '"' -> b.append("\\\"");
          case '\\' -> b.append("\\\\");
          case '\n' -> b.append("\\n");
          case '\r' -> b.append("\\r");
          case '\t' -> b.append("\\t");
          default -> {
            if (c < 0x20) {
              b.append(String.format(java.util.Locale.ROOT, "\\u%04x", (int) c));
            } else {
              b.append(c);
            }
          }
        }
      }
      return b.toString();
    }
  }

  private static final class Automaton {
    private final List<Map<Character, Integer>> next = new ArrayList<>();
    private final List<Integer> fail = new ArrayList<>();
    private final List<List<String>> out = new ArrayList<>();
    private final Map<String, Kind> kinds;

    Automaton(Map<String, Kind> values) {
      this.kinds = Map.copyOf(values);
      node();
      for (String v : kinds.keySet()) {
        int s = 0;
        for (int i = 0; i < v.length(); i++) {
          char c = v.charAt(i);
          Integer t = next.get(s).get(c);
          if (t == null) {
            t = node();
            next.get(s).put(c, t);
          }
          s = t;
        }
        out.get(s).add(v);
      }
      Queue<Integer> queue = new ArrayDeque<>();
      for (int t : next.get(0).values()) {
        fail.set(t, 0);
        queue.add(t);
      }
      while (!queue.isEmpty()) {
        int s = queue.remove();
        for (Map.Entry<Character, Integer> e : next.get(s).entrySet()) {
          int t = e.getValue();
          int f = fail.get(s);
          while (f != 0 && !next.get(f).containsKey(e.getKey())) {
            f = fail.get(f);
          }
          Integer g = next.get(f).get(e.getKey());
          fail.set(t, g != null && g != t ? g : 0);
          out.get(t).addAll(out.get(fail.get(t)));
          queue.add(t);
        }
      }
    }

    private int node() {
      next.add(new HashMap<>());
      fail.add(0);
      out.add(new ArrayList<>());
      return next.size() - 1;
    }

    void find(String line, Map<String, String> hits) {
      int s = 0;
      for (int i = 0; i < line.length(); i++) {
        char c = line.charAt(i);
        while (s != 0 && !next.get(s).containsKey(c)) {
          s = fail.get(s);
        }
        Integer t = next.get(s).get(c);
        s = t == null ? 0 : t;
        for (String v : out.get(s)) {
          hits.putIfAbsent(v, kinds.get(v).label);
        }
      }
    }
  }
}
