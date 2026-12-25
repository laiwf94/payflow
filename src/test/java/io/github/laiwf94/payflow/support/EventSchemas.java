package io.github.laiwf94.payflow.support;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * The published event schemas ({@code static/events/v<N>/}) and a validator for events against
 * them. It reads the keywords the schemas use, the same set {@code scripts/event_contract.py}
 * accepts: {@code $ref} (to another file, with an optional {@code #/...} pointer), {@code allOf},
 * {@code type}, {@code properties}, {@code required}, {@code enum}, {@code const}, {@code pattern},
 * {@code minimum}, {@code maximum}, {@code minLength}, {@code maxLength}, {@code minItems}, {@code
 * maxItems} and {@code items}; anything else fails the load. Like the script it folds every {@code
 * $ref} and {@code allOf} into one schema per type first, then checks values against that.
 *
 * <p>The published schemas leave objects open, since consumers must ignore fields they don't know.
 * Validation here is stricter: an event may carry no field its schema doesn't declare, so a field
 * added to an event without its schema fails the tests.
 */
public final class EventSchemas {

  private static final Set<String> ANNOTATIONS = Set.of("$schema", "title", "description");
  private static final Set<String> STRUCTURE = Set.of("$ref", "allOf", "$defs");
  private static final Set<String> CONSTRAINTS =
      Set.of(
          "type",
          "properties",
          "required",
          "enum",
          "const",
          "pattern",
          "minimum",
          "maximum",
          "minLength",
          "maxLength",
          "minItems",
          "maxItems",
          "items");
  private static final Pattern VERSION_DIR = Pattern.compile("v([1-9][0-9]*)");

  private static final ObjectMapper JSON = JsonMapper.builder().build();

  /** A type at a version, as events name it in {@code event_type} and {@code event_version}. */
  public record Key(String type, long version) implements Comparable<Key> {
    @Override
    public int compareTo(Key o) {
      int c = type.compareTo(o.type);
      return c != 0 ? c : Long.compare(version, o.version);
    }

    @Override
    public String toString() {
      return type + " v" + version;
    }
  }

  private final Map<Key, Map<String, Object>> byKey;

  private EventSchemas(Map<Key, Map<String, Object>> byKey) {
    this.byKey = byKey;
  }

  /** The schemas on the test classpath, as the jar ships them. */
  public static EventSchemas load() {
    try {
      var url = EventSchemas.class.getResource("/static/events");
      Objects.requireNonNull(url, "no static/events on the classpath");
      return load(Path.of(url.toURI()));
    } catch (URISyntaxException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The schemas under {@code root}, one directory per version. */
  public static EventSchemas load(Path root) {
    Map<String, Object> docs = new TreeMap<>();
    try (Stream<Path> files = Files.walk(root)) {
      for (Path f : files.filter(p -> p.toString().endsWith(".json")).toList()) {
        String rel = root.relativize(f).toString().replace('\\', '/');
        docs.put(rel, JSON.readValue(f.toFile(), Object.class));
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return of(docs);
  }

  /**
   * Schemas from documents by path ({@code v1/order.completed.json}). Each document whose folded
   * schema fixes {@code event_type} with a const is an event type, and must be {@code
   * v<version>/<type>.json}.
   */
  public static EventSchemas of(Map<String, Object> docs) {
    Map<Key, Map<String, Object>> out = new TreeMap<>();
    for (Map.Entry<String, Object> d : docs.entrySet()) {
      Map<String, Object> flat = flatten(docs, d.getKey(), d.getValue(), List.of());
      Map<String, Object> props = props(flat);
      Map<String, Object> type = map(props.get("event_type"));
      if (type == null || !type.containsKey("const")) {
        continue;
      }
      Map<String, Object> version = map(props.get("event_version"));
      if (version == null || !(version.get("const") instanceof Number n)) {
        throw new IllegalArgumentException(
            d.getKey() + ": an event schema fixes event_version with a const");
      }
      Key key = new Key((String) type.get("const"), n.longValue());
      String expected = "v" + key.version() + "/" + key.type() + ".json";
      String dir = d.getKey().contains("/") ? d.getKey().substring(0, d.getKey().indexOf('/')) : "";
      if (!d.getKey().equals(expected) || !VERSION_DIR.matcher(dir).matches()) {
        throw new IllegalArgumentException(d.getKey() + ": " + key + " belongs in " + expected);
      }
      out.put(key, flat);
    }
    return new EventSchemas(out);
  }

  /** Every type and version there is a schema for. */
  public Set<Key> keys() {
    return new TreeSet<>(byKey.keySet());
  }

  /** The event types, whatever their versions. */
  public Set<String> types() {
    Set<String> out = new TreeSet<>();
    byKey.keySet().forEach(k -> out.add(k.type()));
    return out;
  }

  /**
   * Why {@code event} doesn't follow the schema its {@code event_type} and {@code event_version}
   * name: one line per problem, none when it does.
   */
  public List<String> validate(JsonNode event) {
    if (!event.isObject()) {
      return List.of("$: an event is an object, not " + event.getNodeType());
    }
    JsonNode type = event.get("event_type");
    JsonNode version = event.get("event_version");
    if (type == null || !type.isString() || version == null || !version.isIntegralNumber()) {
      return List.of("$: no event_type and integer event_version to choose a schema by");
    }
    Key key = new Key(type.asString(), version.asLong());
    Map<String, Object> schema = byKey.get(key);
    if (schema == null) {
      return List.of("$: no schema for " + key);
    }
    List<String> errors = new ArrayList<>();
    check(event, schema, "$", errors);
    return errors;
  }

  // ---- folding $ref and allOf ----

  private static Map<String, Object> flatten(
      Map<String, Object> docs, String file, Object schemaObj, List<String> seen) {
    Map<String, Object> schema = map(schemaObj);
    if (schema == null) {
      throw new IllegalArgumentException(file + ": a schema must be an object");
    }
    Set<String> unknown = new TreeSet<>(schema.keySet());
    unknown.removeAll(ANNOTATIONS);
    unknown.removeAll(STRUCTURE);
    unknown.removeAll(CONSTRAINTS);
    if (!unknown.isEmpty()) {
      throw new IllegalArgumentException(file + ": unsupported keywords " + unknown);
    }
    List<Map<String, Object>> parts = new ArrayList<>();
    if (schema.get("$ref") instanceof String ref) {
      String key = file + " " + ref;
      if (seen.contains(key)) {
        throw new IllegalArgumentException(file + ": $ref " + ref + " is circular");
      }
      List<String> deeper = new ArrayList<>(seen);
      deeper.add(key);
      String[] target = resolveFile(docs, file, ref);
      parts.add(flatten(docs, target[0], pointer(docs, target[0], target[1], file, ref), deeper));
    }
    if (schema.get("allOf") instanceof List<?> branches) {
      for (Object b : branches) {
        parts.add(flatten(docs, file, b, seen));
      }
    }
    Map<String, Object> own = new LinkedHashMap<>();
    for (String k : CONSTRAINTS) {
      if (!schema.containsKey(k)) {
        continue;
      }
      Object v = schema.get(k);
      switch (k) {
        case "properties" -> {
          Map<String, Object> props = new LinkedHashMap<>();
          map(v).forEach((name, s) -> props.put(name, flatten(docs, file, s, seen)));
          own.put(k, props);
        }
        case "items" -> own.put(k, flatten(docs, file, v, seen));
        case "pattern" -> own.put(k, new TreeSet<>(List.of((String) v)));
        case "required" -> own.put(k, new TreeSet<>(strings(v)));
        default -> own.put(k, v);
      }
    }
    parts.add(own);
    Map<String, Object> out = new LinkedHashMap<>();
    for (Map<String, Object> p : parts) {
      out = merge(out, p, file);
    }
    return out;
  }

  private static String[] resolveFile(Map<String, Object> docs, String file, String ref) {
    int hash = ref.indexOf('#');
    String target = hash < 0 ? ref : ref.substring(0, hash);
    String fragment = hash < 0 ? "" : ref.substring(hash + 1);
    String resolved = file;
    if (!target.isEmpty()) {
      Path dir = Path.of(file).getParent();
      resolved =
          (dir == null ? Path.of(target) : dir.resolve(target))
              .normalize()
              .toString()
              .replace('\\', '/');
    }
    if (!docs.containsKey(resolved)) {
      throw new IllegalArgumentException(file + ": $ref " + ref + " names no schema");
    }
    return new String[] {resolved, fragment};
  }

  private static Object pointer(
      Map<String, Object> docs, String file, String fragment, String from, String ref) {
    Object node = docs.get(file);
    for (String part : fragment.split("/", -1)) {
      if (part.isEmpty()) {
        continue;
      }
      Map<String, Object> m = map(node);
      if (m == null || !m.containsKey(part)) {
        throw new IllegalArgumentException(from + ": $ref " + ref + " doesn't resolve");
      }
      node = m.get(part);
    }
    return node;
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> merge(
      Map<String, Object> a, Map<String, Object> b, String file) {
    Map<String, Object> out = new LinkedHashMap<>(a);
    for (Map.Entry<String, Object> e : b.entrySet()) {
      String k = e.getKey();
      Object v = e.getValue();
      if (!out.containsKey(k)) {
        out.put(k, v);
        continue;
      }
      Object mine = out.get(k);
      switch (k) {
        case "properties" -> {
          Map<String, Object> props = new LinkedHashMap<>(map(mine));
          map(v)
              .forEach(
                  (name, s) ->
                      props.merge(name, s, (x, y) -> merge(map(x), map(y), file + " " + name)));
          out.put(k, props);
        }
        case "items" -> out.put(k, merge(map(mine), map(v), file));
        case "required", "pattern" -> {
          TreeSet<String> both = new TreeSet<>((Set<String>) mine);
          both.addAll((Set<String>) v);
          out.put(k, both);
        }
        case "enum" ->
            out.put(k, ((List<Object>) mine).stream().filter(((List<?>) v)::contains).toList());
        case "minimum", "minLength", "minItems" ->
            out.put(k, Math.max(((Number) mine).longValue(), ((Number) v).longValue()));
        case "maximum", "maxLength", "maxItems" ->
            out.put(k, Math.min(((Number) mine).longValue(), ((Number) v).longValue()));
        default -> {
          if (!Objects.equals(mine, v)) {
            throw new IllegalArgumentException(
                file + ": allOf branches disagree on " + k + ": " + mine + " and " + v);
          }
        }
      }
    }
    if (out.containsKey("const")
        && out.get("enum") instanceof List<?> values
        && !values.contains(out.get("const"))) {
      throw new IllegalArgumentException(
          file + ": const " + out.get("const") + " is not one of its enum " + values);
    }
    return out;
  }

  // ---- validation ----

  @SuppressWarnings("unchecked")
  private static void check(JsonNode v, Map<String, Object> s, String path, List<String> errors) {
    if (s.get("type") instanceof String type && !typeMatches(v, type)) {
      errors.add(path + ": expected " + type + " but was " + v.getNodeType());
      return;
    }
    Object plain = JSON.treeToValue(v, Object.class);
    if (s.containsKey("const") && !sameValue(plain, s.get("const"))) {
      errors.add(path + ": " + plain + " is not " + s.get("const"));
    }
    if (s.get("enum") instanceof List<?> values
        && values.stream().noneMatch(x -> sameValue(plain, x))) {
      errors.add(path + ": " + plain + " is not one of " + values);
    }
    if (v.isString()) {
      String text = v.asString();
      for (String p : (Set<String>) s.getOrDefault("pattern", Set.of())) {
        if (!Pattern.compile(p).matcher(text).find()) {
          errors.add(path + ": " + text + " doesn't match " + p);
        }
      }
      bound(errors, path, "minLength", s, text.length(), true);
      bound(errors, path, "maxLength", s, text.length(), false);
    }
    if (v.isIntegralNumber()) {
      bound(errors, path, "minimum", s, v.asLong(), true);
      bound(errors, path, "maximum", s, v.asLong(), false);
    }
    if (v.isObject()) {
      Map<String, Object> props = props(s);
      for (String r : (Set<String>) s.getOrDefault("required", Set.of())) {
        if (!v.has(r)) {
          errors.add(path + ": missing required " + r);
        }
      }
      for (Map.Entry<String, JsonNode> f : v.properties()) {
        Map<String, Object> ps = map(props.get(f.getKey()));
        if (ps == null) {
          errors.add(path + ": " + f.getKey() + " is not in the schema");
        } else {
          check(f.getValue(), ps, path + "." + f.getKey(), errors);
        }
      }
    }
    if (v.isArray()) {
      bound(errors, path, "minItems", s, v.size(), true);
      bound(errors, path, "maxItems", s, v.size(), false);
      Map<String, Object> items = map(s.get("items"));
      for (int i = 0; i < v.size(); i++) {
        if (items != null) {
          check(v.get(i), items, path + "[" + i + "]", errors);
        }
      }
    }
  }

  private static void bound(
      List<String> errors,
      String path,
      String keyword,
      Map<String, Object> s,
      long actual,
      boolean lower) {
    if (s.get(keyword) instanceof Number n
        && (lower ? actual < n.longValue() : actual > n.longValue())) {
      errors.add(path + ": " + actual + (lower ? " is below " : " is above ") + keyword + " " + n);
    }
  }

  private static boolean sameValue(Object a, Object b) {
    if (a instanceof Number x && b instanceof Number y) {
      return x.longValue() == y.longValue() && x.doubleValue() == y.doubleValue();
    }
    return Objects.equals(a, b);
  }

  private static boolean typeMatches(JsonNode v, String type) {
    return switch (type) {
      case "object" -> v.isObject();
      case "array" -> v.isArray();
      case "string" -> v.isString();
      case "integer" -> v.isIntegralNumber();
      case "boolean" -> v.isBoolean();
      default -> throw new IllegalArgumentException("unsupported type " + type);
    };
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> map(Object o) {
    return o instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
  }

  private static Map<String, Object> props(Map<String, Object> s) {
    Map<String, Object> p = map(s.get("properties"));
    return p == null ? Map.of() : p;
  }

  private static List<String> strings(Object o) {
    List<String> out = new ArrayList<>();
    for (Object x : (List<?>) o) {
      out.add((String) x);
    }
    return out;
  }
}
