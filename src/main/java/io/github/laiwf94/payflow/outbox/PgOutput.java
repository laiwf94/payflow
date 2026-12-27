package io.github.laiwf94.payflow.outbox;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * Decodes the messages of PostgreSQL's built-in logical decoding plugin, {@code pgoutput}, at
 * protocol version 1 with text values: the subset a relay of inserts needs.
 *
 * <p>A transaction arrives whole, after it commits, as {@code Begin}, its changes, then {@code
 * Commit}; transactions arrive in commit order. A {@code Relation} message describes a table's
 * columns before the first change to it in a session, and again whenever they change. A logical
 * message ({@code pg_logical_emit_message}, sent when the session asks for {@code messages}) is a
 * {@link LogicalMessage}; a non-transactional one arrives between transactions, after every
 * transaction whose commit record comes before it in the log. Every other message type (origin,
 * type, update, delete, truncate) is {@link Other}: the relay's publication only publishes inserts,
 * and those carry nothing a relay of inserts needs.
 *
 * <p>The format is in the PostgreSQL manual, "Logical Replication Message Formats".
 */
final class PgOutput {

  /** Microseconds from the Unix epoch to PostgreSQL's, 2000-01-01T00:00:00Z. */
  private static final long PG_EPOCH_MICROS = 946_684_800_000_000L;

  /** {@code timestamptz} as the server writes it with {@code DateStyle=ISO}, at any offset. */
  private static final DateTimeFormatter TIMESTAMPTZ =
      new DateTimeFormatterBuilder()
          .appendPattern("uuuu-MM-dd HH:mm:ss")
          .optionalStart()
          .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)
          .optionalEnd()
          .appendOffset("+HH:mm:ss", "+00")
          .toFormatter();

  /** A decoded message. */
  sealed interface Message {}

  /**
   * The start of a committed transaction.
   *
   * @param finalLsn where its commit record is
   * @param commitTime when it committed
   * @param xid its transaction id
   */
  record Begin(long finalLsn, Instant commitTime, int xid) implements Message {}

  /**
   * The end of a transaction.
   *
   * @param commitLsn where its commit record is
   * @param endLsn just past its commit record: confirming this tells the server never to send the
   *     transaction again
   * @param commitTime when it committed
   */
  record Commit(long commitLsn, long endLsn, Instant commitTime) implements Message {}

  /** A table's name and its columns, in the order an insert's values come in. */
  record Relation(int oid, String namespace, String name, List<String> columns) implements Message {

    Relation {
      columns = List.copyOf(columns);
    }

    /** The position of {@code column}, or an exception naming the table if it has none. */
    int index(String column) {
      int i = columns.indexOf(column);
      if (i < 0) {
        throw new IllegalStateException(namespace + "." + name + " has no column " + column);
      }
      return i;
    }
  }

  /** A new row of the table {@code relation}, its values in text form, SQL nulls as nulls. */
  record Insert(int relation, List<@Nullable String> values) implements Message {

    Insert {
      values = Collections.unmodifiableList(new ArrayList<>(values));
    }
  }

  /**
   * A message written with {@code pg_logical_emit_message}.
   *
   * @param transactional whether it was written as part of a transaction, and so arrives inside it
   * @param lsn where it is in the log
   * @param prefix what it is, as its writer named it
   * @param text its content, read as UTF-8
   */
  record LogicalMessage(boolean transactional, long lsn, String prefix, String text)
      implements Message {}

  /** A message the relay has no use for, by its type byte. */
  record Other(char type) implements Message {}

  private PgOutput() {}

  /** Decodes one message; the buffer is read from its position to its limit. */
  static Message decode(ByteBuffer in) {
    char type = (char) in.get();
    return switch (type) {
      case 'B' -> new Begin(in.getLong(), time(in.getLong()), in.getInt());
      case 'C' -> {
        in.get(); // flags, always 0
        yield new Commit(in.getLong(), in.getLong(), time(in.getLong()));
      }
      case 'R' -> relation(in);
      case 'I' -> insert(in);
      case 'M' -> message(in);
      default -> new Other(type);
    };
  }

  private static Relation relation(ByteBuffer in) {
    int oid = in.getInt();
    String namespace = string(in);
    String name = string(in);
    in.get(); // replica identity setting
    int n = Short.toUnsignedInt(in.getShort());
    List<String> columns = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      in.get(); // flags: part of the key or not
      columns.add(string(in));
      in.getInt(); // type oid
      in.getInt(); // type modifier
    }
    // An empty namespace means pg_catalog.
    return new Relation(oid, namespace.isEmpty() ? "pg_catalog" : namespace, name, columns);
  }

  private static Insert insert(ByteBuffer in) {
    int relation = in.getInt();
    char marker = (char) in.get();
    if (marker != 'N') {
      throw new IllegalStateException("an insert's tuple starts with N, not " + marker);
    }
    int n = Short.toUnsignedInt(in.getShort());
    List<@Nullable String> values = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      char kind = (char) in.get();
      switch (kind) {
        case 'n' -> values.add(null);
        case 't' -> {
          byte[] b = new byte[in.getInt()];
          in.get(b);
          values.add(new String(b, StandardCharsets.UTF_8));
        }
        // 'u' (an unchanged TOASTed value) only comes with updates, 'b' only when binary values
        // were asked for; neither can describe an insert in this session.
        default -> throw new IllegalStateException("unexpected value kind " + kind);
      }
    }
    return new Insert(relation, values);
  }

  private static LogicalMessage message(ByteBuffer in) {
    // Protocol 1 streams no transaction in progress, so there is no xid before the flags.
    boolean transactional = (in.get() & 1) != 0;
    long lsn = in.getLong();
    String prefix = string(in);
    byte[] content = new byte[in.getInt()];
    in.get(content);
    return new LogicalMessage(
        transactional, lsn, prefix, new String(content, StandardCharsets.UTF_8));
  }

  /** A NUL-terminated UTF-8 string. */
  private static String string(ByteBuffer in) {
    int start = in.position();
    int end = start;
    while (in.get(end) != 0) {
      end++;
    }
    byte[] b = new byte[end - start];
    in.get(b);
    in.get(); // the NUL
    return new String(b, StandardCharsets.UTF_8);
  }

  /** A server timestamp: microseconds since 2000-01-01T00:00:00Z. */
  static Instant time(long pgMicros) {
    long micros = pgMicros + PG_EPOCH_MICROS;
    return Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L))
        .plusNanos(Math.floorMod(micros, 1_000_000L) * 1000L);
  }

  /** A {@code timestamptz} value in text form, at whatever offset the session wrote it. */
  static Instant timestamptz(String text) {
    return OffsetDateTime.parse(text, TIMESTAMPTZ).toInstant();
  }
}
