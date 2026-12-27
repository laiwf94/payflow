package io.github.laiwf94.payflow.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.outbox.PgOutput.Begin;
import io.github.laiwf94.payflow.outbox.PgOutput.Commit;
import io.github.laiwf94.payflow.outbox.PgOutput.Insert;
import io.github.laiwf94.payflow.outbox.PgOutput.Other;
import io.github.laiwf94.payflow.outbox.PgOutput.Relation;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/** pgoutput messages built byte by byte, as the manual lays them out. */
class PgOutputTest {

  /** 2026-12-26T05:20:00.123456Z in microseconds since 2000-01-01T00:00:00Z. */
  private static final long PG_MICROS = 851_577_600_123_456L;

  private static final Instant AT = Instant.parse("2026-12-26T05:20:00.123456Z");

  private static ByteBuffer message(Writer body) {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(bytes)) {
      body.write(out);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return ByteBuffer.wrap(bytes.toByteArray());
  }

  @FunctionalInterface
  private interface Writer {
    void write(DataOutputStream out) throws IOException;
  }

  private static void string(DataOutputStream out, String s) throws IOException {
    out.write(s.getBytes(StandardCharsets.UTF_8));
    out.writeByte(0);
  }

  @Test
  void timestampsCountMicrosecondsFromTheYear2000() {
    assertThat(PgOutput.time(0)).isEqualTo(Instant.parse("2000-01-01T00:00:00Z"));
    assertThat(PgOutput.time(PG_MICROS)).isEqualTo(AT);
    assertThat(PgOutput.time(-1)).isEqualTo(Instant.parse("1999-12-31T23:59:59.999999Z"));
  }

  @Test
  void beginAndCommit() {
    ByteBuffer begin =
        message(
            out -> {
              out.writeByte('B');
              out.writeLong(0x16B3748L);
              out.writeLong(PG_MICROS);
              out.writeInt(-2); // an xid past 2^31 reads as negative
            });
    assertThat(PgOutput.decode(begin)).isEqualTo(new Begin(0x16B3748L, AT, -2));

    ByteBuffer commit =
        message(
            out -> {
              out.writeByte('C');
              out.writeByte(0);
              out.writeLong(0x16B3748L);
              out.writeLong(0x16B3780L);
              out.writeLong(PG_MICROS);
            });
    assertThat(PgOutput.decode(commit)).isEqualTo(new Commit(0x16B3748L, 0x16B3780L, AT));
  }

  @Test
  void aRelationNamesItsColumnsInOrder() {
    ByteBuffer relation =
        message(
            out -> {
              out.writeByte('R');
              out.writeInt(16_400);
              string(out, "public");
              string(out, "outbox");
              out.writeByte('d');
              out.writeShort(3);
              for (String c : List.of("id", "event_id", "créé")) {
                out.writeByte(c.equals("id") ? 1 : 0);
                string(out, c);
                out.writeInt(20);
                out.writeInt(-1);
              }
            });
    Relation r = (Relation) PgOutput.decode(relation);
    assertThat(r)
        .isEqualTo(new Relation(16_400, "public", "outbox", List.of("id", "event_id", "créé")));
    assertThat(r.index("créé")).isEqualTo(2);
    assertThatThrownBy(() -> r.index("payload")).hasMessage("public.outbox has no column payload");

    ByteBuffer catalog =
        message(
            out -> {
              out.writeByte('R');
              out.writeInt(1);
              string(out, "");
              string(out, "t");
              out.writeByte('d');
              out.writeShort(0);
            });
    assertThat(((Relation) PgOutput.decode(catalog)).namespace()).isEqualTo("pg_catalog");
  }

  @Test
  void anInsertCarriesTextAndNulls() {
    ByteBuffer insert =
        message(
            out -> {
              out.writeByte('I');
              out.writeInt(16_400);
              out.writeByte('N');
              out.writeShort(3);
              out.writeByte('t');
              byte[] json = "{\"a\": \"ü\"}".getBytes(StandardCharsets.UTF_8);
              out.writeInt(json.length);
              out.write(json);
              out.writeByte('n');
              out.writeByte('t');
              out.writeInt(0);
            });
    Insert i = (Insert) PgOutput.decode(insert);
    assertThat(i.relation()).isEqualTo(16_400);
    assertThat(i.values()).isEqualTo(Arrays.asList("{\"a\": \"ü\"}", null, ""));
  }

  @Test
  void anInsertWithoutANewTupleOrWithAValueKindItCannotHaveIsRefused() {
    ByteBuffer keyOnly =
        message(
            out -> {
              out.writeByte('I');
              out.writeInt(1);
              out.writeByte('K');
            });
    assertThatThrownBy(() -> PgOutput.decode(keyOnly)).hasMessageContaining("starts with N");
    ByteBuffer unchanged =
        message(
            out -> {
              out.writeByte('I');
              out.writeInt(1);
              out.writeByte('N');
              out.writeShort(1);
              out.writeByte('u');
            });
    assertThatThrownBy(() -> PgOutput.decode(unchanged)).hasMessageContaining("value kind u");
  }

  @Test
  void logicalMessagesCarryTheirKindPositionPrefixAndText() {
    ByteBuffer marker =
        message(
            out -> {
              out.writeByte('M');
              out.writeByte(0);
              out.writeLong(0x1_6B37_4D48L);
              string(out, "payflow.outbox.sent");
              byte[] text = "800:812:803,809".getBytes(StandardCharsets.UTF_8);
              out.writeInt(text.length);
              out.write(text);
            });
    assertThat(PgOutput.decode(marker))
        .isEqualTo(
            new PgOutput.LogicalMessage(
                false, 0x1_6B37_4D48L, "payflow.outbox.sent", "800:812:803,809"));
    ByteBuffer transactional =
        message(
            out -> {
              out.writeByte('M');
              out.writeByte(1);
              out.writeLong(42);
              string(out, "other");
              out.writeInt(0);
            });
    assertThat(PgOutput.decode(transactional))
        .isEqualTo(new PgOutput.LogicalMessage(true, 42, "other", ""));
  }

  @Test
  void everythingElseIsPassedOverByType() {
    for (char type : "OYUDTSE".toCharArray()) {
      ByteBuffer other = message(out -> out.writeByte(type));
      assertThat(PgOutput.decode(other)).isEqualTo(new Other(type));
    }
  }

  @Test
  void timestamptzTextAtAnyOffsetAndPrecision() {
    assertThat(PgOutput.timestamptz("2026-12-26 05:20:00.123456+00")).isEqualTo(AT);
    assertThat(PgOutput.timestamptz("2026-12-26 10:50:00.123456+05:30")).isEqualTo(AT);
    assertThat(PgOutput.timestamptz("2026-12-26 02:20:00.1+03"))
        .isEqualTo(Instant.parse("2026-12-25T23:20:00.100Z"));
    assertThat(PgOutput.timestamptz("2026-12-26 05:20:00-00:00:30"))
        .isEqualTo(Instant.parse("2026-12-26T05:20:30Z"));
    assertThat(PgOutput.timestamptz("2026-12-26 05:20:00+00"))
        .isEqualTo(Instant.parse("2026-12-26T05:20:00Z"));
  }
}
