package io.github.facewang753.cdc.pgoutput;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class PgOutputDecoderTest {

  /** Builds a message the way Postgres lays it out: big-endian, C strings, tagged tuples. */
  private static final class Wire {
    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    private final DataOutputStream out = new DataOutputStream(bytes);

    Wire tag(char c) throws IOException {
      out.writeByte(c);
      return this;
    }

    Wire i8(int v) throws IOException {
      out.writeByte(v);
      return this;
    }

    Wire i16(int v) throws IOException {
      out.writeShort(v);
      return this;
    }

    Wire i32(int v) throws IOException {
      out.writeInt(v);
      return this;
    }

    Wire i64(long v) throws IOException {
      out.writeLong(v);
      return this;
    }

    Wire cstring(String s) throws IOException {
      out.write(s.getBytes(StandardCharsets.UTF_8));
      out.writeByte(0);
      return this;
    }

    /** A tuple whose columns are text, or NULL for null, or unchanged TOAST for "\u0000u". */
    Wire tuple(String... values) throws IOException {
      out.writeShort(values.length);
      for (String v : values) {
        if (v == null) {
          out.writeByte('n');
        } else if (v.equals("\u0000u")) {
          out.writeByte('u');
        } else {
          byte[] b = v.getBytes(StandardCharsets.UTF_8);
          out.writeByte('t');
          out.writeInt(b.length);
          out.write(b);
        }
      }
      return this;
    }

    ByteBuffer done() {
      return ByteBuffer.wrap(bytes.toByteArray());
    }
  }

  @Test
  void beginAndCommit() throws IOException {
    PgMessage begin = PgOutputDecoder.decode(new Wire().tag('B').i64(100).i64(7).i32(42).done());
    assertEquals(new PgMessage.Begin(100, 7, 42), begin);

    PgMessage commit =
        PgOutputDecoder.decode(new Wire().tag('C').i8(0).i64(100).i64(120).i64(7).done());
    assertEquals(new PgMessage.Commit(100, 120, 7), commit);
  }

  @Test
  void relationWithKeyAndNonAsciiNames() throws IOException {
    ByteBuffer wire =
        new Wire()
            .tag('R').i32(16385).cstring("public").cstring("commandes_été").i8('d').i16(2)
            .i8(1).cstring("id").i32(23).i32(-1)
            .i8(0).cstring("montant").i32(1700).i32((10 << 16 | 2) + 4)
            .done();
    PgMessage.Relation r = assertInstanceOf(PgMessage.Relation.class, PgOutputDecoder.decode(wire));
    assertEquals(16385, r.oid());
    assertEquals("public", r.schema());
    assertEquals("commandes_été", r.name());
    assertEquals('d', r.replicaIdentity());
    assertEquals(
        List.of(
            new PgMessage.Column("id", 23, -1, true),
            new PgMessage.Column("montant", 1700, (10 << 16 | 2) + 4, false)),
        r.columns());
  }

  @Test
  void insertWithNullAndMultibyteText() throws IOException {
    ByteBuffer wire = new Wire().tag('I').i32(5).tag('N').tuple("1", null, "naïve ☃").done();
    PgMessage.Insert insert = assertInstanceOf(PgMessage.Insert.class, PgOutputDecoder.decode(wire));
    assertEquals(5, insert.relationOid());
    assertEquals(3, insert.row().size());
    assertEquals("1", insert.row().text(0));
    assertTrue(insert.row().isNull(1));
    assertEquals("naïve ☃", insert.row().text(2));
  }

  @Test
  void updateWithoutOldTuple() throws IOException {
    ByteBuffer wire = new Wire().tag('U').i32(5).tag('N').tuple("1", "b").done();
    PgMessage.Update update = assertInstanceOf(PgMessage.Update.class, PgOutputDecoder.decode(wire));
    assertNull(update.old());
    assertEquals("b", update.row().text(1));
  }

  @Test
  void updateThatChangesTheKeyCarriesTheOldKey() throws IOException {
    ByteBuffer wire =
        new Wire().tag('U').i32(5).tag('K').tuple("1", null).tag('N').tuple("2", "b").done();
    PgMessage.Update update = assertInstanceOf(PgMessage.Update.class, PgOutputDecoder.decode(wire));
    assertFalse(update.oldIsFullRow());
    assertEquals("1", update.old().text(0));
    assertEquals("2", update.row().text(0));
  }

  @Test
  void updateWithFullOldRowAndUnchangedToast() throws IOException {
    ByteBuffer wire =
        new Wire().tag('U').i32(5).tag('O').tuple("1", "big").tag('N').tuple("1", "\u0000u").done();
    PgMessage.Update update = assertInstanceOf(PgMessage.Update.class, PgOutputDecoder.decode(wire));
    assertTrue(update.oldIsFullRow());
    assertTrue(update.row().isUnchanged(1));
    assertFalse(update.row().isNull(1));
    assertThrows(IllegalStateException.class, () -> update.row().text(1));
    assertEquals("big", update.old().text(1));
  }

  @Test
  void deleteByKey() throws IOException {
    ByteBuffer wire = new Wire().tag('D').i32(5).tag('K').tuple("9", null).done();
    PgMessage.Delete delete = assertInstanceOf(PgMessage.Delete.class, PgOutputDecoder.decode(wire));
    assertFalse(delete.oldIsFullRow());
    assertEquals("9", delete.old().text(0));
  }

  @Test
  void truncateListsEveryRelation() throws IOException {
    ByteBuffer wire = new Wire().tag('T').i32(2).i8(0).i32(11).i32(12).done();
    assertEquals(new PgMessage.Truncate(List.of(11, 12)), PgOutputDecoder.decode(wire));
  }

  @Test
  void unknownMessagesAreSurfacedNotRejected() throws IOException {
    assertEquals(new PgMessage.Other('O'), PgOutputDecoder.decode(new Wire().tag('O').i64(1).done()));
  }

  @Test
  void binaryColumnsAreRejected() throws IOException {
    ByteBuffer wire = new Wire().tag('I').i32(5).tag('N').i16(1).tag('b').i32(0).done();
    assertThrows(IllegalArgumentException.class, () -> PgOutputDecoder.decode(wire));
  }
}
