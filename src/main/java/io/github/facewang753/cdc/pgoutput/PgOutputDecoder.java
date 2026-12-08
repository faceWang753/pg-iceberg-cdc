package io.github.facewang753.cdc.pgoutput;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Decodes pgoutput protocol version 1 messages.
 *
 * <p>Format reference: "Logical Replication Message Formats" in the PostgreSQL documentation.
 */
public final class PgOutputDecoder {
  private PgOutputDecoder() {}

  public static PgMessage decode(ByteBuffer buf) {
    char tag = (char) buf.get();
    switch (tag) {
      case 'B':
        return new PgMessage.Begin(buf.getLong(), buf.getLong(), buf.getInt());
      case 'C':
        buf.get(); // flags, unused
        return new PgMessage.Commit(buf.getLong(), buf.getLong(), buf.getLong());
      case 'R':
        return relation(buf);
      case 'I': {
        int oid = buf.getInt();
        expect(buf, 'N');
        return new PgMessage.Insert(oid, tuple(buf));
      }
      case 'U': {
        int oid = buf.getInt();
        char kind = (char) buf.get();
        Tuple old = null;
        boolean full = false;
        if (kind == 'K' || kind == 'O') {
          old = tuple(buf);
          full = kind == 'O';
          kind = (char) buf.get();
        }
        if (kind != 'N') {
          throw new IllegalArgumentException("update: expected new tuple, got '" + kind + "'");
        }
        return new PgMessage.Update(oid, old, full, tuple(buf));
      }
      case 'D': {
        int oid = buf.getInt();
        char kind = (char) buf.get();
        if (kind != 'K' && kind != 'O') {
          throw new IllegalArgumentException("delete: expected old tuple, got '" + kind + "'");
        }
        return new PgMessage.Delete(oid, tuple(buf), kind == 'O');
      }
      case 'T': {
        int n = buf.getInt();
        buf.get(); // option bits (cascade, restart identity), unused
        List<Integer> oids = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
          oids.add(buf.getInt());
        }
        return new PgMessage.Truncate(List.copyOf(oids));
      }
      default:
        return new PgMessage.Other(tag);
    }
  }

  private static PgMessage.Relation relation(ByteBuffer buf) {
    int oid = buf.getInt();
    String schema = cstring(buf);
    String name = cstring(buf);
    char identity = (char) buf.get();
    int n = buf.getShort();
    List<PgMessage.Column> columns = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      boolean key = (buf.get() & 1) != 0;
      String column = cstring(buf);
      int typeOid = buf.getInt();
      int typmod = buf.getInt();
      columns.add(new PgMessage.Column(column, typeOid, typmod, key));
    }
    return new PgMessage.Relation(oid, schema, name, identity, List.copyOf(columns));
  }

  private static Tuple tuple(ByteBuffer buf) {
    int n = buf.getShort();
    String[] values = new String[n];
    for (int i = 0; i < n; i++) {
      char kind = (char) buf.get();
      switch (kind) {
        case 'n':
          values[i] = null;
          break;
        case 'u':
          values[i] = Tuple.unchangedMarker();
          break;
        case 't': {
          byte[] bytes = new byte[buf.getInt()];
          buf.get(bytes);
          values[i] = new String(bytes, StandardCharsets.UTF_8);
          break;
        }
        default:
          throw new IllegalArgumentException("unsupported column format '" + kind + "'");
      }
    }
    return new Tuple(values);
  }

  private static String cstring(ByteBuffer buf) {
    int start = buf.position();
    while (buf.get() != 0) {
      // advance to the terminator
    }
    byte[] bytes = new byte[buf.position() - 1 - start];
    buf.get(start, bytes);
    return new String(bytes, StandardCharsets.UTF_8);
  }

  private static void expect(ByteBuffer buf, char want) {
    char got = (char) buf.get();
    if (got != want) {
      throw new IllegalArgumentException("expected '" + want + "', got '" + got + "'");
    }
  }
}
