package io.github.facewang753.cdc;

import io.github.facewang753.cdc.pgoutput.PgMessage;
import io.github.facewang753.cdc.pgoutput.Tuple;
import java.util.ArrayList;
import java.util.List;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Type;

/** What the connector knows about one replicated table: its columns, key and Iceberg target. */
final class TableState {
  final String schema;
  final String name;
  final List<PgMessage.Column> columns;
  final Type[] types;
  final int[] keyIndexes;
  final Table table;

  /** Commit LSN of the last source transaction applied to {@link #table}; -1 if none. */
  long watermark;

  TableState(
      String schema, String name, List<PgMessage.Column> columns, List<String> primaryKey, Table table) {
    this.schema = schema;
    this.name = name;
    this.columns = columns;
    this.table = table;
    this.types = new Type[columns.size()];
    for (int i = 0; i < types.length; i++) {
      PgMessage.Column c = columns.get(i);
      types[i] = PgTypes.icebergType(c.typeOid(), c.typeModifier());
    }
    this.keyIndexes = new int[primaryKey.size()];
    for (int k = 0; k < keyIndexes.length; k++) {
      keyIndexes[k] = indexOf(primaryKey.get(k));
    }
  }

  private int indexOf(String column) {
    for (int i = 0; i < columns.size(); i++) {
      if (columns.get(i).name().equals(column)) {
        return i;
      }
    }
    throw new IllegalStateException("primary key column " + column + " is not replicated for " + this);
  }

  /** Parses a full row. Unchanged TOAST columns are taken from {@code fallback} (may be null). */
  Object[] row(Tuple tuple, Tuple fallback) {
    Object[] row = new Object[types.length];
    for (int i = 0; i < row.length; i++) {
      Tuple source = tuple;
      if (tuple.isUnchanged(i)) {
        if (fallback == null || fallback.isUnchanged(i)) {
          throw new IllegalStateException(
              "update on "
                  + this
                  + " left TOASTed column \""
                  + columns.get(i).name()
                  + "\" unchanged, so Postgres did not send its value. Run: ALTER TABLE "
                  + this
                  + " REPLICA IDENTITY FULL");
        }
        source = fallback;
      }
      row[i] = PgTypes.parse(types[i], source.text(i));
    }
    return row;
  }

  /** Parses only the key columns, which is all a key-only old tuple carries. */
  List<Object> key(Tuple tuple) {
    List<Object> key = new ArrayList<>(keyIndexes.length);
    for (int i : keyIndexes) {
      key.add(PgTypes.parse(types[i], tuple.text(i)));
    }
    return key;
  }

  List<Object> key(Object[] row) {
    List<Object> key = new ArrayList<>(keyIndexes.length);
    for (int i : keyIndexes) {
      key.add(row[i]);
    }
    return key;
  }

  @Override
  public String toString() {
    return schema + "." + name;
  }
}
