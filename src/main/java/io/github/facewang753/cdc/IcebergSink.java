package io.github.facewang753.cdc;

import io.github.facewang753.cdc.pgoutput.PgMessage;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

/**
 * Writes changes to Iceberg tables, one commit per table per batch.
 *
 * <p>Every commit records the source commit LSN it brings the table up to in the snapshot summary.
 * The data and that LSN become visible in the same atomic metadata swap, which is what makes
 * replay after a crash safe: the connector reads the LSN back and skips what is already applied.
 */
final class IcebergSink {
  static final String LSN_PROPERTY = "pg-cdc.commit-lsn";
  private static final int ROWS_PER_FILE = 500_000;

  private final Catalog catalog;

  IcebergSink(Catalog catalog) {
    this.catalog = catalog;
  }

  static TableIdentifier identifier(String schema, String table) {
    return TableIdentifier.of(Namespace.of(schema), table);
  }

  /** The commit LSN the table has been brought up to, or -1 if it has never been written. */
  long watermark(String schema, String table) {
    TableIdentifier id = identifier(schema, table);
    return catalog.tableExists(id) ? watermark(catalog.loadTable(id)) : -1;
  }

  /**
   * Walks back from the current snapshot because other writers, such as a compaction job, add
   * snapshots that do not carry the property.
   */
  static long watermark(Table table) {
    Snapshot s = table.currentSnapshot();
    while (s != null) {
      String lsn = s.summary().get(LSN_PROPERTY);
      if (lsn != null) {
        return Long.parseLong(lsn);
      }
      s = s.parentId() == null ? null : table.snapshot(s.parentId());
    }
    return -1;
  }

  /** Creates the table, or adds columns that appeared in the source since it was created. */
  Table ensureTable(
      String schema, String name, List<PgMessage.Column> columns, List<String> primaryKey) {
    TableIdentifier id = identifier(schema, name);
    if (!catalog.tableExists(id)) {
      if (catalog instanceof SupportsNamespaces namespaces
          && !namespaces.namespaceExists(id.namespace())) {
        namespaces.createNamespace(id.namespace());
      }
      return catalog.createTable(
          id,
          toSchema(columns, primaryKey),
          PartitionSpec.unpartitioned(),
          Map.of(TableProperties.FORMAT_VERSION, "2"));
    }
    Table table = catalog.loadTable(id);
    UpdateSchema update = null;
    for (PgMessage.Column c : columns) {
      Type want = PgTypes.icebergType(c.typeOid(), c.typeModifier());
      Types.NestedField have = table.schema().findField(c.name());
      if (have == null) {
        update = update == null ? table.updateSchema() : update;
        update.addColumn(c.name(), want);
      } else if (!have.type().equals(want)) {
        throw new IllegalStateException(
            "column " + id + "." + c.name() + " changed type from " + have.type() + " to " + want
                + "; type changes are not supported");
      }
    }
    if (update != null) {
      update.commit();
    }
    return table;
  }

  private static Schema toSchema(List<PgMessage.Column> columns, List<String> primaryKey) {
    List<Types.NestedField> fields = new ArrayList<>();
    Set<Integer> identifierIds = new HashSet<>();
    int id = 1;
    for (PgMessage.Column c : columns) {
      Type type = PgTypes.icebergType(c.typeOid(), c.typeModifier());
      if (primaryKey.contains(c.name())) {
        fields.add(Types.NestedField.required(id, c.name(), type));
        identifierIds.add(id);
      } else {
        fields.add(Types.NestedField.optional(id, c.name(), type));
      }
      id++;
    }
    return new Schema(fields, identifierIds);
  }

  /** Applies one batch of changes and advances the table's watermark to {@code commitLsn}. */
  void commit(TableState state, ChangeBuffer changes, long commitLsn) throws IOException {
    Table table = state.table;
    List<DataFile> data = writeData(state, changes.rowsToWrite().iterator());
    if (changes.truncated()) {
      replace(table, data, commitLsn);
      return;
    }
    DeleteFile deletes = writeDeletes(state, changes.keysToDelete());
    if (data.isEmpty() && deletes == null) {
      return;
    }
    RowDelta delta = table.newRowDelta();
    data.forEach(delta::addRows);
    if (deletes != null) {
      delta.addDeletes(deletes);
    }
    delta.set(LSN_PROPERTY, Long.toString(commitLsn));
    delta.commit();
  }

  /** Replaces the whole table with {@code rows}, as of {@code lsn}. Used for the initial copy. */
  void replaceContents(TableState state, Iterator<Object[]> rows, long lsn) throws IOException {
    replace(state.table, writeData(state, rows), lsn);
  }

  private static void replace(Table table, List<DataFile> data, long lsn) {
    OverwriteFiles overwrite = table.newOverwrite().overwriteByRowFilter(Expressions.alwaysTrue());
    data.forEach(overwrite::addFile);
    overwrite.set(LSN_PROPERTY, Long.toString(lsn));
    overwrite.commit();
  }

  private List<DataFile> writeData(TableState state, Iterator<Object[]> rows) throws IOException {
    Table table = state.table;
    List<DataFile> files = new ArrayList<>();
    if (!rows.hasNext()) {
      return files;
    }
    GenericFileWriterFactory writers =
        new GenericFileWriterFactory.Builder(table).dataFileFormat(FileFormat.PARQUET).build();
    OutputFileFactory outputs = outputs(table);
    GenericRecord template = GenericRecord.create(table.schema());
    while (rows.hasNext()) {
      DataWriter<Record> writer = writers.newDataWriter(outputs.newOutputFile(), table.spec(), null);
      try (writer) {
        for (int n = 0; n < ROWS_PER_FILE && rows.hasNext(); n++) {
          Object[] row = rows.next();
          Record record = template.copy();
          for (int i = 0; i < row.length; i++) {
            record.setField(state.columns.get(i).name(), row[i]);
          }
          writer.write(record);
        }
      }
      files.add(writer.toDataFile());
    }
    return files;
  }

  private DeleteFile writeDeletes(TableState state, List<List<Object>> keys) throws IOException {
    if (keys.isEmpty()) {
      return null;
    }
    Table table = state.table;
    Set<Integer> keyIds = table.schema().identifierFieldIds();
    Schema keySchema = TypeUtil.select(table.schema(), keyIds);
    GenericFileWriterFactory writers =
        new GenericFileWriterFactory.Builder(table)
            .deleteFileFormat(FileFormat.PARQUET)
            .equalityFieldIds(keyIds.stream().mapToInt(Integer::intValue).toArray())
            .equalityDeleteRowSchema(keySchema)
            .build();
    GenericRecord template = GenericRecord.create(keySchema);
    EqualityDeleteWriter<Record> writer =
        writers.newEqualityDeleteWriter(outputs(table).newOutputFile(), table.spec(), null);
    try (writer) {
      for (List<Object> key : keys) {
        Record record = template.copy();
        for (int k = 0; k < state.keyIndexes.length; k++) {
          record.setField(state.columns.get(state.keyIndexes[k]).name(), key.get(k));
        }
        writer.write(record);
      }
    }
    return writer.toDeleteFile();
  }

  private static OutputFileFactory outputs(Table table) {
    return OutputFileFactory.builderFor(table, 1, System.nanoTime())
        .format(FileFormat.PARQUET)
        .operationId(UUID.randomUUID().toString())
        .build();
  }
}
