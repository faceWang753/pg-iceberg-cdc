package io.github.facewang753.cdc;

import io.github.facewang753.cdc.pgoutput.PgMessage;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.stream.Collectors;

/** Catalog queries and the initial table copy, over an ordinary (non-replication) connection. */
final class SourceCatalog {
  private final Connection connection;

  SourceCatalog(Connection connection) {
    this.connection = connection;
  }

  static String quote(String identifier) {
    return '"' + identifier.replace("\"", "\"\"") + '"';
  }

  static String quote(String schema, String table) {
    return quote(schema) + "." + quote(table);
  }

  boolean slotExists(String slot) throws SQLException {
    return exists("SELECT 1 FROM pg_replication_slots WHERE slot_name = ?", slot);
  }

  boolean publicationExists(String publication) throws SQLException {
    return exists("SELECT 1 FROM pg_publication WHERE pubname = ?", publication);
  }

  private boolean exists(String sql, String arg) throws SQLException {
    try (PreparedStatement st = connection.prepareStatement(sql)) {
      st.setString(1, arg);
      try (ResultSet rs = st.executeQuery()) {
        return rs.next();
      }
    }
  }

  void dropSlot(String slot) throws SQLException {
    try (PreparedStatement st = connection.prepareStatement("SELECT pg_drop_replication_slot(?)")) {
      st.setString(1, slot);
      st.execute();
    }
  }

  void createPublication(String publication, List<String[]> tables) throws SQLException {
    String list = tables.stream().map(t -> quote(t[0], t[1])).collect(Collectors.joining(", "));
    try (Statement st = connection.createStatement()) {
      st.execute("CREATE PUBLICATION " + quote(publication) + " FOR TABLE " + list);
    }
  }

  /** Replicated columns in table order. Generated columns are not sent by pgoutput. */
  List<PgMessage.Column> columns(String schema, String table) throws SQLException {
    String sql =
        "SELECT a.attname, a.atttypid::int, a.atttypmod FROM pg_attribute a"
            + " WHERE a.attrelid = ?::regclass AND a.attnum > 0 AND NOT a.attisdropped"
            + " AND a.attgenerated = '' ORDER BY a.attnum";
    List<PgMessage.Column> columns = new ArrayList<>();
    try (PreparedStatement st = connection.prepareStatement(sql)) {
      st.setString(1, quote(schema, table));
      try (ResultSet rs = st.executeQuery()) {
        while (rs.next()) {
          columns.add(new PgMessage.Column(rs.getString(1), rs.getInt(2), rs.getInt(3), false));
        }
      }
    }
    return columns;
  }

  List<String> primaryKey(String schema, String table) throws SQLException {
    String sql =
        "SELECT a.attname FROM pg_index i"
            + " JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)"
            + " WHERE i.indrelid = ?::regclass AND i.indisprimary"
            + " ORDER BY array_position(i.indkey::int2[], a.attnum)";
    List<String> key = new ArrayList<>();
    try (PreparedStatement st = connection.prepareStatement(sql)) {
      st.setString(1, quote(schema, table));
      try (ResultSet rs = st.executeQuery()) {
        while (rs.next()) {
          key.add(rs.getString(1));
        }
      }
    }
    if (key.isEmpty()) {
      throw new IllegalStateException(schema + "." + table + " has no primary key");
    }
    return key;
  }

  /** Runs {@code body} in a transaction that sees exactly the given exported snapshot. */
  void inSnapshot(String snapshotName, SqlBody body) throws Exception {
    connection.setAutoCommit(false);
    try {
      try (Statement st = connection.createStatement()) {
        st.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY");
        st.execute("SET TRANSACTION SNAPSHOT '" + snapshotName.replace("'", "''") + "'");
      }
      body.run();
      connection.commit();
    } catch (Exception e) {
      connection.rollback();
      throw e;
    } finally {
      connection.setAutoCommit(true);
    }
  }

  interface SqlBody {
    void run() throws Exception;
  }

  /** Streams every row of the table as parsed values. Must be called inside a transaction. */
  RowCursor scan(TableState state) throws SQLException {
    String select =
        state.columns.stream()
            .map(c -> quote(c.name()) + "::text")
            .collect(Collectors.joining(", "));
    Statement st = connection.createStatement();
    st.setFetchSize(2000);
    ResultSet rs = st.executeQuery("SELECT " + select + " FROM " + quote(state.schema, state.name));
    return new RowCursor(st, rs, state);
  }

  static final class RowCursor implements Iterator<Object[]>, AutoCloseable {
    private final Statement statement;
    private final ResultSet rows;
    private final TableState state;
    private boolean ready;
    private boolean done;

    RowCursor(Statement statement, ResultSet rows, TableState state) {
      this.statement = statement;
      this.rows = rows;
      this.state = state;
    }

    @Override
    public boolean hasNext() {
      try {
        if (!ready && !done) {
          done = !rows.next();
          ready = !done;
        }
        return ready;
      } catch (SQLException e) {
        throw new IllegalStateException(e);
      }
    }

    @Override
    public Object[] next() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      ready = false;
      try {
        Object[] row = new Object[state.types.length];
        for (int i = 0; i < row.length; i++) {
          row[i] = PgTypes.parse(state.types[i], rows.getString(i + 1));
        }
        return row;
      } catch (SQLException e) {
        throw new IllegalStateException(e);
      }
    }

    @Override
    public void close() throws SQLException {
      statement.close();
    }
  }
}
