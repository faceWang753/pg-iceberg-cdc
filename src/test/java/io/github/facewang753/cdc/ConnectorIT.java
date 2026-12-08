package io.github.facewang753.cdc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Runs the connector against a real Postgres and checks the Iceberg tables against the source.
 *
 * <p>Each test gets its own schema, slot, publication and warehouse directory. A "restart" builds a
 * new connector and a new catalog over the same directory, so nothing survives in memory.
 */
class ConnectorIT {
  private static final PostgreSQLContainer<?> POSTGRES =
      new PostgreSQLContainer<>("postgres:17-alpine")
          .withCommand("postgres", "-c", "wal_level=logical", "-c", "fsync=off", "-c", "max_replication_slots=64", "-c", "max_wal_senders=64");

  private static final AtomicInteger SEQUENCE = new AtomicInteger();

  @TempDir Path warehouse;
  private Connection db;
  private String schema;

  @BeforeAll
  static void startPostgres() {
    POSTGRES.start();
  }

  @AfterAll
  static void stopPostgres() {
    POSTGRES.stop();
  }

  @BeforeEach
  void newSchema() throws Exception {
    db = DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    schema = "t" + SEQUENCE.incrementAndGet();
    sql("CREATE SCHEMA " + schema);
    sql("SET search_path = " + schema);
  }

  @AfterEach
  void closeConnection() throws Exception {
    db.close();
  }

  // ---------------------------------------------------------------------------------------------
  // Replication behaviour
  // ---------------------------------------------------------------------------------------------

  @Test
  void copiesExistingRowsThenFollowsChanges() throws Exception {
    sql("CREATE TABLE items (id int PRIMARY KEY, name text, qty int)");
    sql("INSERT INTO items SELECT g, 'item ' || g, g * 2 FROM generate_series(1, 500) g");

    try (Running r = start(Faults.NONE, "items")) {
      r.awaitInSync("items");
      sql("INSERT INTO items VALUES (501, 'new', 1)");
      sql("UPDATE items SET qty = qty + 1 WHERE id <= 10");
      sql("DELETE FROM items WHERE id BETWEEN 100 AND 199");
      r.awaitInSync("items");
    }
    assertEquals(401, iceberg("items").size());
  }

  @Test
  void copiesAnEmptyTable() throws Exception {
    sql("CREATE TABLE items (id int PRIMARY KEY, name text, qty int)");
    try (Running r = start(Faults.NONE, "items")) {
      r.awaitInSync("items");
      sql("INSERT INTO items VALUES (1, 'first', 1)");
      r.awaitInSync("items");
    }
  }

  @Test
  void keyChangesAndDeleteThenReinsertWithinOneTransaction() throws Exception {
    sql("CREATE TABLE items (id int PRIMARY KEY, name text, qty int)");
    sql("INSERT INTO items VALUES (1, 'a', 1), (2, 'b', 2), (3, 'c', 3)");

    try (Running r = start(Faults.NONE, "items")) {
      r.awaitInSync("items");
      db.setAutoCommit(false);
      sql("UPDATE items SET id = 10 WHERE id = 1");
      sql("DELETE FROM items WHERE id = 2");
      sql("INSERT INTO items VALUES (2, 'b again', 20)");
      sql("INSERT INTO items VALUES (4, 'gone', 0)");
      sql("DELETE FROM items WHERE id = 4");
      sql("UPDATE items SET id = 1 WHERE id = 3");
      db.commit();
      db.setAutoCommit(true);
      r.awaitInSync("items");
    }
    assertEquals(List.of("10|a|1", "1|c|3", "2|b again|20"), iceberg("items"));
  }

  @Test
  void compositeKeyAndSeveralTables() throws Exception {
    sql("CREATE TABLE items (id int PRIMARY KEY, name text, qty int)");
    sql("CREATE TABLE lines (order_id bigint, line_no int, sku text, PRIMARY KEY (order_id, line_no))");
    sql("INSERT INTO lines VALUES (1, 1, 'a'), (1, 2, 'b'), (2, 1, 'c')");

    try (Running r = start(Faults.NONE, "items", "lines")) {
      r.awaitInSync("items", "lines");
      db.setAutoCommit(false);
      sql("INSERT INTO items VALUES (1, 'x', 1)");
      sql("UPDATE lines SET sku = 'B' WHERE order_id = 1 AND line_no = 2");
      sql("DELETE FROM lines WHERE order_id = 2");
      db.commit();
      db.setAutoCommit(true);
      r.awaitInSync("items", "lines");
    }
    assertEquals(List.of("1|1|a", "1|2|B"), iceberg("lines"));
  }

  @Test
  void truncate() throws Exception {
    sql("CREATE TABLE items (id int PRIMARY KEY, name text, qty int)");
    sql("INSERT INTO items SELECT g, 'x', g FROM generate_series(1, 50) g");

    try (Running r = start(Faults.NONE, "items")) {
      r.awaitInSync("items");
      db.setAutoCommit(false);
      sql("UPDATE items SET qty = 0 WHERE id = 1");
      sql("TRUNCATE items");
      sql("INSERT INTO items VALUES (7, 'after', 7)");
      db.commit();
      db.setAutoCommit(true);
      r.awaitInSync("items");
    }
    assertEquals(List.of("7|after|7"), iceberg("items"));
  }

  @Test
  void addedColumnAppearsInIceberg() throws Exception {
    sql("CREATE TABLE items (id int PRIMARY KEY, name text, qty int)");
    sql("INSERT INTO items VALUES (1, 'a', 1)");

    try (Running r = start(Faults.NONE, "items")) {
      r.awaitInSync("items");
      sql("ALTER TABLE items ADD COLUMN note text");
      sql("INSERT INTO items VALUES (2, 'b', 2, 'hello')");
      sql("UPDATE items SET note = 'old row' WHERE id = 1");
      r.awaitInSync("items");
    }
    assertEquals(List.of("1|a|1|old row", "2|b|2|hello"), iceberg("items"));
  }

  @Test
  void unchangedToastColumnSurvivesAnUpdateUnderReplicaIdentityFull() throws Exception {
    sql("CREATE TABLE docs (id int PRIMARY KEY, body text, views int)");
    sql("ALTER TABLE docs ALTER COLUMN body SET STORAGE EXTERNAL");
    sql("ALTER TABLE docs REPLICA IDENTITY FULL");
    String body = randomText(new Random(1), 20_000);
    try (PreparedStatement st = db.prepareStatement("INSERT INTO docs VALUES (1, ?, 0)")) {
      st.setString(1, body);
      st.execute();
    }

    try (Running r = start(Faults.NONE, "docs")) {
      r.awaitInSync("docs");
      sql("UPDATE docs SET views = views + 1 WHERE id = 1");
      sql("DELETE FROM docs WHERE id = 99");
      r.awaitInSync("docs");
    }
    assertEquals(List.of("1|" + body + "|1"), iceberg("docs"));
  }

  @Test
  void unchangedToastColumnWithoutFullIdentityFailsWithTheFix() throws Exception {
    sql("CREATE TABLE docs (id int PRIMARY KEY, body text, views int)");
    sql("ALTER TABLE docs ALTER COLUMN body SET STORAGE EXTERNAL");
    try (PreparedStatement st = db.prepareStatement("INSERT INTO docs VALUES (1, ?, 0)")) {
      st.setString(1, randomText(new Random(2), 20_000));
      st.execute();
    }

    try (Running r = start(Faults.NONE, "docs")) {
      r.awaitInSync("docs");
      sql("UPDATE docs SET views = views + 1 WHERE id = 1");
      Throwable failure = r.awaitFailure();
      assertInstanceOf(IllegalStateException.class, failure);
      assertTrue(failure.getMessage().contains("REPLICA IDENTITY FULL"), failure.getMessage());
    }
  }

  @Test
  void typesKeepTheirValues() throws Exception {
    sql(
        "CREATE TABLE typed (id uuid PRIMARY KEY, flag boolean, small smallint, big bigint,"
            + " price numeric(12,2), loose numeric, ratio double precision, born date,"
            + " seen timestamp, seen_tz timestamptz, payload bytea, doc jsonb, tags text[])");
    UUID id = UUID.fromString("0f8fad5b-d9cb-469f-a165-70867728950e");
    sql(
        "INSERT INTO typed VALUES ('" + id + "', true, 7, 9007199254740993, 1234.50,"
            + " 0.1234567890123456789012345678901234567890, 0.1, '2024-02-29',"
            + " '2024-02-29 23:59:59.123456', '2024-02-29 23:59:59.123456+05:30',"
            + " '\\xdeadbeef', '{\"a\": [1, 2]}', ARRAY['x','y'])");

    try (Running r = start(Faults.NONE, "typed")) {
      r.await("the copied row", () -> iceberg("typed").size() == 1 && slotIsStreaming());
      sql("UPDATE typed SET small = 8");
      r.await("the update", () -> iceberg("typed").get(0).contains("|true|8|"));
    }

    Table table = catalog().loadTable(TableIdentifier.of(schema, "typed"));
    assertEquals(Types.UUIDType.get(), table.schema().findType("id"));
    assertEquals(Types.DecimalType.of(12, 2), table.schema().findType("price"));
    assertEquals(Types.StringType.get(), table.schema().findType("loose"));
    assertEquals(Types.TimestampType.withZone(), table.schema().findType("seen_tz"));
    try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
      Record row = rows.iterator().next();
      assertEquals(id, row.getField("id"));
      assertEquals(true, row.getField("flag"));
      assertEquals(8, row.getField("small"));
      assertEquals(9007199254740993L, row.getField("big"));
      assertEquals(new BigDecimal("1234.50"), row.getField("price"));
      assertEquals("0.1234567890123456789012345678901234567890", row.getField("loose"));
      assertEquals(0.1d, row.getField("ratio"));
      assertEquals(LocalDate.of(2024, 2, 29), row.getField("born"));
      assertEquals("2024-02-29T23:59:59.123456", row.getField("seen").toString());
      assertEquals("2024-02-29T18:29:59.123456Z", row.getField("seen_tz").toString());
      assertEquals("{\"a\": [1, 2]}", row.getField("doc"));
      assertEquals("{x,y}", row.getField("tags"));
      assertNotNull(row.getField("payload"));
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Crash recovery
  // ---------------------------------------------------------------------------------------------

  /** The window that causes duplicates in an at-least-once sink: data is in, the ack is not. */
  @Test
  void crashAfterIcebergCommitBeforeAckDoesNotDuplicate() throws Exception {
    sql("CREATE TABLE items (id int PRIMARY KEY, name text, qty int)");
    CrashOnce crash = new CrashOnce(Faults.BEFORE_ACK, 1);
    try (Running r = start(crash, "items")) {
      r.awaitInSync("items");
      sql("INSERT INTO items SELECT g, 'x', g FROM generate_series(1, 200) g");
      assertInstanceOf(SimulatedCrash.class, r.awaitFailure());
    }
    // The inserts are already in Iceberg, and Postgres will send them again.
    assertEquals(200, iceberg("items").size());

    try (Running r = start(Faults.NONE, "items")) {
      sql("INSERT INTO items VALUES (201, 'after restart', 0)");
      r.awaitInSync("items");
    }
    assertEquals(201, iceberg("items").size());
  }

  @Test
  void crashBeforeIcebergCommitDoesNotLose() throws Exception {
    sql("CREATE TABLE items (id int PRIMARY KEY, name text, qty int)");
    CrashOnce crash = new CrashOnce(Faults.BEFORE_COMMIT, 1);
    try (Running r = start(crash, "items")) {
      r.awaitInSync("items");
      sql("INSERT INTO items SELECT g, 'x', g FROM generate_series(1, 200) g");
      assertInstanceOf(SimulatedCrash.class, r.awaitFailure());
    }
    assertEquals(0, iceberg("items").size());

    try (Running r = start(Faults.NONE, "items")) {
      r.awaitInSync("items");
    }
    assertEquals(200, iceberg("items").size());
  }

  /** One table of a batch is committed and the other is not: each resumes from its own LSN. */
  @Test
  void crashBetweenTablesOfOneBatch() throws Exception {
    sql("CREATE TABLE items (id int PRIMARY KEY, name text, qty int)");
    sql("CREATE TABLE lines (order_id bigint, line_no int, sku text, PRIMARY KEY (order_id, line_no))");
    CrashOnce crash = new CrashOnce(Faults.AFTER_COMMIT, 1);
    try (Running r = start(crash, "items", "lines")) {
      r.awaitInSync("items", "lines");
      db.setAutoCommit(false);
      sql("INSERT INTO items SELECT g, 'x', g FROM generate_series(1, 100) g");
      sql("INSERT INTO lines SELECT g, 1, 'sku' FROM generate_series(1, 100) g");
      db.commit();
      db.setAutoCommit(true);
      assertInstanceOf(SimulatedCrash.class, r.awaitFailure());
    }
    assertEquals(100, iceberg("items").size() + iceberg("lines").size());

    try (Running r = start(Faults.NONE, "items", "lines")) {
      r.awaitInSync("items", "lines");
    }
    assertEquals(100, iceberg("items").size());
    assertEquals(100, iceberg("lines").size());
  }

  @Test
  void crashDuringInitialCopyStartsTheCopyOver() throws Exception {
    sql("CREATE TABLE items (id int PRIMARY KEY, name text, qty int)");
    sql("CREATE TABLE lines (order_id bigint, line_no int, sku text, PRIMARY KEY (order_id, line_no))");
    sql("INSERT INTO items SELECT g, 'x', g FROM generate_series(1, 100) g");
    sql("INSERT INTO lines SELECT g, 1, 'sku' FROM generate_series(1, 100) g");

    CrashOnce crash = new CrashOnce(Faults.AFTER_TABLE_COPY, 1);
    try (Running r = start(crash, "items", "lines")) {
      assertInstanceOf(SimulatedCrash.class, r.awaitFailure());
    }
    // Rows written between the failed copy and the retry must be picked up by the new copy.
    sql("UPDATE items SET qty = -1 WHERE id <= 50");
    sql("DELETE FROM lines WHERE order_id > 90");

    try (Running r = start(Faults.NONE, "items", "lines")) {
      r.awaitInSync("items", "lines");
      sql("INSERT INTO items VALUES (101, 'streamed', 1)");
      r.awaitInSync("items", "lines");
    }
    assertEquals(101, iceberg("items").size());
    assertEquals(90, iceberg("lines").size());
  }

  /**
   * A random workload against a connector that is killed at a random fault point over and over.
   * Whatever the interleaving, the tables must end up equal to the source.
   */
  @Test
  void randomWorkloadWithRepeatedCrashesConverges() throws Exception {
    sql("CREATE TABLE items (id int PRIMARY KEY, name text, qty int)");
    sql("CREATE TABLE lines (order_id bigint, line_no int, sku text, PRIMARY KEY (order_id, line_no))");
    Random random = new Random(20261208);
    String[] points = {Faults.BEFORE_COMMIT, Faults.AFTER_COMMIT, Faults.BEFORE_ACK};
    int crashes = 0;

    for (int round = 0; round < 12; round++) {
      CrashOnce crash = new CrashOnce(points[random.nextInt(points.length)], 1 + random.nextInt(3));
      try (Running r = start(crash, 20, "items", "lines")) {
        for (int tx = 0; tx < 40; tx++) {
          randomTransaction(random);
        }
        if (r.awaitFailureOrSync("items", "lines") != null) {
          crashes++;
        }
      }
    }
    try (Running r = start(Faults.NONE, "items", "lines")) {
      r.awaitInSync("items", "lines");
    }
    assertTrue(crashes >= 6, "only " + crashes + " rounds crashed; the test is not exercising recovery");
    assertFalse(iceberg("items").isEmpty());
  }

  private void randomTransaction(Random random) throws Exception {
    db.setAutoCommit(false);
    int statements = 1 + random.nextInt(5);
    for (int i = 0; i < statements; i++) {
      int id = random.nextInt(60);
      switch (random.nextInt(8)) {
        case 0, 1, 2 ->
            sql("INSERT INTO items VALUES (" + id + ", 'n" + random.nextInt(1000) + "', 0)"
                + " ON CONFLICT (id) DO UPDATE SET qty = items.qty + 1");
        case 3 -> sql("UPDATE items SET name = 'u" + random.nextInt(1000) + "' WHERE id = " + id);
        case 4 -> sql("DELETE FROM items WHERE id = " + id);
        case 5 ->
            sql("UPDATE items SET id = id + 1000 WHERE id = " + id
                + " AND NOT EXISTS (SELECT 1 FROM items WHERE id = " + (id + 1000) + ")");
        case 6 ->
            sql("INSERT INTO lines VALUES (" + id + ", " + random.nextInt(3) + ", 's')"
                + " ON CONFLICT (order_id, line_no) DO UPDATE SET sku = lines.sku || '+'");
        default -> sql("DELETE FROM lines WHERE order_id = " + id);
      }
    }
    if (random.nextInt(10) == 0) {
      db.rollback();
    } else {
      db.commit();
    }
    db.setAutoCommit(true);
  }

  // ---------------------------------------------------------------------------------------------
  // Harness
  // ---------------------------------------------------------------------------------------------

  static final class SimulatedCrash extends RuntimeException {
    SimulatedCrash(String point) {
      super("simulated crash at " + point);
    }
  }

  /** Dies the {@code n}th time the connector reaches {@code point}. */
  static final class CrashOnce implements Faults {
    private final String point;
    private final AtomicInteger remaining;

    CrashOnce(String point, int n) {
      this.point = point;
      this.remaining = new AtomicInteger(n);
    }

    @Override
    public void hit(String at) {
      if (at.equals(point) && remaining.decrementAndGet() == 0) {
        throw new SimulatedCrash(point);
      }
    }
  }

  /** A connector running on its own thread. Closing it stops the connector if it is still up. */
  final class Running implements AutoCloseable {
    private final Connector connector;
    private final Thread thread;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();

    Running(Connector connector) {
      this.connector = connector;
      this.thread =
          new Thread(
              () -> {
                try {
                  connector.run();
                } catch (Throwable t) {
                  failure.set(t);
                }
              },
              "connector");
      thread.start();
    }

    /** Waits until every table equals its source; fails if the connector dies first. */
    void awaitInSync(String... tables) throws Exception {
      Throwable died = awaitFailureOrSync(tables);
      if (died != null) {
        throw new AssertionError("connector died", died);
      }
    }

    /** Waits for the connector to die and returns why. */
    Throwable awaitFailure() throws Exception {
      thread.join(Duration.ofSeconds(60).toMillis());
      assertFalse(thread.isAlive(), "connector is still running");
      assertNotNull(failure.get(), "connector stopped without an error");
      return failure.get();
    }

    /**
     * Returns the failure if the connector dies, or null once it is streaming and every table
     * equals its source. Requiring the stream matters: before the slot exists, an empty source
     * table and a missing Iceberg table also look equal.
     */
    Throwable awaitFailureOrSync(String... tables) throws Exception {
      long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
      String difference = "";
      while (System.nanoTime() < deadline) {
        if (failure.get() != null) {
          return failure.get();
        }
        difference = slotIsStreaming() ? "" : "the connector is not streaming yet";
        for (String table : tables) {
          if (!difference.isEmpty()) {
            break;
          }
          List<String> want = postgres(table);
          List<String> have = iceberg(table);
          if (!want.equals(have)) {
            difference = table + ": postgres has " + want.size() + " rows, iceberg has " + have.size();
          }
        }
        if (difference.isEmpty()) {
          return null;
        }
        Thread.sleep(100);
      }
      throw new AssertionError("tables did not converge: " + difference);
    }

    void await(String what, Condition condition) throws Exception {
      long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
      while (System.nanoTime() < deadline) {
        if (failure.get() != null) {
          throw new AssertionError("connector died", failure.get());
        }
        if (condition.holds()) {
          return;
        }
        Thread.sleep(100);
      }
      throw new AssertionError("timed out waiting for " + what);
    }

    @Override
    public void close() throws Exception {
      connector.stop();
      thread.join(Duration.ofSeconds(60).toMillis());
      assertFalse(thread.isAlive(), "connector did not stop");
    }
  }

  interface Condition {
    boolean holds() throws Exception;
  }

  /** True once the connector has finished the initial copy and attached to its slot. */
  private boolean slotIsStreaming() throws Exception {
    try (Connection reader =
            DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Statement st = reader.createStatement();
        ResultSet rs =
            st.executeQuery(
                "SELECT active FROM pg_replication_slots WHERE slot_name = '" + schema + "_slot'")) {
      return rs.next() && rs.getBoolean(1);
    }
  }

  private Running start(Faults faults, String... tables) {
    return start(faults, 10_000, tables);
  }

  private Running start(Faults faults, int maxBatchRows, String... tables) {
    List<String> names = new ArrayList<>();
    for (String t : tables) {
      names.add(schema + "." + t);
    }
    Config config =
        new Config(
            POSTGRES.getJdbcUrl(),
            POSTGRES.getUsername(),
            POSTGRES.getPassword(),
            schema + "_slot",
            schema + "_pub",
            names,
            maxBatchRows,
            Duration.ofMillis(200));
    return new Running(new Connector(config, catalog(), faults));
  }

  private Catalog catalog() {
    return new HadoopCatalog(new Configuration(), warehouse.toString());
  }

  private void sql(String statement) throws Exception {
    try (Statement st = db.createStatement()) {
      st.execute(statement);
    }
  }

  /** Every row of the source table as "a|b|c", sorted. */
  private List<String> postgres(String table) throws Exception {
    List<String> rows = new ArrayList<>();
    try (Connection reader =
            DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Statement st = reader.createStatement();
        ResultSet rs = st.executeQuery("SELECT * FROM " + schema + "." + table)) {
      int n = rs.getMetaData().getColumnCount();
      while (rs.next()) {
        StringBuilder row = new StringBuilder();
        for (int i = 1; i <= n; i++) {
          row.append(i == 1 ? "" : "|").append(rs.getString(i));
        }
        rows.add(row.toString());
      }
    }
    Collections.sort(rows);
    return rows;
  }

  /** Every row of the Iceberg table as "a|b|c", sorted; empty if the table does not exist yet. */
  private List<String> iceberg(String table) throws Exception {
    Catalog catalog = catalog();
    TableIdentifier id = TableIdentifier.of(schema, table);
    List<String> rows = new ArrayList<>();
    if (!catalog.tableExists(id)) {
      return rows;
    }
    Table loaded = catalog.loadTable(id);
    try (CloseableIterable<Record> records = IcebergGenerics.read(loaded).build()) {
      for (Record record : records) {
        StringBuilder row = new StringBuilder();
        for (int i = 0; i < record.size(); i++) {
          row.append(i == 0 ? "" : "|").append(record.get(i));
        }
        rows.add(row.toString());
      }
    }
    Collections.sort(rows);
    return rows;
  }

  private static String randomText(Random random, int length) {
    StringBuilder text = new StringBuilder(length);
    for (int i = 0; i < length; i++) {
      text.append((char) ('a' + random.nextInt(26)));
    }
    return text.toString();
  }
}
