package io.github.facewang753.cdc;

import io.github.facewang753.cdc.pgoutput.PgMessage;
import io.github.facewang753.cdc.pgoutput.PgOutputDecoder;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.postgresql.PGConnection;
import org.postgresql.PGProperty;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;
import org.postgresql.replication.ReplicationSlotInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Copies the configured Postgres tables into Iceberg and then keeps them current from the logical
 * replication stream.
 *
 * <p>Delivery is exactly-once per table. A batch is acknowledged to Postgres only after every
 * table's Iceberg commit has succeeded, so a crash can replay transactions but never skip them;
 * each Iceberg commit records the source commit LSN it reached, so replayed transactions at or
 * below that LSN are dropped.
 */
public final class Connector {
  private static final Logger LOG = LoggerFactory.getLogger(Connector.class);

  private enum Kind {
    INSERT,
    UPDATE,
    DELETE,
    TRUNCATE
  }

  private record Change(int relationOid, Kind kind, List<Object> oldKey, List<Object> key, Object[] row) {}

  private record Transaction(long commitLsn, long endLsn, List<Change> changes) {}

  private final Config config;
  private final IcebergSink sink;
  private final Faults faults;

  private final Map<Integer, TableState> tables = new HashMap<>();
  private final Map<Integer, PgMessage.Relation> relations = new HashMap<>();
  private final List<Transaction> pending = new ArrayList<>();
  private List<Change> open; // changes of the transaction being received; null between transactions
  private int pendingRows;
  private long lastFlushNanos;
  private volatile boolean stopped;

  private SourceCatalog source;
  private PGReplicationStream stream;

  public Connector(Config config, Catalog catalog) {
    this(config, catalog, Faults.NONE);
  }

  public Connector(Config config, Catalog catalog, Faults faults) {
    this.config = config;
    this.sink = new IcebergSink(catalog);
    this.faults = faults;
  }

  /** Asks {@link #run()} to return after its current step. Safe to call from another thread. */
  public void stop() {
    stopped = true;
  }

  /** Runs until {@link #stop()} is called or an error occurs. */
  public void run() throws Exception {
    try (Connection meta = connect(false);
        Connection replication = connect(true)) {
      source = new SourceCatalog(meta);
      PGConnection pg = replication.unwrap(PGConnection.class);
      prepare(pg);
      stream = startStream(pg);
      lastFlushNanos = System.nanoTime();
      long lastIdleAck = lastFlushNanos;
      while (!stopped) {
        ByteBuffer message = stream.readPending();
        long now = System.nanoTime();
        if (message == null) {
          if (!pending.isEmpty() && now - lastFlushNanos >= config.flushInterval().toNanos()) {
            flush();
          } else if (pending.isEmpty() && open == null && now - lastIdleAck >= TimeUnit.SECONDS.toNanos(1)) {
            // Nothing is waiting, so everything received is durable. Saying so lets Postgres
            // recycle WAL written by tables this connector does not replicate.
            LogSequenceNumber received = stream.getLastReceiveLSN();
            if (received != null && received.asLong() > 0) {
              acknowledge(received);
            }
            lastIdleAck = now;
          }
          Thread.sleep(10);
          continue;
        }
        handle(PgOutputDecoder.decode(message));
        if (pendingRows >= config.maxBatchRows()) {
          flush();
        }
      }
      flush();
    } finally {
      stream = null;
      source = null;
    }
  }

  private Connection connect(boolean replication) throws SQLException {
    Properties props = new Properties();
    PGProperty.USER.set(props, config.user());
    PGProperty.PASSWORD.set(props, config.password());
    if (replication) {
      PGProperty.ASSUME_MIN_SERVER_VERSION.set(props, "10");
      PGProperty.REPLICATION.set(props, "database");
      PGProperty.PREFER_QUERY_MODE.set(props, "simple");
    }
    return DriverManager.getConnection(config.jdbcUrl(), props);
  }

  /**
   * Makes sure the publication and slot exist and every table has had its initial copy.
   *
   * <p>The copy reads through the snapshot Postgres exports when the slot is created, so the copy
   * and the stream meet exactly: no change is in both and none is in neither. A slot without a
   * finished copy means an earlier run died part-way; the slot is then dropped and the copy redone,
   * replacing each table's contents atomically.
   */
  private void prepare(PGConnection pg) throws Exception {
    List<String[]> names = config.tableNames();
    if (!source.publicationExists(config.publication())) {
      source.createPublication(config.publication(), names);
    }
    boolean slotExists = source.slotExists(config.slot());
    if (slotExists) {
      boolean copied = true;
      for (String[] t : names) {
        copied &= sink.watermark(t[0], t[1]) >= 0;
      }
      if (copied) {
        return;
      }
      LOG.warn("slot {} exists but the initial copy never finished; starting over", config.slot());
      dropSlot();
    }
    ReplicationSlotInfo slot =
        pg.getReplicationAPI()
            .createReplicationSlot()
            .logical()
            .withSlotName(config.slot())
            .withOutputPlugin("pgoutput")
            .make();
    // The snapshot holds everything committed before the consistent point and the stream delivers
    // everything committed at or after it, so the copy's watermark is the LSN just below it.
    long copiedUpTo = slot.getConsistentPoint().asLong() - 1;
    source.inSnapshot(
        slot.getSnapshotName(),
        () -> {
          for (String[] t : names) {
            TableState state = describe(t[0], t[1]);
            try (SourceCatalog.RowCursor rows = source.scan(state)) {
              sink.replaceContents(state, rows, copiedUpTo);
            }
            LOG.info("copied {} as of {}", state, slot.getConsistentPoint());
            faults.hit(Faults.AFTER_TABLE_COPY);
          }
        });
  }

  private void dropSlot() throws Exception {
    // The previous owner's connection may still be closing; the slot is busy until it is gone.
    SQLException last = null;
    for (int attempt = 0; attempt < 40; attempt++) {
      try {
        source.dropSlot(config.slot());
        return;
      } catch (SQLException e) {
        last = e;
        Thread.sleep(250);
      }
    }
    throw last;
  }

  private PGReplicationStream startStream(PGConnection pg) throws Exception {
    SQLException last = null;
    for (int attempt = 0; attempt < 40; attempt++) {
      try {
        return pg.getReplicationAPI()
            .replicationStream()
            .logical()
            .withSlotName(config.slot())
            .withSlotOption("proto_version", "1")
            .withSlotOption("publication_names", config.publication())
            .withStatusInterval(1, TimeUnit.SECONDS)
            .start();
      } catch (SQLException e) {
        last = e; // most often: the slot is still held by a connection that is closing
        Thread.sleep(250);
      }
    }
    throw last;
  }

  private TableState describe(String schema, String name) throws SQLException {
    return state(schema, name, source.columns(schema, name));
  }

  private TableState state(String schema, String name, List<PgMessage.Column> columns)
      throws SQLException {
    List<String> key = source.primaryKey(schema, name);
    Table table = sink.ensureTable(schema, name, columns, key);
    TableState state = new TableState(schema, name, columns, key, table);
    state.watermark = IcebergSink.watermark(table);
    return state;
  }

  private void handle(PgMessage message) throws Exception {
    switch (message) {
      case PgMessage.Begin begin -> open = new ArrayList<>();
      case PgMessage.Commit commit -> {
        if (!open.isEmpty()) {
          pending.add(new Transaction(commit.commitLsn(), commit.endLsn(), open));
          pendingRows += open.size();
        }
        open = null;
      }
      case PgMessage.Relation relation -> relation(relation);
      case PgMessage.Insert insert -> {
        TableState t = tables.get(insert.relationOid());
        Object[] row = t.row(insert.row(), null);
        open.add(new Change(insert.relationOid(), Kind.INSERT, null, t.key(row), row));
      }
      case PgMessage.Update update -> {
        TableState t = tables.get(update.relationOid());
        Object[] row = t.row(update.row(), update.oldIsFullRow() ? update.old() : null);
        List<Object> key = t.key(row);
        List<Object> oldKey = update.old() == null ? key : t.key(update.old());
        open.add(new Change(update.relationOid(), Kind.UPDATE, oldKey, key, row));
      }
      case PgMessage.Delete delete -> {
        TableState t = tables.get(delete.relationOid());
        open.add(new Change(delete.relationOid(), Kind.DELETE, null, t.key(delete.old()), null));
      }
      case PgMessage.Truncate truncate -> {
        for (int oid : truncate.relationOids()) {
          if (tables.containsKey(oid)) {
            open.add(new Change(oid, Kind.TRUNCATE, null, null, null));
          }
        }
      }
      case PgMessage.Other other -> {}
    }
  }

  /**
   * Postgres sends a relation message before the first change to a table and again whenever its
   * definition changes. Changes already waiting were decoded with the old definition, so they are
   * flushed before the new one takes effect.
   */
  private void relation(PgMessage.Relation relation) throws Exception {
    if (relation.equals(relations.get(relation.oid()))) {
      return;
    }
    if (relation.replicaIdentity() != 'd' && relation.replicaIdentity() != 'f') {
      throw new IllegalStateException(
          relation.schema() + "." + relation.name()
              + " must use REPLICA IDENTITY DEFAULT (with a primary key) or FULL");
    }
    if (relations.containsKey(relation.oid())) {
      flushCommitted();
    }
    relations.put(relation.oid(), relation);
    tables.put(relation.oid(), state(relation.schema(), relation.name(), relation.columns()));
  }

  private void flush() throws Exception {
    if (pending.isEmpty()) {
      return;
    }
    long endLsn = pending.get(pending.size() - 1).endLsn();
    flushCommitted();
    faults.hit(Faults.BEFORE_ACK);
    acknowledge(LogSequenceNumber.valueOf(endLsn));
  }

  /** Commits every waiting transaction to Iceberg, one commit per table. Does not acknowledge. */
  private void flushCommitted() throws Exception {
    Map<Integer, ChangeBuffer> buffers = new LinkedHashMap<>();
    Map<Integer, Long> reached = new HashMap<>();
    for (Transaction tx : pending) {
      for (Change c : tx.changes()) {
        TableState t = tables.get(c.relationOid());
        if (tx.commitLsn() <= t.watermark) {
          continue; // replayed after a restart; this table already has it
        }
        ChangeBuffer buffer = buffers.computeIfAbsent(c.relationOid(), oid -> new ChangeBuffer());
        switch (c.kind()) {
          case INSERT -> buffer.insert(c.key(), c.row());
          case UPDATE -> buffer.update(c.oldKey(), c.key(), c.row());
          case DELETE -> buffer.delete(c.key());
          case TRUNCATE -> buffer.truncate();
        }
        reached.put(c.relationOid(), tx.commitLsn());
      }
    }
    for (Map.Entry<Integer, ChangeBuffer> e : buffers.entrySet()) {
      TableState t = tables.get(e.getKey());
      long lsn = reached.get(e.getKey());
      faults.hit(Faults.BEFORE_COMMIT);
      sink.commit(t, e.getValue(), lsn);
      t.watermark = lsn;
      faults.hit(Faults.AFTER_COMMIT);
    }
    pending.clear();
    pendingRows = 0;
    lastFlushNanos = System.nanoTime();
  }

  private void acknowledge(LogSequenceNumber lsn) throws SQLException {
    stream.setAppliedLSN(lsn);
    stream.setFlushedLSN(lsn);
    stream.forceUpdateStatus();
  }
}
