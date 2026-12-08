package io.github.facewang753.cdc.pgoutput;

import java.util.List;

/** One decoded message of the pgoutput logical replication protocol (version 1). */
public sealed interface PgMessage {

  record Begin(long finalLsn, long commitTimeMicros, int xid) implements PgMessage {}

  record Commit(long commitLsn, long endLsn, long commitTimeMicros) implements PgMessage {}

  /** {@code replicaIdentity} is 'd' (default), 'n' (nothing), 'f' (full) or 'i' (index). */
  record Relation(int oid, String schema, String name, char replicaIdentity, List<Column> columns)
      implements PgMessage {}

  record Column(String name, int typeOid, int typeModifier, boolean key) {}

  record Insert(int relationOid, Tuple row) implements PgMessage {}

  /**
   * {@code old} is null unless the key changed (then it holds the old key) or the table has
   * REPLICA IDENTITY FULL (then it holds the whole old row and {@code oldIsFullRow} is true).
   */
  record Update(int relationOid, Tuple old, boolean oldIsFullRow, Tuple row) implements PgMessage {}

  record Delete(int relationOid, Tuple old, boolean oldIsFullRow) implements PgMessage {}

  record Truncate(List<Integer> relationOids) implements PgMessage {}

  /** A message type this connector does not act on (origin, type, logical message). */
  record Other(char tag) implements PgMessage {}
}
