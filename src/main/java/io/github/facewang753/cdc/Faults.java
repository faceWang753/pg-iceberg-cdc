package io.github.facewang753.cdc;

/**
 * Named points in the connector where a test can make it die, to prove that a restart from any of
 * them neither loses nor duplicates rows. Production code uses {@link #NONE}.
 */
public interface Faults {
  /** After a table's initial copy is committed, before the next table is copied. */
  String AFTER_TABLE_COPY = "after-table-copy";

  /** Before a table's batch is committed to Iceberg. */
  String BEFORE_COMMIT = "before-commit";

  /** After a table's batch is committed, before the next table's batch. */
  String AFTER_COMMIT = "after-commit";

  /** After every table is committed, before Postgres is told the batch is durable. */
  String BEFORE_ACK = "before-ack";

  Faults NONE = point -> {};

  void hit(String point);
}
