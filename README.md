# pg-iceberg-cdc

Change data capture from Postgres into Apache Iceberg. It copies the tables you name, then follows
the logical replication stream and applies every insert, update, delete and truncate, so each
Iceberg table stays a row-for-row replica of its source.

It is a small codebase (about 1,400 lines of Java) written to get one thing right: **a crash at any
point neither loses a row nor writes one twice.** The test suite kills the connector at each
dangerous point against a real Postgres and checks the tables afterwards.

```
Postgres ──pgoutput──▶ decoder ──▶ per-table change buffer ──▶ Iceberg commit ──▶ ack to Postgres
   WAL                 (binary        (net effect per key)      data + deletes       (slot advances)
                       protocol)                                 + source LSN
```

## Run it

Postgres needs `wal_level = logical`, and each table needs a primary key.

```properties
# cdc.properties
source.url=jdbc:postgresql://localhost:5432/app
source.user=cdc
source.tables=public.orders,public.customers
catalog.type=rest
catalog.uri=http://localhost:8181
```

```bash
export PGPASSWORD=...
mvn -q compile exec:java -Dexec.args=cdc.properties
```

Every `catalog.*` property is handed to the Iceberg catalog, so any catalog Iceberg supports works
(REST, JDBC, Hadoop, Glue, ...). The connector creates the publication, the replication slot and
the Iceberg tables on first run. Tables land in a namespace named after the Postgres schema.

| Property | Default | Meaning |
|---|---|---|
| `source.slot` | `pg_iceberg_cdc` | Replication slot name |
| `source.publication` | `pg_iceberg_cdc` | Publication name; created if missing |
| `batch.max-rows` | `50000` | Commit once this many row changes are waiting |
| `batch.flush-interval-ms` | `5000` | Commit at least this often while changes are waiting |

## How exactly-once works

There are two systems and no transaction that spans them, so one of them has to remember how far
the other got.

1. **Iceberg remembers the source position.** Every commit puts the Postgres commit LSN it reaches
   into the snapshot summary (`pg-cdc.commit-lsn`). The data files and that LSN become visible in
   the same atomic metadata swap: either both are there or neither is.
2. **Postgres is told last.** The connector acknowledges an LSN to the replication slot only after
   every table's commit for that batch has succeeded. A crash before the acknowledgement makes
   Postgres send those transactions again.
3. **Replays are dropped.** On start the connector reads each table's LSN back from Iceberg and
   skips any replayed transaction at or below it.

Step 2 alone is at-least-once. Steps 1 and 3 remove the duplicates. The LSN is kept per table,
because a batch touching three tables is three Iceberg commits and a crash can land between them;
each table then resumes from its own position.

The initial copy uses the same idea. Creating a replication slot makes Postgres export a snapshot
that is consistent with the slot's starting LSN. The copy reads through that snapshot, so the copy
and the stream meet exactly: no change is in both, and none is in neither. If the connector dies
during the copy, the next run sees a slot whose tables have no LSN, drops the slot and copies
again, replacing each table's contents in one commit.

## How changes are written

Iceberg tables are format version 2 with the primary key as identifier fields. A batch becomes one
commit per table: an equality-delete file for keys that changed, and a data file with the new row
images.

Before writing, the changes in a batch are folded to their net effect per key
([`ChangeBuffer`](src/main/java/io/github/facewang753/cdc/ChangeBuffer.java)). Ten updates to one
row write one row. A row inserted and deleted in the same batch writes nothing. A key whose first
change in the batch is an insert gets no equality delete at all, since Postgres guarantees it did
not exist before, so insert-only workloads produce plain appends that readers scan at full speed.

| Postgres | Iceberg |
|---|---|
| `boolean`, `smallint`, `integer`, `bigint`, `real`, `double precision` | the matching primitive |
| `numeric(p,s)` with p ≤ 38 | `decimal(p,s)` |
| `numeric` with no precision | `string`, to keep every digit |
| `date`, `time`, `timestamp`, `timestamptz` | `date`, `time`, `timestamp`, `timestamptz` |
| `uuid`, `bytea` | `uuid`, `binary` |
| everything else (`text`, `jsonb`, arrays, enums, ...) | `string`, as Postgres prints it |

A column added in Postgres is added to the Iceberg table when its first change arrives.

## What the tests prove

`mvn test` needs Docker; it starts Postgres 17 through Testcontainers.

| Scenario | What is checked |
|---|---|
| Crash after the Iceberg commit, before the acknowledgement | Postgres resends 200 inserts; the table still has 200 rows, not 400 |
| Crash before the Iceberg commit | Nothing was written; after restart all 200 rows arrive |
| Crash between two tables of one batch | One table is ahead of the other; both end up complete, neither doubled |
| Crash during the initial copy | The copy restarts and includes rows changed in between |
| Random workload, connector killed in 12 rounds at random points | Both tables equal the source at the end |
| Key changes, delete-then-reinsert, truncate, added column, composite keys | Tables equal the source |
| Unchanged TOAST column | Value survives under `REPLICA IDENTITY FULL`; without it the connector stops and says so |
| 13 column types | Values round-trip, including `numeric` beyond double precision |

The crash tests would pass trivially if the fault points were never reached, so the random test
also asserts that at least half of its rounds really crashed. Turning off step 3 above makes three
of them fail with doubled rows, which is the evidence that they test the mechanism and not just the happy path.

The pgoutput decoder and the change buffer have their own unit tests that need no database.

The reasoning behind these tests, and two ways they could have passed for the wrong reason, is
written up in [CRASH_TESTING.md](CRASH_TESTING.md).

## Limits

These are deliberate cuts, not oversights:

- **Cross-table atomicity.** Each table is exactly-once, but a source transaction that touches two
  tables becomes two Iceberg commits. A reader can briefly see one without the other.
- **Large transactions are held in memory** until they commit. Protocol version 1 does not stream
  in-progress transactions.
- **TOAST.** An update that leaves a large out-of-line value untouched does not carry that value
  in the WAL. Tables with such columns need `REPLICA IDENTITY FULL`; the connector fails with that
  instruction rather than write a wrong row.
- **Schema changes** other than adding a column (type changes, renames) stop the connector.
- **Unpartitioned tables**, one writer per slot, no compaction. Equality deletes accumulate and
  should be compacted by a separate job, as with any merge-on-read table.

## Layout

| File | Role |
|---|---|
| [`pgoutput/PgOutputDecoder`](src/main/java/io/github/facewang753/cdc/pgoutput/PgOutputDecoder.java) | Decodes the binary replication protocol |
| [`Connector`](src/main/java/io/github/facewang753/cdc/Connector.java) | Initial copy, stream loop, batching, acknowledgement |
| [`ChangeBuffer`](src/main/java/io/github/facewang753/cdc/ChangeBuffer.java) | Net effect of a batch per primary key |
| [`IcebergSink`](src/main/java/io/github/facewang753/cdc/IcebergSink.java) | Table creation and evolution, data and delete files, LSN watermark |
| [`PgTypes`](src/main/java/io/github/facewang753/cdc/PgTypes.java) | Type mapping and text-format parsing |
| [`ConnectorIT`](src/test/java/io/github/facewang753/cdc/ConnectorIT.java) | Integration and crash-recovery tests |
