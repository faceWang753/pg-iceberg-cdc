# I didn't believe my own exactly-once argument, so I crashed the connector at every step

I wrote a small connector that copies changes from Postgres into Apache Iceberg. It is about
1,400 lines of Java, and it exists to get one thing right: if it dies at any moment, no row is
lost and no row is written twice.

I had an argument for why that holds. It fit in three sentences and I found it convincing,
which is the problem with arguments you write yourself. This post is about the tests I wrote
to try to break it, what they look like, and two ways tests like these can pass for the wrong reason.

Code: https://github.com/faceWang753/pg-iceberg-cdc

## The argument

There are two systems, Postgres and Iceberg, and no transaction that spans both. So one of
them has to remember how far the other got.

1. **Iceberg remembers the source position.** Every Iceberg commit writes the Postgres commit
   LSN it reached into the snapshot summary. The data files and that LSN become visible in the
   same atomic metadata swap. Either both are there or neither is.
2. **Postgres is told last.** The connector acknowledges an LSN to the replication slot only
   after every table's commit for that batch has succeeded. If it dies before the
   acknowledgement, Postgres sends those transactions again.
3. **Replays are dropped.** On start, the connector reads each table's LSN back from Iceberg
   and skips any replayed transaction at or below it.

Step 2 on its own is at-least-once. Steps 1 and 3 remove the duplicates.

That is the whole design. The question is whether the code does what the three sentences say.

## Where can it die?

The flush path is short enough to read in one go:

```java
for (Map.Entry<Integer, ChangeBuffer> e : buffers.entrySet()) {
  TableState t = tables.get(e.getKey());
  long lsn = reached.get(e.getKey());
  faults.hit(Faults.BEFORE_COMMIT);
  sink.commit(t, e.getValue(), lsn);   // data + deletes + LSN, one Iceberg commit
  t.watermark = lsn;
  faults.hit(Faults.AFTER_COMMIT);
}
...
faults.hit(Faults.BEFORE_ACK);
acknowledge(LogSequenceNumber.valueOf(endLsn));
```

Each `faults.hit(...)` is a named point where a test can make the connector die. There are
four, and each one is a different way to be wrong:

| Point | State of the world when it dies | What could go wrong |
|---|---|---|
| `before-commit` | Nothing written, nothing acknowledged | Losing the batch |
| `after-commit` | Table A committed, table B not | A doubled, or B lost |
| `before-ack` | Everything committed, Postgres not told | Everything doubled on replay |
| `after-table-copy` | Initial copy half done | Copy and stream overlapping or leaving a gap |

In production the hook is a no-op:

```java
public interface Faults {
  Faults NONE = point -> {};
  void hit(String point);
}
```

In tests it throws on the nth time a point is reached:

```java
static final class CrashOnce implements Faults {
  public void hit(String at) {
    if (at.equals(point) && remaining.decrementAndGet() == 0) {
      throw new SimulatedCrash(point);
    }
  }
}
```

A "restart" in the tests builds a new connector and a new catalog over the same warehouse
directory, against the same Postgres. Nothing survives in memory. The only things the second
connector knows are what Iceberg and the replication slot tell it, which is the point.

## The test that matters most

The window that produces duplicates in an at-least-once sink is the one where data is in and
the acknowledgement is not:

```java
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
```

After the restart Postgres resends all 200 inserts. The table has 201 rows, not 401.

The other fixed scenarios follow the same shape. Die before the commit: zero rows, then 200
after restart. Die between two tables of one batch: exactly one of them has its 100 rows,
then both do. That last one is why the LSN is stored per table and not once for the
connector. A batch touching three tables is three Iceberg commits, and a crash can land
between them, so each table has to resume from its own position.

The initial copy has its own version. Creating a replication slot makes Postgres export a
snapshot consistent with the slot's starting LSN, and the copy reads through that snapshot,
so copy and stream meet exactly. The test crashes after the first table is copied, changes
rows in both tables while the connector is down, and checks the retried copy picks them up.

## Then stop choosing the scenarios myself

Four hand-picked crashes only cover the interleavings I thought of. So one test runs twelve
rounds. Each round starts a connector that will die at a random point on its first, second or
third visit, then throws forty random transactions at Postgres: upserts, updates, deletes,
primary key changes, a second table with a composite key, and one in ten transactions rolled
back. The batch size is set to 20 rows so that commits happen often and crashes land in
awkward places. At the end a clean connector runs and both tables must equal the source, row
for row.

The random seed is fixed. A failure that cannot be replayed is not much use.

## Two ways a test like this can lie

**A crash test that never crashes passes.** If the fault point is not reached, the connector
just runs normally and the tables converge. Green, and it proved nothing. So the random test
counts how many rounds really died and fails if it is fewer than half:

```java
assertTrue(crashes >= 6, "only " + crashes + " rounds crashed; the test is not exercising recovery");
```

**"The tables are equal" is true before anything has happened.** My wait helper polls until
Iceberg matches Postgres. Before the slot exists, an empty source table and a missing Iceberg
table also compare equal, so a naive helper returns at once and the test moves on before the
connector is listening. Mine also requires the replication slot to be active.

Both are the same mistake: a check that can pass for a reason other than the one you care about.

## Does the test test the mechanism?

This is the check I would recommend to anyone writing recovery tests. Turn off the thing you
claim makes it correct, and see if the tests notice.

In this code that is one line, the replay check:

```java
if (tx.commitLsn() <= t.watermark) {
  continue; // replayed after a restart; this table already has it
}
```

With it removed, three of the crash tests fail with doubled rows. If they had still passed, I
would have had a suite that checks the happy path and a design I only believed in.

## What this does not prove

- The crash is an exception thrown on the connector's thread, not `kill -9` on a process. It
  discards all in-memory state, which is what the argument is about, but it does not exercise
  a half-written file or a torn network call. I am relying on Iceberg's commit being atomic,
  not testing it.
- The tests use a local Hadoop catalog and a Postgres container with `fsync=off`. A REST or
  Glue catalog under contention is a different environment.
- Exactly-once here is per table. A source transaction that touches two tables becomes two
  Iceberg commits, and a reader can briefly see one without the other. That is a deliberate
  cut and it is in the README.
- Twelve random rounds is evidence, not proof.

## What I took from it

Most of what I now know about this system came from the tests: that the watermark has to be
per table, that the copy and the stream need the exported snapshot to meet, and that a
harness can report success before the connector has started.

If you maintain something that claims exactly-once, the cheap version of all this is three
steps. Name the points where it can die. Make it die at each one against the real systems.
Then delete the line that makes it correct and check that something goes red.
