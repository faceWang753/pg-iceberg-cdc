package io.github.facewang753.cdc;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Folds an ordered run of row changes for one table into the net effect per primary key, so a
 * batch becomes one Iceberg commit: equality deletes for keys that existed before the batch, plus
 * the final image of every row still alive at its end.
 *
 * <p>A key whose first change in the batch is an insert cannot have existed before it (Postgres
 * enforces the primary key), so it needs no delete. That keeps insert-heavy batches free of delete
 * files.
 */
final class ChangeBuffer {
  private static final class Entry {
    final boolean existedBefore;
    Object[] row; // null: deleted

    Entry(boolean existedBefore, Object[] row) {
      this.existedBefore = existedBefore;
      this.row = row;
    }
  }

  private final Map<List<Object>, Entry> byKey = new LinkedHashMap<>();
  private boolean truncated;

  void insert(List<Object> key, Object[] row) {
    Entry e = byKey.get(key);
    if (e == null) {
      byKey.put(key, new Entry(false, row));
    } else {
      e.row = row;
    }
  }

  void update(List<Object> oldKey, List<Object> key, Object[] row) {
    if (oldKey.equals(key)) {
      Entry e = byKey.get(key);
      if (e == null) {
        byKey.put(key, new Entry(true, row));
      } else {
        e.row = row;
      }
    } else {
      delete(oldKey);
      insert(key, row);
    }
  }

  void delete(List<Object> key) {
    Entry e = byKey.get(key);
    if (e == null) {
      byKey.put(key, new Entry(true, null));
    } else {
      e.row = null;
    }
  }

  void truncate() {
    byKey.clear();
    truncated = true;
  }

  /** True if the table was truncated in this batch: the commit must replace all earlier rows. */
  boolean truncated() {
    return truncated;
  }

  /** Keys to remove from earlier snapshots. Empty after a truncate, which removes everything. */
  List<List<Object>> keysToDelete() {
    List<List<Object>> keys = new ArrayList<>();
    if (!truncated) {
      byKey.forEach(
          (key, e) -> {
            if (e.existedBefore) {
              keys.add(key);
            }
          });
    }
    return keys;
  }

  List<Object[]> rowsToWrite() {
    List<Object[]> rows = new ArrayList<>();
    for (Entry e : byKey.values()) {
      if (e.row != null) {
        rows.add(e.row);
      }
    }
    return rows;
  }
}
