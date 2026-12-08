package io.github.facewang753.cdc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

class ChangeBufferTest {
  private static List<Object> key(int id) {
    return List.of(id);
  }

  private static Object[] row(int id, String value) {
    return new Object[] {id, value};
  }

  private static List<String> written(ChangeBuffer b) {
    return b.rowsToWrite().stream().map(r -> r[0] + "=" + r[1]).toList();
  }

  @Test
  void insertOfANewKeyNeedsNoDelete() {
    ChangeBuffer b = new ChangeBuffer();
    b.insert(key(1), row(1, "a"));
    assertEquals(List.of(), b.keysToDelete());
    assertEquals(List.of("1=a"), written(b));
  }

  @Test
  void repeatedUpdatesKeepOnlyTheLastImage() {
    ChangeBuffer b = new ChangeBuffer();
    b.update(key(1), key(1), row(1, "a"));
    b.update(key(1), key(1), row(1, "b"));
    assertEquals(List.of(key(1)), b.keysToDelete());
    assertEquals(List.of("1=b"), written(b));
  }

  @Test
  void insertThenDeleteInOneBatchLeavesNoTrace() {
    ChangeBuffer b = new ChangeBuffer();
    b.insert(key(1), row(1, "a"));
    b.delete(key(1));
    assertEquals(List.of(), b.keysToDelete());
    assertEquals(List.of(), written(b));
  }

  @Test
  void deleteThenReinsertRemovesTheOldRowAndWritesTheNew() {
    ChangeBuffer b = new ChangeBuffer();
    b.delete(key(1));
    b.insert(key(1), row(1, "new"));
    assertEquals(List.of(key(1)), b.keysToDelete());
    assertEquals(List.of("1=new"), written(b));
  }

  @Test
  void keyChangeDeletesTheOldKeyAndWritesUnderTheNew() {
    ChangeBuffer b = new ChangeBuffer();
    b.update(key(1), key(2), row(2, "moved"));
    assertEquals(List.of(key(1)), b.keysToDelete());
    assertEquals(List.of("2=moved"), written(b));
  }

  @Test
  void keyChangeOfARowInsertedInTheSameBatch() {
    ChangeBuffer b = new ChangeBuffer();
    b.insert(key(1), row(1, "a"));
    b.update(key(1), key(2), row(2, "a"));
    assertEquals(List.of(), b.keysToDelete());
    assertEquals(List.of("2=a"), written(b));
  }

  @Test
  void truncateDiscardsEarlierChangesAndKeepsLaterOnes() {
    ChangeBuffer b = new ChangeBuffer();
    b.update(key(1), key(1), row(1, "a"));
    assertFalse(b.truncated());
    b.truncate();
    b.insert(key(2), row(2, "after"));
    assertTrue(b.truncated());
    assertEquals(List.of(), b.keysToDelete());
    assertEquals(List.of("2=after"), written(b));
  }
}
