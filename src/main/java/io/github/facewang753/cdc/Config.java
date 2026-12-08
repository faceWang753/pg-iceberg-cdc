package io.github.facewang753.cdc;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * @param tables source tables as {@code schema.table}
 * @param maxBatchRows flush once this many row changes are waiting
 * @param flushInterval flush at least this often while changes are waiting
 */
public record Config(
    String jdbcUrl,
    String user,
    String password,
    String slot,
    String publication,
    List<String> tables,
    int maxBatchRows,
    Duration flushInterval) {

  /** Each table as a {schema, name} pair. A name without a schema is taken to be in public. */
  List<String[]> tableNames() {
    List<String[]> names = new ArrayList<>();
    for (String t : tables) {
      int dot = t.indexOf('.');
      names.add(dot < 0 ? new String[] {"public", t} : new String[] {t.substring(0, dot), t.substring(dot + 1)});
    }
    return names;
  }
}
