package io.github.facewang753.cdc.pgoutput;

/**
 * Column values of one row in Postgres text format. A column is either a text value, SQL NULL, or
 * "unchanged": a TOASTed value that the update did not touch and Postgres therefore did not send.
 */
public final class Tuple {
  private static final String UNCHANGED = new String("<unchanged toast>");

  private final String[] values;

  Tuple(String[] values) {
    this.values = values;
  }

  public static Tuple ofText(String... values) {
    return new Tuple(values.clone());
  }

  static String unchangedMarker() {
    return UNCHANGED;
  }

  public int size() {
    return values.length;
  }

  public boolean isNull(int i) {
    return values[i] == null;
  }

  @SuppressWarnings("StringEquality")
  public boolean isUnchanged(int i) {
    return values[i] == UNCHANGED;
  }

  /** The text of column {@code i}, or null when it is NULL. Not valid for unchanged columns. */
  public String text(int i) {
    if (isUnchanged(i)) {
      throw new IllegalStateException("column " + i + " is an unchanged TOAST value");
    }
    return values[i];
  }
}
