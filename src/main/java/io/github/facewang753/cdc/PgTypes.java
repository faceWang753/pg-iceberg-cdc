package io.github.facewang753.cdc;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.HexFormat;
import java.util.UUID;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/** Maps Postgres types to Iceberg types and parses Postgres text-format values. */
final class PgTypes {
  private PgTypes() {}

  private static final DateTimeFormatter TIMESTAMP =
      new DateTimeFormatterBuilder()
          .appendPattern("uuuu-MM-dd HH:mm:ss")
          .optionalStart()
          .appendFraction(ChronoField.NANO_OF_SECOND, 0, 6, true)
          .optionalEnd()
          .toFormatter();

  private static final DateTimeFormatter TIMESTAMPTZ =
      new DateTimeFormatterBuilder().append(TIMESTAMP).appendOffset("+HH:mm:ss", "+00").toFormatter();

  /** Types without a faithful Iceberg equivalent are kept as their Postgres text. */
  static Type icebergType(int typeOid, int typmod) {
    switch (typeOid) {
      case 16:
        return Types.BooleanType.get();
      case 21:
      case 23:
        return Types.IntegerType.get();
      case 20:
        return Types.LongType.get();
      case 700:
        return Types.FloatType.get();
      case 701:
        return Types.DoubleType.get();
      case 1700: {
        if (typmod < 4) {
          return Types.StringType.get(); // unconstrained numeric: any precision
        }
        int precision = ((typmod - 4) >> 16) & 0xffff;
        int scale = (typmod - 4) & 0xffff;
        if (precision > 38 || scale > precision) {
          return Types.StringType.get();
        }
        return Types.DecimalType.of(precision, scale);
      }
      case 1082:
        return Types.DateType.get();
      case 1083:
        return Types.TimeType.get();
      case 1114:
        return Types.TimestampType.withoutZone();
      case 1184:
        return Types.TimestampType.withZone();
      case 2950:
        return Types.UUIDType.get();
      case 17:
        return Types.BinaryType.get();
      default:
        return Types.StringType.get();
    }
  }

  static Object parse(Type type, String text) {
    if (text == null) {
      return null;
    }
    switch (type.typeId()) {
      case BOOLEAN:
        return text.equals("t") || text.equals("true");
      case INTEGER:
        return Integer.valueOf(text);
      case LONG:
        return Long.valueOf(text);
      case FLOAT:
        return Float.valueOf(text);
      case DOUBLE:
        return Double.valueOf(text);
      case DECIMAL:
        return new BigDecimal(text).setScale(((Types.DecimalType) type).scale());
      case DATE:
        return LocalDate.parse(text);
      case TIME:
        return LocalTime.parse(text);
      case TIMESTAMP:
        return ((Types.TimestampType) type).shouldAdjustToUTC()
            ? OffsetDateTime.parse(text, TIMESTAMPTZ)
            : LocalDateTime.parse(text, TIMESTAMP);
      case UUID:
        return UUID.fromString(text);
      case BINARY:
        if (!text.startsWith("\\x")) {
          throw new IllegalArgumentException("bytea value is not in hex format");
        }
        return ByteBuffer.wrap(HexFormat.of().parseHex(text, 2, text.length()));
      case STRING:
        return text;
      default:
        throw new IllegalArgumentException("unsupported Iceberg type " + type);
    }
  }
}
