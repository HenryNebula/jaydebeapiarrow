package org.jaydebeapiarrow.extension;

import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.LocalDate;

import com.fasterxml.jackson.core.io.NumberInput;

/**
 * Use byte getters only for verified driver representations. Other drivers,
 * wrapped connections and unknown types retain the standard JDBC getters.
 * No driver dependency, unwrapping, private fields or per-row reflection.
 */
enum JdbcFormat {
    UTF8, ASCII, BINARY, TEXT_LONG, TEXT_DOUBLE, ISO_TIMESTAMP, PG_TIMESTAMP;

    static JdbcFormat[] inspect(ResultSet rows, ResultSetMetaData meta) {
        try {
            String driver = rows.getClass().getName();
            if ("com.mysql.cj.jdbc.result.ResultSetImpl".equals(driver)) {
                return mysql(rows.getStatement(), meta);
            }
            if ("org.postgresql.jdbc.PgResultSet".equals(driver)) {
                Statement statement = rows.getStatement();
                // Truncating encoded data can split a multibyte character.
                if (statement.getMaxFieldSize() == 0) {
                    return postgres(rows, meta, statement.getConnection());
                }
            }
        } catch (ReflectiveOperationException | SQLException | RuntimeException | LinkageError ignored) {
            // Optional driver metadata may be unavailable on older releases.
        }
        return null;
    }

    private static JdbcFormat[] mysql(Statement statement, ResultSetMetaData meta)
            throws SQLException, ReflectiveOperationException {
        // Connector/J may send binary values for server-side statements
        // and cursors. Only decode numeric fields with the text protocol.
        boolean text = "com.mysql.cj.jdbc.ClientPreparedStatement".equals(
                statement.getClass().getName()) && statement.getFetchSize() == 0;
        Method encoding = meta.getClass().getMethod("getColumnCharacterEncoding", int.class);
        JdbcFormat[] modes = new JdbcFormat[meta.getColumnCount() + 1];
        for (int i = 1; i < modes.length; ++i) {
            // CHAR can be padded by Connector/J. Avoid other string-like
            // types and leave long or streaming fields on their usual path.
            int type = meta.getColumnType(i);
            if (type == Types.VARCHAR && "VARCHAR".equals(meta.getColumnTypeName(i))
                    && "UTF-8".equals(encoding.invoke(meta, i))) {
                modes[i] = ASCII;
            } else if (type == Types.VARBINARY) {
                modes[i] = BINARY;
            } else if (text && type == Types.DOUBLE && FAST_DOUBLE
                    && "DOUBLE".equals(meta.getColumnTypeName(i))) {
                modes[i] = TEXT_DOUBLE;
            } else if (text && type == Types.BIGINT && meta.isSigned(i)
                    && "BIGINT".equals(meta.getColumnTypeName(i))) {
                modes[i] = TEXT_LONG;
            }
        }
        return modes;
    }

    static boolean ascii(byte[] value) {
        for (byte b : value) if (b < 0) return false;
        return true;
    }

    private static JdbcFormat[] postgres(ResultSet rows, ResultSetMetaData meta, Connection connection)
            throws SQLException, ReflectiveOperationException {
        Method status = connection.getClass().getMethod("getParameterStatus", String.class);
        Method oid = rows.getClass().getMethod("getColumnOID", int.class);
        Method format = meta.getClass().getMethod("getFormat", int.class);
        boolean utf8 = "UTF8".equals(status.invoke(connection, "client_encoding"))
                && "UTF8".equals(status.invoke(connection, "server_encoding"));
        boolean integerDates = "on".equals(status.invoke(connection, "integer_datetimes"));
        boolean iso = String.valueOf(status.invoke(connection, "DateStyle")).startsWith("ISO");
        JdbcFormat[] modes = new JdbcFormat[meta.getColumnCount() + 1];
        for (int i = 1; i < modes.length; i++) {
            // pgjdbc returns the original bytes for these built-in types
            // except bytea, for which it decodes text-format results first.
            switch ((int) oid.invoke(rows, i)) {
                case 17: // bytea
                    modes[i] = BINARY;
                    break;
                case 25: // text
                case 1042: // bpchar
                case 1043: // varchar
                    if (utf8) modes[i] = UTF8;
                    break;
                case 701: // float8
                    if (utf8 && FAST_DOUBLE && (int) format.invoke(meta, i) == 0) {
                        modes[i] = TEXT_DOUBLE;
                    }
                    break;
                case 1114: // timestamp without time zone
                    int wire = (int) format.invoke(meta, i);
                    if (wire == 1 && integerDates) modes[i] = PG_TIMESTAMP;
                    if (wire == 0 && iso && utf8) modes[i] = ISO_TIMESTAMP;
                    break;
            }
        }
        return modes;
    }

    // A JVM started by the caller may have an older Jackson on its classpath.
    private static final boolean FAST_DOUBLE = hasFastParser();

    private static boolean hasFastParser() {
        try {
            NumberInput.class.getMethod("parseDouble", char[].class, int.class, int.class, boolean.class);
            return true;
        } catch (NoSuchMethodException | SecurityException | LinkageError ignored) {
            return false;
        }
    }

    static long readLong(byte[] bytes, ResultSet rows, int column) throws SQLException {
        // Delegate full-width numbers, signs without digits and any
        // non-decimal input to JDBC. Up to 18 digits cannot overflow.
        if (bytes.length > 0) {
            boolean negative = bytes[0] == '-';
            int i = negative ? 1 : 0;
            if (i < bytes.length && bytes.length - i <= 18) {
                long value = 0;
                while (i < bytes.length) {
                    int digit = bytes[i++] - '0';
                    if (digit < 0 || digit > 9) return rows.getLong(column);
                    value = 10 * value + digit;
                }
                return negative ? -value : value;
            }
        }
        return rows.getLong(column);
    }

    static double readDouble(byte[] value, char[] digits, ResultSet rows, int column)
            throws SQLException {
        if (value.length <= digits.length) {
            for (int i = 0; i < value.length; i++) digits[i] = (char) value[i];
            try {
                return NumberInput.parseDouble(digits, 0, value.length, true);
            } catch (NumberFormatException ignored) {
                // Use the driver's conversion and SQL exception behavior.
            }
        }
        return rows.getDouble(column);
    }

    private static final long EPOCH_MICROS = 946684800000000L;
    static final long FALLBACK = Long.MIN_VALUE;

    long timestamp(byte[] bytes) {
        if (this == PG_TIMESTAMP) {
            // PostgreSQL counts from 2000-01-01. Delegate infinity and
            // values that cannot be shifted without overflow to the driver.
            if (bytes.length != 8) return FALLBACK;
            // Read the signed big-endian value without relying on JIT escape
            // analysis to eliminate a temporary ByteBuffer on every row.
            long micros = 0;
            for (int i = 0; i < Long.BYTES; ++i) {
                micros = (micros << 8) | (bytes[i] & 0xffL);
            }
            if (micros == Long.MIN_VALUE || micros > Long.MAX_VALUE - EPOCH_MICROS) {
                return FALLBACK;
            }
            return micros + EPOCH_MICROS;
        }
        // The server has validated the date. Only accept the canonical
        // yyyy-MM-dd HH:mm:ss[.ffffff] representation (no zone or BC).
        int n = bytes.length;
        if (n < 19 || n == 20 || n > 26 || bytes[4] != '-' || bytes[7] != '-' || bytes[10] != ' '
                || bytes[13] != ':' || bytes[16] != ':' || (n > 19 && bytes[19] != '.')) {
            return FALLBACK;
        }
        int fraction = 0;
        if (n > 19) {
            for (int i = 20; i < n; i++) {
                int digit = bytes[i] - '0';
                if (digit < 0 || digit > 9) return FALLBACK;
                fraction = 10 * fraction + digit;
            }
            for (int i = n; i < 26; i++) fraction *= 10;
        }
        int year = pair(bytes, 0) * 100 + pair(bytes, 2);
        long day = LocalDate.of(year, pair(bytes, 5), pair(bytes, 8)).toEpochDay();
        int seconds = pair(bytes, 11) * 3600 + pair(bytes, 14) * 60 + pair(bytes, 17);
        return (day * 86400 + seconds) * 1000000L + fraction;
    }

    private static int pair(byte[] bytes, int offset) {
        return (bytes[offset] - '0') * 10 + bytes[offset + 1] - '0';
    }
}
