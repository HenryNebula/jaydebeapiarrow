package org.jaydebeapiarrow.extension;

import java.sql.*;
import java.util.*;
import java.util.logging.Level;
import java.util.logging.Logger;

import com.jakewharton.fliptables.FlipTable;
import org.apache.arrow.adapter.jdbc.JdbcFieldInfo;
import org.jaydebeapiarrow.extension.consumer.OverriddenConsumer;

public class ExplicitTypeMapper {

    private static final Logger logger = Logger.getLogger(ExplicitTypeMapper.class.getName());

    private static final Map<Integer, String> TYPE_NAMES = new HashMap<>();
    static {
        for (JDBCType type : JDBCType.values()) {
            TYPE_NAMES.put(type.getVendorTypeNumber(), type.getName());
        }
    }

    // Resolve type overrides, array elements and Python decimal candidates
    // in one pass. Some drivers pay for every metadata lookup.
    final Map<Integer, JdbcFieldInfo> columns = new HashMap<>();
    final Map<Integer, JdbcFieldInfo> arrayElements = new HashMap<>();
    final int[] decimalCandidates;

    ExplicitTypeMapper(ResultSet result) throws SQLException {
        ResultSetMetaData meta = result.getMetaData();
        int width = meta.getColumnCount();
        int[] candidates = new int[width];
        int count = 0;
        Boolean postgres = null;
        boolean debug = logger.isLoggable(Level.FINE);
        String[][] table = debug ? new String[width][] : null;
        for (int index = 1; index <= width; index++) {
            int type = meta.getColumnType(index);
            String name = meta.getColumnTypeName(index);
            if (debug) {
                table[index - 1] = new String[] {
                    Objects.toString(meta.getColumnName(index), ""), Objects.toString(name, ""),
                    TYPE_NAMES.getOrDefault(type, Objects.toString(name, "")),
                    Integer.toString(meta.isNullable(index))
                };
            }
            switch (type) {
                case Types.DECIMAL:
                case Types.NUMERIC:
                    candidates[count++] = index;
                    columns.put(index, createDefaultDecimalFieldInfo(
                            meta.getPrecision(index), meta.getScale(index)));
                    break;
                case Types.TINYINT:
                case Types.SMALLINT:
                case Types.INTEGER:
                case Types.BIGINT:
                    if (isUnsigned(meta, index, type, name)) {
                        columns.put(index, new OverriddenConsumer.UnsignedInteger(type));
                        break;
                    }
                    if (type != Types.INTEGER) break;
                    // Preserve the existing name-based INTEGER override.
                    String column = meta.getColumnName(index);
                    if (column != null && column.contains("DECIMAL")) {
                        columns.put(index, createDefaultDecimalFieldInfo(
                                meta.getPrecision(index), meta.getScale(index)));
                    } else if ("org.sqlite.jdbc4.JDBC4ResultSet".equals(result.getClass().getName())) {
                        // Xerial chooses INTEGER or BIGINT from the current value.
                        // A later row in this SQLite column can need all 64 bits.
                        columns.put(index, nullable(Types.BIGINT));
                    }
                    break;
                case Types.ARRAY:
                    candidates[count++] = index;
                    arrayElements.put(index, inferElementJdbcType(name));
                    break;
                case Types.TIMESTAMP:
                    if ("timestamptz".equalsIgnoreCase(name)) {
                        columns.put(index, nullable(Types.TIMESTAMP_WITH_TIMEZONE));
                    }
                    break;
                case Types.VARCHAR:
                    if ("TIME".equalsIgnoreCase(name)) {
                        columns.put(index, nullable(Types.TIME));
                    }
                    break;
                case Types.BIT:
                case Types.TIME:
                    // pgjdbc bit(n) and timetz need lossless text. SQL Server
                    // also uses the name "bit" for ordinary booleans.
                    if ((type == Types.BIT && "bit".equals(name))
                            || (type == Types.TIME && "timetz".equalsIgnoreCase(name))) {
                        if (postgres == null) postgres = isPostgreSQL(result);
                        if (postgres) columns.put(index, nullable(Types.VARCHAR));
                    }
                    break;
                case Types.OTHER:
                case Types.SQLXML:
                case Types.ROWID:
                case Types.NCLOB:
                case Types.TIME_WITH_TIMEZONE:
                case Types.DATALINK:
                    // Flat types without a native Arrow representation.
                    columns.put(index, nullable(Types.VARCHAR));
                    break;
                case Types.STRUCT:
                case Types.JAVA_OBJECT:
                case Types.DISTINCT:
                case Types.REF:
                case Types.REF_CURSOR:
                    String detail = name == null || name.isEmpty()
                            ? "" : String.format(", type name '%s'", name);
                    throw new SQLException(String.format(
                            "Column %d (%s) has JDBC type %s (%d%s), which has no flat "
                            + "Arrow representation and is not auto-converted. "
                            + "Cast the column to text in SQL to fetch it as a string.",
                            index, meta.getColumnName(index), TYPE_NAMES.get(type), type, detail));
                default:
                    if (!TYPE_NAMES.containsKey(type)) {
                        columns.put(index, vendorType(meta, index, type, name));
                    }
            }
            // Reuse this classification instead of asking the driver again
            // for type, precision, scale and nullability. A NOT NULL base
            // column can still be NULL on the outer side of a join.
            JdbcFieldInfo info = columns.get(index);
            if (info == null) {
                columns.put(index, nullable(type));
            } else if (debug) {
                logger.fine("Mapping column " + index + " (" + name + ") to "
                        + TYPE_NAMES.get(info.getJdbcType()));
            }
        }
        decimalCandidates = Arrays.copyOf(candidates, count);
        if (debug) {
            String[] headers = {"columnName", "columnTypeName", "inferredColumnTypeName", "columnNullable"};
            logger.fine("\n" + FlipTable.of(headers, table));
        }
    }

    private static JdbcFieldInfo nullable(int type) {
        return new JdbcFieldInfo(type, ResultSetMetaData.columnNullable, 0, 0);
    }

    private static boolean isUnsigned(ResultSetMetaData meta, int index, int type, String name) {
        // Connector/J includes UNSIGNED in the SQL name. SQL Server
        // exposes its unsigned TINYINT as java.lang.Short. Avoid guessing
        // from isSigned alone, which can also mean unknown signedness.
        if (name != null && name.toUpperCase(Locale.ROOT).endsWith(" UNSIGNED")) return true;
        if (type != Types.TINYINT) return false;
        try {
            return !meta.isSigned(index) && "java.lang.Short".equals(meta.getColumnClassName(index));
        } catch (SQLException | UnsupportedOperationException | AbstractMethodError ignored) {
            return false;
        }
    }

    // Oracle and SQL Server can report non-standard codes. Honor known
    // numeric and temporal names, then fall back to the driver's getString.
    private static JdbcFieldInfo vendorType(ResultSetMetaData meta, int index, int type, String name)
            throws SQLException {
        String upper = name == null ? "" : name.toUpperCase(Locale.ROOT);
        if (upper.contains("BINARY_DOUBLE") || upper.contains("BINARY_FLOAT")) {
            return nullable(Types.DOUBLE);
        }
        if (upper.contains("TIMESTAMP")) {
            // A driver can also report TIMESTAMP WITHOUT TIME ZONE.
            boolean zoned = upper.contains("WITH TIME ZONE")
                    || upper.contains("WITH LOCAL TIME ZONE");
            return nullable(zoned ? Types.TIMESTAMP_WITH_TIMEZONE : Types.TIMESTAMP);
        }
        logger.warning(String.format(
                "Column %s (%s) reports unrecognized JDBC type %s ('%s'). Mapping to VARCHAR.",
                index, meta.getColumnName(index), type, name));
        return nullable(Types.VARCHAR);
    }

    /** True when the ResultSet belongs to a PostgreSQL connection, used to
     *  gate driver-specific type-name rules (SQL Server reports its BIT
     *  columns with the same lowercase "bit" name). Failures - including
     *  mocked ResultSets without a Statement - count as "not PostgreSQL". */
    private static boolean isPostgreSQL(ResultSet resultSet) {
        try {
            String product = resultSet.getStatement().getConnection()
                    .getMetaData().getDatabaseProductName();
            return product != null && product.toUpperCase(Locale.ROOT).contains("POSTGRESQL");
        } catch (SQLException | RuntimeException e) {
            return false;
        }
    }

    private static JdbcFieldInfo createDefaultDecimalFieldInfo(int precision, int scale) {
        if (precision < 1) {
            // No declared precision (unbounded numeric): transfer as strings.
            return nullable(Types.VARCHAR);
        }
        else {
            return new JdbcFieldInfo(
                    Types.DECIMAL,
                    ResultSetMetaData.columnNullable,
                    precision,
                    scale
            );
        }
    }

    /**
     * Infer the JDBC element type of a SQL ARRAY column from its type name.
     * SQL ARRAYs are homogeneous, so one element type describes the whole column.
     * Falls back to VARCHAR when the type name is unrecognized — getString() works
     * for any JDBC type, so elements come through as strings.
     */
    /*package*/ JdbcFieldInfo inferElementJdbcType(String columnTypeName) {
        String upper = Objects.toString(columnTypeName, "").toUpperCase(Locale.ROOT).trim();

        // Trino's scalar array names use ARRAY(type). The driver returns
        // boxed elements through getArray() and has no nested ResultSet.
        if (upper.startsWith("ARRAY(") && upper.endsWith(")")) {
            String element = upper.substring(6, upper.length() - 1).trim();
            switch (element) {
                case "TINYINT": return new JdbcFieldInfo(Types.TINYINT);
                case "SMALLINT": return new JdbcFieldInfo(Types.SMALLINT);
                case "INTEGER": return new JdbcFieldInfo(Types.INTEGER);
                case "BIGINT": return new JdbcFieldInfo(Types.BIGINT);
                case "REAL": return new JdbcFieldInfo(Types.REAL);
                case "DOUBLE": return new JdbcFieldInfo(Types.DOUBLE);
                case "BOOLEAN": return new JdbcFieldInfo(Types.BOOLEAN);
                case "VARBINARY": return new JdbcFieldInfo(Types.VARBINARY);
                case "DATE": return new JdbcFieldInfo(Types.DATE);
                case "VARCHAR": return new JdbcFieldInfo(Types.VARCHAR);
                default:
                    if (element.startsWith("VARCHAR(") || element.startsWith("DECIMAL(")) {
                        return new JdbcFieldInfo(Types.VARCHAR);
                    }
            }
        }

        // PostgreSQL: _int4, _int8, _float4, _float8, _varchar, _text, _bool
        // HSQLDB:     INTEGER ARRAY, VARCHAR ARRAY, etc.
        // Generic:    INT[], VARCHAR[], TIMESTAMP[], etc.

        if (upper.equals("_INT4") || upper.equals("_INT") || upper.contains("INTEGER ARRAY")
                || upper.equals("INT[]") || upper.equals("INT ARRAY")) {
            return new JdbcFieldInfo(Types.INTEGER);
        }
        if (upper.equals("_INT8") || upper.contains("BIGINT ARRAY")
                || upper.equals("BIGINT[]") || upper.equals("BIGINT ARRAY")) {
            return new JdbcFieldInfo(Types.BIGINT);
        }
        if (upper.equals("_FLOAT4") || upper.contains("REAL ARRAY")
                || upper.equals("REAL[]") || upper.equals("FLOAT[]")) {
            return new JdbcFieldInfo(Types.REAL);
        }
        if (upper.equals("_FLOAT8") || upper.contains("DOUBLE PRECISION ARRAY")
                || upper.contains("DOUBLE ARRAY") || upper.equals("DOUBLE[]")) {
            return new JdbcFieldInfo(Types.DOUBLE);
        }
        if (upper.equals("_BOOL") || upper.contains("BOOLEAN ARRAY")
                || upper.equals("BOOLEAN[]")) {
            return new JdbcFieldInfo(Types.BOOLEAN);
        }
        if (upper.equals("_VARCHAR") || upper.equals("_TEXT")
                || upper.contains("CHARACTER VARYING ARRAY")
                || upper.contains("VARCHAR ARRAY") || upper.contains("VARCHAR[]")
                || upper.contains("TEXT ARRAY") || upper.contains("TEXT[]")) {
            return new JdbcFieldInfo(Types.VARCHAR);
        }
        if (upper.contains("DECIMAL ARRAY") || upper.contains("NUMERIC ARRAY")
                || upper.equals("DECIMAL[]") || upper.equals("NUMERIC[]")
                || upper.equals("_NUMERIC") || upper.equals("_DECIMAL")) {
            // Element precision/scale is unknowable from ResultSetMetaData
            // for ARRAY columns, so decimal elements are always unbounded
            // here: transfer them as strings, mirroring the unbounded
            // top-level policy in createDefaultDecimalFieldInfo(). A bare
            // JdbcFieldInfo(Types.DECIMAL) would also throw — DECIMAL
            // requires precision and scale. See issue #121.
            return new JdbcFieldInfo(Types.VARCHAR);
        }
        if (upper.contains("DATE ARRAY") || upper.equals("DATE[]")) {
            return new JdbcFieldInfo(Types.DATE);
        }
        if (upper.contains("TIMESTAMP WITH TIME ZONE ARRAY")
                || upper.equals("TIMESTAMPTZ[]")) {
            return new JdbcFieldInfo(Types.TIMESTAMP_WITH_TIMEZONE);
        }
        if (upper.contains("TIMESTAMP ARRAY") || upper.equals("TIMESTAMP[]")
                || upper.contains("TIMESTAMP WITHOUT TIME ZONE ARRAY")) {
            return new JdbcFieldInfo(Types.TIMESTAMP);
        }

        logger.warning(String.format(
                "Unknown ARRAY element type name '%s', defaulting to VARCHAR element type. "
                + "Array elements will be returned as strings.",
                columnTypeName));
        return new JdbcFieldInfo(Types.VARCHAR);
    }

}
