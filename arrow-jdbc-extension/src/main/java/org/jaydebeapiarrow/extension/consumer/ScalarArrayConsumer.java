package org.jaydebeapiarrow.extension.consumer;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Types;

import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.complex.ListVector;

/** One-dimensional boxed JDBC arrays, keeping the driver's conversion as a fallback. */
final class ScalarArrayConsumer extends JdbcArrayConsumer {
    private boolean useResultSet;
    private final Class<?> expected;

    ScalarArrayConsumer(ListVector list, int column) {
        super(list, column);
        FieldVector child = list.getDataVector();
        if (child instanceof IntVector) expected = Integer.class;
        else if (child instanceof BigIntVector) expected = Long.class;
        else if (child instanceof BitVector) expected = Boolean.class;
        else if (child instanceof Float4Vector) expected = Float.class;
        else if (child instanceof Float8Vector) expected = Double.class;
        else if (child instanceof VarCharVector) expected = String.class;
        else if (child instanceof VarBinaryVector) expected = byte[].class;
        else if (child instanceof SmallIntVector) expected = Short.class;
        else if (child instanceof TinyIntVector) expected = Byte.class;
        else throw new IllegalArgumentException("Unsupported scalar array element type");
    }

    @Override
    int read(Array array, FieldVector child, int start) throws SQLException {
        Object[] values = materialize(array);
        return values != null ? copy(values, child, start) : stream(array, child, start);
    }

    private Object[] materialize(Array array) throws SQLException {
        if (useResultSet) return null;
        Class<?> element = expected;
        Object raw;
        try {
            if (expected == String.class) {
                // DECIMAL and unknown array elements also use Arrow strings.
                // Keep the driver's formatting for those values.
                int type = array.getBaseType();
                if (type == Types.DECIMAL && isTrino(array)) {
                    // Exact decimal text for a driver without getResultSet().
                    element = BigDecimal.class;
                } else if (type != Types.VARCHAR && type != Types.NVARCHAR) {
                    useResultSet = true;
                    return null;
                }
            }
            raw = array.getArray();
        } catch (SQLFeatureNotSupportedException | UnsupportedOperationException | AbstractMethodError e) {
            useResultSet = true;
            return null;
        } catch (SQLException e) {
            if (e.getSQLState() == null || !e.getSQLState().startsWith("0A")) throw e;
            useResultSet = true;
            return null;
        }

        // Primitive arrays cannot distinguish a SQL NULL element from zero.
        // A vendor Number or nested array also needs the JDBC getter semantics.
        if (!(raw instanceof Object[])) {
            // A driver returning a primitive array requires the nested
            // cursor for every row. Avoid fetching its values twice.
            if (raw != null && raw.getClass().isArray()) useResultSet = true;
            return null;
        }
        Object[] values = (Object[]) raw;
        Class<?> component = values.getClass().getComponentType();
        if (component == element) return values;
        if (!component.isAssignableFrom(element) && !element.isAssignableFrom(component)) {
            // A typed vendor array cannot contain our boxed representation.
            // Avoid materializing the same incompatible type on every row.
            useResultSet = true;
            return null;
        }
        for (Object value : values) {
            if (value != null && !element.isInstance(value)) return null;
        }
        return values;
    }

    // Each batch owns freshly allocated, zero-validity child buffers. Null slots stay unset.
    private static int copy(Object[] values, FieldVector child, int start) {
        int end = Math.addExact(start, values.length);
        if (child instanceof VarCharVector) {
            VarCharVector text = (VarCharVector) child;
            for (int i = 0; i < values.length; i++) {
                if (values[i] != null) {
                    text.setSafe(start + i, values[i].toString().getBytes(StandardCharsets.UTF_8));
                }
            }
            return values.length;
        }
        if (child instanceof VarBinaryVector) {
            VarBinaryVector binary = (VarBinaryVector) child;
            for (int i = 0; i < values.length; i++) {
                if (values[i] != null) binary.setSafe(start + i, (byte[]) values[i]);
            }
            return values.length;
        }
        while (child.getValueCapacity() < end) child.reAlloc();
        if (child instanceof IntVector) {
            IntVector ints = (IntVector) child;
            for (int i = 0; i < values.length; i++) {
                if (values[i] != null) ints.set(start + i, (Integer) values[i]);
            }
        } else if (child instanceof BitVector) {
            BitVector bits = (BitVector) child;
            for (int i = 0; i < values.length; i++) {
                if (values[i] != null) bits.set(start + i, (Boolean) values[i] ? 1 : 0);
            }
        } else if (child instanceof Float4Vector) {
            Float4Vector floats = (Float4Vector) child;
            for (int i = 0; i < values.length; i++) {
                if (values[i] != null) floats.set(start + i, (Float) values[i]);
            }
        } else if (child instanceof Float8Vector) {
            Float8Vector doubles = (Float8Vector) child;
            for (int i = 0; i < values.length; i++) {
                if (values[i] != null) doubles.set(start + i, (Double) values[i]);
            }
        } else if (child instanceof SmallIntVector) {
            SmallIntVector shorts = (SmallIntVector) child;
            for (int i = 0; i < values.length; i++) {
                if (values[i] != null) shorts.set(start + i, (Short) values[i]);
            }
        } else if (child instanceof TinyIntVector) {
            TinyIntVector bytes = (TinyIntVector) child;
            for (int i = 0; i < values.length; i++) {
                if (values[i] != null) bytes.set(start + i, (Byte) values[i]);
            }
        } else {
            BigIntVector longs = (BigIntVector) child;
            for (int i = 0; i < values.length; i++) {
                if (values[i] != null) longs.set(start + i, (Long) values[i]);
            }
        }
        return values.length;
    }

    private static int stream(Array array, FieldVector child, int start) throws SQLException {
        int index = start;
        try (ResultSet elements = array.getResultSet()) {
            while (elements.next()) {
                if (child instanceof IntVector) {
                    int value = elements.getInt(2);
                    if (value != 0 || !elements.wasNull()) ((IntVector) child).setSafe(index, value);
                } else if (child instanceof BitVector) {
                    boolean value = elements.getBoolean(2);
                    if (value || !elements.wasNull()) ((BitVector) child).setSafe(index, value ? 1 : 0);
                } else if (child instanceof Float4Vector) {
                    float value = elements.getFloat(2);
                    if (value != 0 || !elements.wasNull()) ((Float4Vector) child).setSafe(index, value);
                } else if (child instanceof Float8Vector) {
                    double value = elements.getDouble(2);
                    if (value != 0 || !elements.wasNull()) ((Float8Vector) child).setSafe(index, value);
                } else if (child instanceof VarCharVector) {
                    String value = elements.getString(2);
                    if (value != null) {
                        ((VarCharVector) child).setSafe(index, value.getBytes(StandardCharsets.UTF_8));
                    }
                } else if (child instanceof VarBinaryVector) {
                    byte[] value = elements.getBytes(2);
                    if (value != null) ((VarBinaryVector) child).setSafe(index, value);
                } else if (child instanceof SmallIntVector) {
                    short value = elements.getShort(2);
                    if (value != 0 || !elements.wasNull()) ((SmallIntVector) child).setSafe(index, value);
                } else if (child instanceof TinyIntVector) {
                    byte value = elements.getByte(2);
                    if (value != 0 || !elements.wasNull()) ((TinyIntVector) child).setSafe(index, value);
                } else {
                    long value = elements.getLong(2);
                    if (value != 0 || !elements.wasNull()) ((BigIntVector) child).setSafe(index, value);
                }
                index = Math.incrementExact(index);
            }
        }
        return index - start;
    }
}
